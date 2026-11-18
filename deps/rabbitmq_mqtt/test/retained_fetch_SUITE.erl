%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(retained_fetch_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").
-include("rabbit_mqtt_packet.hrl").

all() ->
    [async_retainer_is_killed,
     async_pages_keep_the_cursor,
     later_pages_skip_the_barrier,
     async_read_worker_crash,
     async_read_timeout,
     async_read_handle_failure,
     async_reads_are_bounded,
     async_read_allows_writes,
     async_read_observes_barrier,
     deferred_read_allows_later_writes,
     read_waits_for_waiting_writes,
     async_read_owner_death,
     async_read_retainer_death,
     async_read_failure,
     stopping_the_retainer_answers_deferred_reads,
     starting_retainer_is_not_visible,
     missing_supervisor_is_reported,
     registered_retainer_is_replaced,
     pages_are_cast_to_the_owner,
     cancelled_page_is_released,
     page_fetch_without_a_store_fails,
     owner_death_during_page_fetch,
     dead_first_page_caller_is_cancelled,
     timed_out_first_page_is_cancelled,
     dead_later_page_caller_is_cancelled,
     continuations_belong_to_the_owner_and_filter,
     dead_queued_callers_are_removed].

suite() -> [{timetrap, {seconds, 30}}].

starting_retainer_is_not_visible(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        ok = gen_batch_server:stop(Pid),
        Parent = self(),
        ok = meck:expect(Mod, recover, fun(_, _) ->
            Parent ! {starting, self()},
            receive resume -> {ok, unused, #{}}
            after 5000 -> error(start_not_released) end
        end),
        Starter = spawn(fun() ->
            {ok, New} = rabbit_mqtt_retainer:start_link(<<"fetch-api">>),
            Parent ! {started, New},
            receive stop -> gen_batch_server:stop(New) end
        end),
        receive {starting, New} ->
            ?assertEqual(undefined, rabbit_mqtt_retainer:whereis(<<"fetch-api">>)),
            New ! resume,
            receive {started, New} ->
                ?assertEqual(New, rabbit_mqtt_retainer:whereis(<<"fetch-api">>))
            after 5000 -> ct:fail(retainer_not_started) end,
            Monitor = monitor(process, New),
            Starter ! stop,
            receive {'DOWN', Monitor, process, New, normal} -> ok
            after 5000 -> ct:fail(retainer_not_stopped) end
        after 5000 -> ct:fail(retainer_not_starting) end
    end).

registered_retainer_is_replaced(_Config) ->
    with_retainer(fun(_Mod, Pid) ->
        VHost = <<"fetch-api">>,
        {ok, [], Cursor} = rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, start),
        ?assertEqual(Pid, rabbit_mqtt_retainer:whereis(VHost)),
        ok = gen_batch_server:stop(Pid),
        ?assertEqual(undefined, rabbit_mqtt_retainer:whereis(VHost)),
        {ok, Replacement} = rabbit_mqtt_retainer:start_link(VHost),
        try
            ?assertNotEqual(Pid, Replacement),
            ?assertEqual(Replacement, rabbit_mqtt_retainer:whereis(VHost)),
            ?assertEqual({error, invalid_continuation},
                         rabbit_mqtt_retainer:fetch(Replacement, <<"#">>, #{limit => 1}, Cursor))
        after gen_batch_server:stop(Replacement) end
    end).

pages_are_cast_to_the_owner(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        ok = meck:expect(Mod, read_handle, fun(store_state) -> {ok, read_state} end),
        ok = meck:expect(Mod, match, fun
            (_, _, start, read_state) -> {ok, [], {continue, position}};
            (_, _, {continue, position}, read_state) -> {ok, [], done}
        end),
        {ok, Ref1} = rabbit_mqtt_retainer:fetch_page(Pid, <<"#">>, #{limit => 1}, start),
        {ok, [], Cursor} = page(Ref1),
        ?assertMatch({error, invalid_continuation},
                     rabbit_mqtt_retainer:fetch_page(Pid, <<"other">>, #{limit => 1}, Cursor)),
        {ok, Ref2} = rabbit_mqtt_retainer:fetch_page(Pid, <<"#">>, #{limit => 1}, Cursor),
        ?assertEqual({ok, [], done}, page(Ref2)),
        assert_released(Pid)
    end).

cancelled_page_is_released(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        {ok, Ref} = rabbit_mqtt_retainer:fetch_page(Pid, <<"#">>, #{limit => 1}, start),
        Worker = reading(),
        Mon = monitor(process, Worker),
        ok = rabbit_mqtt_retainer:cancel_fetch(Pid, Ref),
        receive {'DOWN', Mon, process, Worker, killed} -> ok
        after 1000 -> ct:fail(worker_not_cancelled) end,
        ?assertEqual({error, fetch_cancelled}, page(Ref)),
        assert_released(Pid)
    end).

page_fetch_without_a_store_fails(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        ok = gen_batch_server:stop(Pid),
        ok = meck:expect(Mod, recover, 2, meck:raise(error, unavailable)),
        {ok, New} = rabbit_mqtt_retainer:start_link(<<"fetch-api">>),
        try
            {ok, Ref} = rabbit_mqtt_retainer:fetch_page(New, <<"#">>, #{limit => 1}, start),
            ?assertMatch(#{store_available := false}, rabbit_mqtt_retainer:info(New)),
            New ! {rabbit_mqtt_retainer, start_store},
            ?assertEqual({error, store_unavailable}, page(Ref))
        after gen_batch_server:stop(New) end
    end).

page(Ref) ->
    receive {'$gen_cast', {queue_event, retained_replay, {page, Ref, Result}}} -> Result
    after 5000 -> ct:fail(page_not_returned)
    end.

owner_death_during_page_fetch(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        Owner = spawn(fun() ->
            {ok, _} = rabbit_mqtt_retainer:fetch_page(Pid, <<"#">>, #{limit => 1}, start),
            Parent ! fetching,
            receive stop -> ok end
        end),
        receive fetching -> ok after 5000 -> ct:fail(fetch_not_sent) end,
        Worker = reading(),
        Mon = monitor(process, Worker),
        kill_reader(Owner),
        receive {'DOWN', Mon, process, Worker, killed} -> ok
        after 1000 -> ct:fail(worker_not_cancelled)
        end,
        assert_released(Pid)
    end).

dead_first_page_caller_is_cancelled(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        gated_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            start = matching(),
            kill_reader(Owner),
            assert_released(Pid)
        end)
    end).

timed_out_first_page_is_cancelled(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        gated_pages(Mod),
        ok = meck:new(gen_batch_server, [passthrough, no_link]),
        try
            ok = meck:expect(gen_batch_server, call, fun(Server, Request, _Timeout) ->
                meck:passthrough([Server, Request, 100])
            end),
            with_reader(Pid, fun(Owner) ->
                Owner ! {fetch, <<"#">>},
                start = matching(),
                ?assertMatch({error, {timeout, _}}, fetched(Owner)),
                ?assert(is_process_alive(Owner)),
                assert_released(Pid)
            end)
        after
            release_page(),
            gen_batch_server:stop(Pid),
            meck:unload(gen_batch_server)
        end
    end).

dead_later_page_caller_is_cancelled(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        gated_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            start = matching(),
            release_page(),
            ?assertMatch({ok, [], _}, fetched(Owner)),
            Owner ! {fetch, <<"#">>},
            {continue, position} = matching(),
            kill_reader(Owner),
            assert_released(Pid)
        end)
    end).

continuations_belong_to_the_owner_and_filter(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        {ok, [], Cursor} = rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, start),
        assert_released(Pid),
        Parent = self(),
        spawn(fun() ->
            Parent ! {foreign_fetch, rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, Cursor)}
        end),
        receive {foreign_fetch, Result} -> ?assertEqual({error, invalid_continuation}, Result)
        after 5000 -> ct:fail(foreign_fetch_not_returned) end,
        ?assertEqual({error, invalid_continuation},
                     rabbit_mqtt_retainer:fetch(Pid, <<"other">>, #{limit => 1}, Cursor)),
        ok = meck:expect(Mod, match, fun(<<"#">>, _, {continue, position}, _) ->
            {ok, [], done}
        end),
        ?assertEqual({ok, [], done}, rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, Cursor)),
        assert_released(Pid)
    end).

dead_queued_callers_are_removed(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        Parent = self(),
        ok = meck:expect(Mod, store_batch, fun(Writes, State) ->
            Parent ! {writes, Writes},
            {State, [{maps:get(ref, W), pending} || W <- Writes]}
        end),
        with_reader(Pid, fun(Owner) ->
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, stored),
            Ref = receive {writes, [#{ref := R}]} -> R
                  after 5000 -> ct:fail(write_not_submitted) end,
            Owner ! {fetch, <<"#">>},
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            kill_reader(Owner),
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 0}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            assert_released(Pid),
            Pid ! {mqtt_retained_store, [{Ref, ok}]},
            assert_released(Pid),
            ?assertEqual(0, meck:num_calls(Mod, match, '_'))
        end)
    end).

with_retainer(Fun) ->
    retained_store_api_SUITE:with_mock_backend(fun(Mod) ->
        ok = meck:expect(Mod, match, 4, {ok, [], {continue, position}}),
        ok = meck:expect(Mod, handle_event, fun(release_page, State) -> {State, []} end),
        ok = meck:expect(Mod, terminate, 1, ok),
        {ok, Pid} = rabbit_mqtt_retainer:start_link(<<"fetch-api">>),
        try Fun(Mod, Pid)
        after
            Pid ! release_page,
            case is_process_alive(Pid) of true -> gen_batch_server:stop(Pid); false -> ok end
        end
    end).

gated_pages(Mod) ->
    Parent = self(),
    meck:expect(Mod, match, fun(_, _, Cursor, _) ->
        Parent ! {matching, Cursor, self()},
        receive release_page -> {ok, [], {continue, position}}
        after 5000 -> error(page_not_released) end
    end).

with_reader(Pid, Fun) ->
    Parent = self(),
    Owner = spawn(fun() -> reader(Pid, Parent, start) end),
    try Fun(Owner) after exit(Owner, kill) end.

reader(Pid, Parent, Cursor) ->
    receive
        {fetch, Filter} ->
            Result = rabbit_mqtt_retainer:fetch(Pid, Filter, #{limit => 1}, Cursor),
            Parent ! {fetched, self(), Result},
            Next = case Result of {ok, _, C} -> C; _ -> Cursor end,
            reader(Pid, Parent, Next);
        {'$gen_cast', _} = Event ->
            Parent ! Event,
            reader(Pid, Parent, Cursor)
    end.

release_page() ->
    case get(gated_worker) of
        undefined -> ok;
        Worker -> Worker ! release_page, ok
    end.

matching() ->
    receive {matching, Cursor, Worker} -> put(gated_worker, Worker), Cursor
    after 5000 -> ct:fail(page_not_started) end.

fetched(Owner) ->
    receive {fetched, Owner, Result} -> Result
    after 5000 -> ct:fail(fetch_not_returned) end.

kill_reader(Owner) ->
    Mon = monitor(process, Owner),
    exit(Owner, kill),
    receive {'DOWN', Mon, process, Owner, killed} -> ok
    after 5000 -> ct:fail(reader_not_stopped) end.

assert_released(Pid) ->
    rabbit_ct_helpers:eventually(
      ?_assertMatch(#{active_read_workers := 0}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
    ?assertMatch(#{active_fetches := 0, deferred_reads := 0}, rabbit_mqtt_retainer:info(Pid)).

missing_supervisor_is_reported(_Config) ->
    ?assertEqual(undefined, whereis(rabbit_mqtt_retainer_sup)),
    ?assertMatch({error, {noproc, _}},
                 rabbit_mqtt_retainer_sup:start_child_for_vhost(<<"missing-supervisor">>)).

async_pages(Mod) ->
    Parent = self(),
    ok = meck:expect(Mod, read_handle, fun(store_state) -> {ok, read_state} end),
    ok = meck:expect(Mod, match, fun(_, _, _, read_state) ->
        Parent ! {reading, self()},
        receive
            release_page -> {ok, [], done};
            fail_page -> error(read_failed)
        after 5000 -> error(page_not_released)
        end
    end).

reading() ->
    receive {reading, Worker} -> Worker
    after 5000 -> ct:fail(read_not_started) end.

async_read_allows_writes(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, store_batch, fun(Writes, State) ->
            Parent ! write_submitted,
            {State, [{maps:get(ref, W), ok} || W <- Writes]}
        end),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            Worker = reading(),
            ?assertNotEqual(Pid, Worker),
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, self(), stored),
            receive write_submitted -> ok after 1000 -> ct:fail(write_blocked) end,
            receive {'$gen_cast', {queue_event, retained, {stored, ok}}} -> ok
            after 1000 -> ct:fail(confirm_blocked) end,
            Worker ! release_page,
            ?assertEqual({ok, [], done}, fetched(Owner)),
            assert_released(Pid)
        end)
    end).

async_read_observes_barrier(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, store_batch, fun([#{ref := Ref}], State) ->
            Parent ! {pending_write, Ref},
            {State, [{Ref, pending}]}
        end),
        with_reader(Pid, fun(Owner) ->
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, stored),
            Ref = receive {pending_write, R} -> R after 5000 -> ct:fail(no_write) end,
            Owner ! {fetch, <<"#">>},
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            ?assertEqual(0, meck:num_calls(Mod, match, '_')),
            Pid ! {mqtt_retained_store, [{Ref, ok}]},
            Worker = reading(),
            Worker ! release_page,
            ?assertEqual({ok, [], done}, fetched(Owner)),
            assert_released(Pid)
        end)
    end).

deferred_read_allows_later_writes(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, store_batch, fun([#{ref := Ref}], State) ->
            Parent ! {pending_write, Ref},
            {State, [{Ref, pending}]}
        end),
        with_reader(Pid, fun(Owner) ->
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, first),
            First = receive {pending_write, R1} -> R1 after 5000 -> ct:fail(no_write) end,
            Owner ! {fetch, <<"#">>},
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"b">>, Msg#mqtt_msg{topic = <<"b">>},
                                                 self(), second),
            Second = receive {pending_write, R2} -> R2 after 5000 -> ct:fail(write_blocked) end,
            Pid ! {mqtt_retained_store, [{First, ok}]},
            Worker = reading(),
            Worker ! release_page,
            ?assertEqual({ok, [], done}, fetched(Owner)),
            Pid ! {mqtt_retained_store, [{Second, ok}]},
            assert_released(Pid)
        end)
    end).

read_waits_for_waiting_writes(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, store_batch, fun([#{ref := Ref}], State) ->
            Parent ! {pending_write, Ref},
            {State, [{Ref, pending}]}
        end),
        with_reader(Pid, fun(Owner) ->
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, first),
            First = receive {pending_write, R1} -> R1 after 5000 -> ct:fail(no_write) end,
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, second),
            ?assertMatch(#{waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
            Owner ! {fetch, <<"#">>},
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            Pid ! {mqtt_retained_store, [{First, ok}]},
            Second = receive {pending_write, R2} -> R2 after 5000 -> ct:fail(write_blocked) end,
            ?assertMatch(#{deferred_reads := 1, active_read_workers := 0},
                         rabbit_mqtt_retainer:info(Pid)),
            Pid ! {mqtt_retained_store, [{Second, ok}]},
            Worker = reading(),
            Worker ! release_page,
            ?assertEqual({ok, [], done}, fetched(Owner)),
            assert_released(Pid)
        end)
    end).

async_read_owner_death(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            Worker = reading(),
            Mon = monitor(process, Worker),
            kill_reader(Owner),
            receive {'DOWN', Mon, process, Worker, killed} -> ok
            after 1000 -> ct:fail(worker_not_cancelled) end,
            assert_released(Pid)
        end)
    end).

async_read_retainer_death(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            Worker = reading(),
            Mon = monitor(process, Worker),
            gen_batch_server:stop(Pid),
            receive {'DOWN', Mon, process, Worker, killed} -> ok
            after 1000 -> ct:fail(worker_not_stopped) end,
            ?assertMatch({error, _}, fetched(Owner))
        end)
    end).

stopping_the_retainer_answers_deferred_reads(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        ok = meck:expect(Mod, store_batch, fun(Writes, State) ->
            {State, [{maps:get(ref, W), pending} || W <- Writes]}
        end),
        with_reader(Pid, fun(Owner) ->
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, Owner, stored),
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{in_flight := 1, waiting := 0}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            Owner ! {fetch, <<"#">>},
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            ok = gen_batch_server:stop(Pid),
            ?assertEqual({error, store_stopped}, fetched(Owner)),
            receive {'$gen_cast', {queue_event, retained, {stored, {error, store_stopped}}}} -> ok
            after 1000 -> ct:fail(write_not_answered) end,
            ?assert(meck:called(Mod, terminate, [store_state]))
        end)
    end).

async_read_failure(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            reading() ! fail_page,
            ?assertEqual({error, {error, read_failed}}, fetched(Owner)),
            assert_released(Pid)
        end)
    end).

async_reads_are_bounded(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        Owners = [spawn(fun() -> reader(Pid, Parent, start) end) || _ <- lists:seq(1, 65)],
        try
            [Owner ! {fetch, <<"#">>} || Owner <- Owners],
            Workers = [reading() || _ <- lists:seq(1, 64)],
            rabbit_ct_helpers:eventually(
              ?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100),
            ?assertMatch(#{active_read_workers := 64}, rabbit_mqtt_retainer:info(Pid)),
            ok = meck:expect(Mod, store_batch, fun(Writes, State) ->
                {State, [{maps:get(ref, W), ok} || W <- Writes]}
            end),
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, self(), stored),
            receive {'$gen_cast', {queue_event, retained, {stored, ok}}} -> ok
            after 1000 -> ct:fail(write_blocked_at_capacity) end,
            hd(Workers) ! release_page,
            Last = reading(),
            [W ! release_page || W <- tl(Workers) ++ [Last]],
            [?assertEqual({ok, [], done}, fetched(O)) || O <- Owners],
            assert_released(Pid)
        after [exit(O, kill) || O <- Owners] end
    end).

async_read_timeout(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        ok = meck:new(gen_batch_server, [passthrough, no_link]),
        try
            ok = meck:expect(gen_batch_server, call, fun(Server, Request, _Timeout) ->
                meck:passthrough([Server, Request, 100])
            end),
            with_reader(Pid, fun(Owner) ->
                Owner ! {fetch, <<"#">>},
                Worker = reading(),
                Mon = monitor(process, Worker),
                ?assertMatch({error, {timeout, _}}, fetched(Owner)),
                receive {'DOWN', Mon, process, Worker, killed} -> ok
                after 1000 -> ct:fail(worker_not_cancelled) end,
                assert_released(Pid)
            end)
        after gen_batch_server:stop(Pid), meck:unload(gen_batch_server) end
    end).

async_read_handle_failure(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        ok = meck:expect(Mod, read_handle, fun(_) -> error(unavailable) end),
        ?assertEqual({error, {error, unavailable}},
                     rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, start)),
        assert_released(Pid)
    end).

async_read_worker_crash(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            exit(reading(), kill),
            ?assertEqual({error, {read_worker_down, killed}}, fetched(Owner)),
            assert_released(Pid)
        end)
    end).

later_pages_skip_the_barrier(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, match, fun
            (_, _, start, read_state) -> {ok, [], {continue, position}};
            (_, _, {continue, position}, read_state) -> {ok, [], done}
        end),
        ok = meck:expect(Mod, store_batch, fun([#{ref := Ref}], State) ->
            Parent ! {pending_write, Ref},
            {State, [{Ref, pending}]}
        end),
        {ok, [], Cursor} = rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, start),
        Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
        rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, Msg, self(), stored),
        Ref = receive {pending_write, R} -> R after 5000 -> ct:fail(no_write) end,
        ?assertEqual({ok, [], done}, rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, Cursor)),
        Pid ! {mqtt_retained_store, [{Ref, ok}]},
        assert_released(Pid)
    end).

async_pages_keep_the_cursor(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        Parent = self(),
        ok = meck:expect(Mod, match, fun
            (_, _, start, read_state) -> {ok, [], {continue, position}};
            (_, _, {continue, position}, read_state) ->
                Parent ! {reading, self()},
                {ok, [], done}
        end),
        {ok, [], Cursor} = rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, start),
        ?assertEqual({ok, [], done}, rabbit_mqtt_retainer:fetch(Pid, <<"#">>, #{limit => 1}, Cursor)),
        ?assertNotEqual(Pid, reading()),
        assert_released(Pid)
    end).

async_retainer_is_killed(_Config) ->
    with_retainer(fun(Mod, Pid) ->
        async_pages(Mod),
        with_reader(Pid, fun(Owner) ->
            Owner ! {fetch, <<"#">>},
            Worker = reading(),
            Mon = monitor(process, Worker),
            unlink(Pid),
            exit(Pid, kill),
            receive {'DOWN', Mon, process, Worker, killed} -> ok
            after 1000 -> ct:fail(worker_survived_retainer) end,
            ?assertMatch({error, _}, fetched(Owner))
        end)
    end).
