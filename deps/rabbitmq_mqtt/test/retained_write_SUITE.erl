%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(retained_write_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include("rabbit_mqtt_packet.hrl").

all() ->
    [write_metrics,
     purge_waits_for_submitted_writes,
     purge_waits_for_waiting_writes,
     purge_waits_for_uncertain_writes,
     cancelled_purge_keeps_messages,
     different_topics_complete_out_of_order,
     same_topic_waits_for_completion,
     read_waits_only_for_its_owner,
     unconfirmed_write_to_a_busy_topic_waits,
     later_unconfirmed_write_supersedes_a_waiting_one,
     write_superseded_behind_a_purge,
     confirmed_write_is_not_superseded,
     waiting_write_survives_its_publisher,
     admission_bounds_bytes,
     unavailable_store_bounds_writes,
     uncertain_writes_keep_their_topic,
     uncertain_writes_are_not_rechecked,
     submitted_writes_survive_their_owner,
     backend_down_completes_write,
     backend_timeout_completes_write,
     stale_retainer_events_are_ignored,
     retainer_timer_expires_a_message,
     failed_expiry_retries_and_releases_quota,
     expiry_retry_does_not_delete_a_replacement,
     due_expiry_retry_does_not_delete_a_replacement,
     queued_expiry_retry_does_not_delete_a_replacement,
     failed_replacement_does_not_cancel_expiry_retry,
     uncertain_expiry_waits_for_a_terminal_result,
     queued_expiry_retry_waits_for_capacity,
     queued_expiry_timeout_is_retried,
     expiry_does_not_delete_a_replacement,
     queued_expiry_does_not_delete_a_replacement,
     stop_uses_the_current_batch_state,
     stop_does_not_repeat_a_completion,
     direct_admission_failure_is_reported_once].

suite() -> [{timetrap, {seconds, 30}}].

init_per_testcase(TestCase, Config) ->
    Keys = [retained_message_store, retained_message_store_max_messages,
            retained_message_store_max_size_bytes, retained_message_store_max_in_flight,
            retained_message_store_max_in_flight_bytes, retained_store_test_control],
    Previous = [{K, application:get_env(rabbitmq_mqtt, K)} || K <- Keys],
    Tag = make_ref(),
    lists:foreach(fun({K, V}) -> application:set_env(rabbitmq_mqtt, K, V) end,
                  lists:zip(Keys, [rabbit_mqtt_retained_msg_store_test, infinity, infinity,
                                   2, 1048576, #{writes => pending, observer => self(), tag => Tag}])),
    case TestCase of
        Case when Case =:= confirmed_write_is_not_superseded; Case =:= admission_bounds_bytes ->
            application:set_env(rabbitmq_mqtt, retained_message_store_max_in_flight, 4);
        failed_expiry_retries_and_releases_quota ->
            application:set_env(rabbitmq_mqtt, retained_message_store_max_messages, 1);
        _ -> ok
    end,
    ok = meck:new(rabbit, [passthrough, no_link]),
    ok = meck:expect(rabbit, data_dir, 0, <<"unused">>),
    rabbit_mqtt_retained_metrics:init(),
    {ok, Pid} = rabbit_mqtt_retainer:start_link(<<"async-api">>),
    [{retainer, Pid}, {tag, Tag}, {previous, Previous} | Config].

end_per_testcase(_, Config) ->
    Pid = ?config(retainer, Config),
    case is_process_alive(Pid) of true -> gen_batch_server:stop(Pid); false -> ok end,
    meck:unload(rabbit),
    lists:foreach(fun({K, undefined}) -> application:unset_env(rabbitmq_mqtt, K);
                     ({K, {ok, V}}) -> application:set_env(rabbitmq_mqtt, K, V)
                  end, ?config(previous, Config)).

purge_waits_for_submitted_writes(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    Parent = self(),
    spawn_link(fun() -> Parent ! {purged, rabbit_mqtt_retainer:purge(Pid)} end),
    await_reads(Pid),
    complete(Pid, A, ok),
    confirmed(A, ok),
    receive {purged, ok} -> ok after 5000 -> ct:fail(purge_not_completed) end,
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    B = submit(Config, <<"a">>, <<"second">>),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch([{_, #mqtt_msg{payload = <<"second">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

purge_waits_for_waiting_writes(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request(Pid, <<"a">>, <<"second">>),
    Parent = self(),
    spawn_link(fun() -> Parent ! {purged, rabbit_mqtt_retainer:purge(Pid)} end),
    await_reads(Pid),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    {C, _} = request(Pid, <<"c">>, <<"third">>),
    not_submitted(Config),
    complete(Pid, B, ok),
    confirmed(B, ok),
    receive {purged, ok} -> ok after 5000 -> ct:fail(purge_not_completed) end,
    submitted(Config, C),
    complete(Pid, C, ok),
    confirmed(C, ok),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    ?assertMatch([_], rabbit_mqtt_retainer:fetch(Pid, <<"c">>)).

purge_waits_for_uncertain_writes(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    complete(Pid, A, {uncertain, timeout}),
    confirmed(A, {error, timeout}),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    Parent = self(),
    spawn_link(fun() -> Parent ! {purged, rabbit_mqtt_retainer:purge(Pid)} end),
    await_reads(Pid),
    complete(Pid, A, ok),
    receive {purged, ok} -> ok after 5000 -> ct:fail(purge_not_completed) end,
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

cancelled_purge_keeps_messages(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    Ref = make_ref(),
    ?assertException(exit, {timeout, _}, gen_batch_server:call(Pid, {purge, Ref}, 10)),
    await_reads(Pid),
    {B, _} = request(Pid, <<"b">>, <<"second">>),
    not_submitted(Config),
    gen_batch_server:cast(Pid, {cancel_purge, Ref}),
    ?assertMatch(#{deferred_reads := 0}, rabbit_mqtt_retainer:info(Pid)),
    submitted(Config, B),
    complete(Pid, A, ok),
    confirmed(A, ok),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch([{_, #mqtt_msg{payload = <<"first">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

different_topics_complete_out_of_order(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"a">>),
    B = submit(Config, <<"b">>, <<"b">>),
    {C, _} = request(Pid, <<"c">>, <<"c">>),
    ?assertMatch(#{in_flight := 2, waiting := 0}, rabbit_mqtt_retainer:info(Pid)),
    confirmed(C, {error, overloaded}),
    not_submitted(Config),
    complete(Pid, B, ok),
    confirmed(B, ok),
    Retry = submit(Config, <<"c">>, <<"retry">>),
    complete(Pid, Retry, ok),
    confirmed(Retry, ok),
    complete(Pid, A, ok),
    confirmed(A, ok),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)).

same_topic_waits_for_completion(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request(Pid, <<"a">>, <<"second">>),
    ?assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
    not_submitted(Config),
    Read = read(Pid, <<"a">>),
    await_reads(Pid),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    ?assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"second">>}}], page(Read)).

read_waits_only_for_its_owner(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    Parent = self(),
    spawn_link(fun() -> Parent ! {read, rabbit_mqtt_retainer:fetch(Pid, <<"#">>)} end),
    receive {read, []} -> ok after 5000 -> ct:fail(read_waited_for_another_owner) end,
    Read = read(Pid, <<"#">>),
    await_reads(Pid),
    complete(Pid, A, ok),
    confirmed(A, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"first">>}}], page(Read)).

unconfirmed_write_to_a_busy_topic_waits(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request_unconfirmed(Pid, <<"a">>, <<"second">>),
    not_submitted(Config),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"second">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)).

later_unconfirmed_write_supersedes_a_waiting_one(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request_unconfirmed(Pid, <<"a">>, <<"second">>),
    {C, _} = request_unconfirmed(Pid, <<"a">>, <<"third">>),
    confirmed(B, ok),
    ?assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, C),
    complete(Pid, C, ok),
    confirmed(C, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"third">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    ?assertEqual(1, write_metric(superseded)).

write_superseded_behind_a_purge(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    Parent = self(),
    spawn_link(fun() -> Parent ! {purged, rabbit_mqtt_retainer:purge(Pid)} end),
    await_reads(Pid),
    {B, _} = request_unconfirmed(Pid, <<"b">>, <<"second">>),
    {C, _} = request_unconfirmed(Pid, <<"b">>, <<"third">>),
    confirmed(B, ok),
    not_submitted(Config),
    ?assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    confirmed(A, ok),
    receive {purged, ok} -> ok after 5000 -> ct:fail(purge_not_completed) end,
    submitted(Config, C),
    not_submitted(Config),
    complete(Pid, C, ok),
    confirmed(C, ok),
    ?assertMatch([{<<"b">>, #mqtt_msg{payload = <<"third">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"#">>)),
    ?assertMatch(#{in_flight := 0, waiting := 0}, rabbit_mqtt_retainer:info(Pid)).

confirmed_write_is_not_superseded(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request_unconfirmed(Pid, <<"a">>, <<"second">>),
    {C, _} = request(Pid, <<"a">>, <<"third">>),
    {D, _} = request_unconfirmed(Pid, <<"a">>, <<"fourth">>),
    ?assertMatch(#{in_flight := 1, waiting := 3}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    not_submitted(Config),
    complete(Pid, B, ok),
    confirmed(B, ok),
    submitted(Config, C),
    not_submitted(Config),
    complete(Pid, C, ok),
    confirmed(C, ok),
    submitted(Config, D),
    complete(Pid, D, ok),
    confirmed(D, ok),
    ?assertEqual(0, write_metric(superseded)).

waiting_write_survives_its_publisher(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    Parent = self(),
    {Owner, Mon} = spawn_monitor(fun() ->
        {Ref, _} = request_unconfirmed(Pid, <<"a">>, <<"waiting">>),
        Parent ! {requested_by_owner, Ref}
    end),
    B = receive {requested_by_owner, R} -> R after 5000 -> ct:fail(owner_not_requested) end,
    receive {'DOWN', Mon, process, Owner, normal} -> ok after 5000 -> ct:fail(owner_not_stopped) end,
    ?assertMatch(#{waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    complete(Pid, B, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"waiting">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

admission_bounds_bytes(Config) ->
    Pid = ?config(retainer, Config),
    Payload = binary:copy(<<"x">>, 600000),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request_unconfirmed(Pid, <<"a">>, Payload),
    {Other, _} = request(Pid, <<"other">>, Payload),
    confirmed(Other, {error, overloaded}),
    {C, _} = request_unconfirmed(Pid, <<"a">>, binary:copy(<<"x">>, 1048576)),
    confirmed(C, {error, overloaded}),
    #{in_flight := 1, admitted_bytes := Bytes, waiting := 1} = rabbit_mqtt_retainer:info(Pid),
    ?assert(Bytes >= byte_size(Payload)),
    ?assert(Bytes =< 1048576),
    complete(Pid, A, ok),
    confirmed(A, ok),
    submitted(Config, B),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch(#{admitted_bytes := 0}, rabbit_mqtt_retainer:info(Pid)),
    D = submit(Config, <<"d">>, Payload),
    {E, _} = request(Pid, <<"e">>, Payload),
    confirmed(E, {error, overloaded}),
    complete(Pid, D, ok),
    confirmed(D, ok).

unavailable_store_bounds_writes(Config) ->
    Mod = rabbit_mqtt_retained_msg_store_test,
    ok = meck:new(Mod, [passthrough, no_link]),
    ok = meck:expect(Mod, recover, 2, meck:raise(error, unavailable)),
    {ok, Pid} = rabbit_mqtt_retainer:start_link(<<"unavailable">>),
    try
        Payload = binary:copy(<<"x">>, 600000),
        {A, _} = request(Pid, <<"a">>, Payload),
        {B, _} = request(Pid, <<"b">>, Payload),
        confirmed(B, {error, overloaded}),
        {C, _} = request(Pid, <<"c">>, <<"small">>),
        {D, _} = request(Pid, <<"d">>, <<"extra">>),
        confirmed(D, {error, overloaded}),
        ?assertMatch(#{waiting := 2, store_available := false}, rabbit_mqtt_retainer:info(Pid)),
        ok = meck:expect(Mod, recover, 2, {error, uninitialized}),
        Pid ! {rabbit_mqtt_retainer, start_store},
        Tag = ?config(tag, Config),
        receive {Tag, {writes, Pid, Writes}} ->
            ?assertEqual([A, C], [R || #{ref := R} <- Writes])
        after 5000 -> ct:fail(held_writes_not_submitted)
        end,
        complete(Pid, A, ok),
        complete(Pid, C, ok),
        confirmed(A, ok),
        confirmed(C, ok),
        ?assertMatch(#{waiting := 0, admitted_bytes := 0}, rabbit_mqtt_retainer:info(Pid))
    after gen_batch_server:stop(Pid), meck:unload(Mod) end.

uncertain_writes_keep_their_topic(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    {B, _} = request(Pid, <<"a">>, <<"second">>),
    complete(Pid, A, {uncertain, timeout}),
    confirmed(A, {error, timeout}),
    not_submitted(Config),
    ?assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    submitted(Config, B),
    complete(Pid, A, ok),
    complete(Pid, B, ok),
    confirmed(B, ok),
    Corr = get({?MODULE, A}),
    receive {'$gen_cast', {queue_event, retained, {Corr, _}}} -> ct:fail(duplicate_completion)
    after 100 -> ok
    end,
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"second">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

uncertain_writes_are_not_rechecked(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"first">>),
    complete(Pid, A, {uncertain, timeout}),
    confirmed(A, {error, timeout}),
    timer:sleep(1500),
    erlang:trace(Pid, true, ['receive']),
    try
        receive {trace, Pid, 'receive', {rabbit_mqtt_retainer, check_deadlines}} -> ct:fail(deadline_rechecked)
        after 2500 -> ok
        end
    after erlang:trace(Pid, false, ['receive']) end,
    complete(Pid, A, ok),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)).

backend_down_completes_write(Config) ->
    Pid = ?config(retainer, Config),
    Worker = spawn(fun() -> receive stop -> ok end end),
    try
        backend_event_completes_write(
          Config,
          fun() -> erlang:monitor(process, Worker) end,
          fun(Mon) -> {'DOWN', Mon, process, Worker, normal} end,
          fun() ->
              %% The monitor signal from the retainer can otherwise reach the worker after `stop`.
              rabbit_ct_helpers:eventually(
                ?_assertMatch({monitored_by, [Pid]}, erlang:process_info(Worker, monitored_by)), 10, 100),
              Worker ! stop
          end)
    after
        exit(Worker, kill)
    end.

backend_timeout_completes_write(Config) ->
    Topic = <<"a">>,
    backend_event_completes_write(
      Config,
      fun() -> erlang:start_timer(0, self(), Topic) end,
      fun(Timer) -> {timeout, Timer, Topic} end,
      fun() -> ok end).

backend_event_completes_write(Config, StartEvent, ExpectedEvent, TriggerEvent) ->
    Mod = rabbit_mqtt_retained_msg_store_test,
    Pid = ?config(retainer, Config),
    Parent = self(),
    ok = meck:new(Mod, [passthrough, no_link]),
    try
        ok = meck:expect(Mod, store_batch, fun(Writes, State0) ->
            {State, Results} = meck:passthrough([Writes, State0]),
            [#{ref := Ref}] = Writes,
            EventRef = StartEvent(),
            Parent ! {event_started, EventRef},
            {State#{completion_event => {ExpectedEvent(EventRef), Ref}}, Results}
        end),
        ok = meck:expect(Mod, handle_event, fun(Event, State = #{completion_event := {Expected, Ref}}) ->
            ?assertEqual(Expected, Event),
            Parent ! {backend_event, Event},
            meck:passthrough([{Mod, complete, [{Ref, ok}]}, maps:remove(completion_event, State)])
        end),
        Ref = submit(Config, <<"a">>, <<"value">>),
        Expected = receive {event_started, EventRef} -> ExpectedEvent(EventRef)
                   after 5000 -> ct:fail(backend_event_not_started) end,
        TriggerEvent(),
        receive {backend_event, Expected} -> ok
        after 5000 -> ct:fail(backend_event_not_forwarded) end,
        confirmed(Ref, ok),
        ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
        ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"value">>}}],
                     rabbit_mqtt_retainer:fetch(Pid, <<"a">>))
    after
        meck:unload(Mod)
    end.

stale_retainer_events_are_ignored(Config) ->
    Pid = ?config(retainer, Config),
    Pid ! {timeout, make_ref(), {rabbit_mqtt_retainer, expire, <<"a">>}},
    ?assertMatch(#{in_flight := 0, waiting := 0}, rabbit_mqtt_retainer:info(Pid)).

retainer_timer_expires_a_message(Config) ->
    Pid = ?config(retainer, Config),
    Topic = <<"a">>,
    Msg0 = #mqtt_msg{topic = Topic, payload = <<"old">>, retain = true, qos = 1,
                    props = #{'Message-Expiry-Interval' => 2}},
    {Ref, expiry} = rabbit_mqtt_retainer:store(Pid, Topic, Msg0, true, expiry),
    submitted(Config, Ref),
    complete(Pid, Ref, ok),
    receive {'$gen_cast', {queue_event, retained, {expiry, ok}}} -> ok
    after 5000 -> ct:fail(write_not_confirmed) end,
    Tag = ?config(tag, Config),
    DeleteRef = receive {Tag, {writes, Pid, [#{ref := R, topic := Topic, message := undefined}]}} -> R
                after 5000 -> ct:fail(expiry_not_submitted) end,
    complete(Pid, DeleteRef, ok),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, Topic)).

failed_expiry_retries_and_releases_quota(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
    {Rejected, _} = request(Pid, <<"b">>, <<"new">>),
    confirmed(Rejected, {error, quota_exceeded}),
    Retry = expiry_submitted(Config),
    ?assertNotEqual(Delete, Retry),
    complete(Pid, Retry, ok),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
    New = submit(Config, <<"b">>, <<"new">>),
    complete(Pid, New, ok),
    confirmed(New, ok).

expiry_retry_does_not_delete_a_replacement(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    Replacement = submit(Config, <<"a">>, <<"replacement">>),
    complete(Pid, Replacement, ok),
    confirmed(Replacement, ok),
    no_expiry(Config, 1200),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"replacement">>}}],
                 rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

due_expiry_retry_does_not_delete_a_replacement(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    Replacement = submit(Config, <<"a">>, <<"replacement">>),
    no_expiry(Config, 1200),
    complete(Pid, Replacement, ok),
    confirmed(Replacement, ok),
    ?assertMatch(#{in_flight := 0, waiting := 0}, rabbit_mqtt_retainer:info(Pid)),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"replacement">>}}],
                 rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    no_expiry(Config, 100).

failed_replacement_does_not_cancel_expiry_retry(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    Replacement = submit(Config, <<"a">>, <<"replacement">>),
    no_expiry(Config, 1200),
    complete(Pid, Replacement, {error, unavailable}),
    confirmed(Replacement, {error, unavailable}),
    Retry = expiry_submitted(Config),
    complete(Pid, Retry, ok),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

queued_expiry_retry_does_not_delete_a_replacement(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    Replacement = submit(Config, <<"a">>, <<"replacement">>),
    rabbit_ct_helpers:eventually(
      ?_assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)), 20, 100),
    complete(Pid, Replacement, ok),
    confirmed(Replacement, ok),
    ?assertMatch(#{in_flight := 0, waiting := 0}, rabbit_mqtt_retainer:info(Pid)),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"replacement">>}}],
                 rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    no_expiry(Config, 100).

uncertain_expiry_waits_for_a_terminal_result(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {uncertain, timeout}),
    no_expiry(Config, 1200),
    ?assertMatch(#{in_flight := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, Delete, {error, unavailable}),
    Retry = expiry_submitted(Config),
    complete(Pid, Retry, ok),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

queued_expiry_retry_waits_for_capacity(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    A = submit(Config, <<"b">>, <<"b">>),
    B = submit(Config, <<"c">>, <<"c">>),
    no_expiry(Config, 1200),
    ?assertMatch(#{in_flight := 2, waiting := 0}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, A, ok),
    confirmed(A, ok),
    Retry = expiry_submitted(Config),
    complete(Pid, Retry, ok),
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

queued_expiry_timeout_is_retried() -> [{timetrap, {seconds, 60}}].

queued_expiry_timeout_is_retried(Config) ->
    Pid = ?config(retainer, Config),
    Delete = expiring_message(Config),
    complete(Pid, Delete, {error, unavailable}),
    A = submit(Config, <<"a">>, <<"replacement">>),
    rabbit_ct_helpers:eventually(
      ?_assertMatch(#{in_flight := 1, waiting := 1}, rabbit_mqtt_retainer:info(Pid)), 20, 100),
    rabbit_ct_helpers:eventually(
      ?_assertMatch(#{in_flight := 1, waiting := 0}, rabbit_mqtt_retainer:info(Pid)), 320, 100),
    complete(Pid, A, {error, unavailable}),
    Retry = expiry_submitted(Config),
    complete(Pid, Retry, ok),
    ?assertEqual([], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

expiring_message(Config) ->
    Pid = ?config(retainer, Config),
    Msg0 = #mqtt_msg{topic = <<"a">>, payload = <<"old">>, retain = true, qos = 1,
                    props = #{'Message-Expiry-Interval' => 2}},
    {Ref, expiry} = rabbit_mqtt_retainer:store(Pid, <<"a">>, Msg0, true, expiry),
    submitted(Config, Ref),
    complete(Pid, Ref, ok),
    receive {'$gen_cast', {queue_event, retained, {expiry, ok}}} -> ok
    after 5000 -> ct:fail(write_not_confirmed) end,
    expiry_submitted(Config).

expiry_submitted(Config) ->
    Pid = ?config(retainer, Config),
    Tag = ?config(tag, Config),
    receive {Tag, {writes, Pid, [#{ref := Ref, topic := <<"a">>, message := undefined}]}} -> Ref
    after 5000 -> ct:fail(expiry_not_submitted) end.

no_expiry(Config, Timeout) ->
    Tag = ?config(tag, Config),
    receive {Tag, {writes, _, Writes}} -> ct:fail({unexpected_expiry, Writes})
    after Timeout -> ok end.

expiry_does_not_delete_a_replacement(Config) ->
    Pid = ?config(retainer, Config),
    Msg0 = #mqtt_msg{topic = <<"a">>, payload = <<"old">>, retain = true, qos = 1,
                     props = #{'Message-Expiry-Interval' => 2}},
    {A, old} = rabbit_mqtt_retainer:store(Pid, <<"a">>, Msg0, true, old),
    submitted(Config, A),
    complete(Pid, A, ok),
    receive {'$gen_cast', {queue_event, retained, {old, ok}}} -> ok after 5000 -> ct:fail(old_not_stored) end,
    B = submit(Config, <<"a">>, <<"replacement">>),
    receive after 2200 -> ok end,
    complete(Pid, B, ok),
    confirmed(B, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"replacement">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)).

submitted_writes_survive_their_owner(Config) ->
    Pid = ?config(retainer, Config),
    Parent = self(),
    {Owner, Mon} = spawn_monitor(fun() ->
        {Ref, _} = request(Pid, <<"a">>, <<"submitted">>),
        Parent ! {submitted_by_owner, Ref}
    end),
    Ref = receive {submitted_by_owner, R} -> R after 5000 -> ct:fail(owner_not_submitted) end,
    receive {'DOWN', Mon, process, Owner, normal} -> ok after 5000 -> ct:fail(owner_not_stopped) end,
    submitted(Config, Ref),
    ?assertMatch(#{in_flight := 1}, rabbit_mqtt_retainer:info(Pid)),
    complete(Pid, Ref, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"submitted">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)).

queued_expiry_does_not_delete_a_replacement(Config) ->
    Pid = ?config(retainer, Config),
    Old = #mqtt_msg{topic = <<"a">>, payload = <<"old">>, retain = true, qos = 1,
                    props = #{'Message-Expiry-Interval' => 2}},
    {A, old} = rabbit_mqtt_retainer:store(Pid, <<"a">>, Old, true, old),
    submitted(Config, A),
    complete(Pid, A, ok),
    receive {'$gen_cast', {queue_event, retained, {old, ok}}} -> ok after 5000 -> ct:fail(old_not_stored) end,
    B = submit(Config, <<"a">>, <<"failed replacement">>),
    {C, _} = request(Pid, <<"a">>, <<"new">>),
    receive after 2200 -> ok end,
    complete(Pid, B, {error, unavailable}),
    confirmed(B, {error, unavailable}),
    submitted(Config, C),
    complete(Pid, C, ok),
    confirmed(C, ok),
    ?assertMatch([{<<"a">>, #mqtt_msg{payload = <<"new">>}}], rabbit_mqtt_retainer:fetch(Pid, <<"a">>)),
    ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)).

stop_uses_the_current_batch_state(Config) ->
    {ok, State0} = rabbit_mqtt_retainer:init(<<"batch-stop">>),
    {A, _} = request(self(), <<"before">>, <<"before">>),
    W1 = receive {'$gen_cast', {store, R1}} -> R1 after 5000 -> ct:fail(no_request) end,
    {B, _} = request(self(), <<"after">>, <<"after">>),
    W2 = receive {'$gen_cast', {store, R2}} -> R2 after 5000 -> ct:fail(no_request) end,
    {ok, [], State, {continue, {stop, normal}}} = rabbit_mqtt_retainer:handle_batch(
        [{cast, {store, W1}}, {info, stop}, {cast, {store, W2}}], State0),
    confirmed(B, {error, store_stopped}),
    {stop, normal} = rabbit_mqtt_retainer:handle_continue({stop, normal}, State),
    rabbit_mqtt_retainer:terminate(normal, State),
    confirmed(A, {error, store_stopped}),
    not_submitted(Config).

stop_does_not_repeat_a_completion(Config) ->
    {ok, State0} = rabbit_mqtt_retainer:init(<<"batch-complete-stop">>),
    {Ref, _} = request(self(), <<"a">>, <<"value">>),
    W = receive {'$gen_cast', {store, R}} -> R after 5000 -> ct:fail(no_request) end,
    {ok, [], State1} = rabbit_mqtt_retainer:handle_batch([{cast, {store, W}}], State0),
    submitted(Config, Ref),
    Event = {rabbit_mqtt_retained_msg_store_test, complete, [{Ref, ok}]},
    {ok, [], State3, {continue, {stop, normal}}} = rabbit_mqtt_retainer:handle_batch(
        [{info, Event}, {info, stop}], State1),
    confirmed(Ref, ok),
    rabbit_mqtt_retainer:terminate(normal, State3),
    Corr = get({?MODULE, Ref}),
    receive {'$gen_cast', {queue_event, retained, {Corr, _}}} -> ct:fail(duplicate_completion)
    after 100 -> ok end.

direct_admission_failure_is_reported_once(Config) ->
    Pid = ?config(retainer, Config),
    Parent = self(),
    Corr = make_ref(),
    Msg = #mqtt_msg{topic = <<"oversized">>, payload = binary:copy(<<"x">>, 2097152), props = #{}},
    spawn_link(fun() ->
        ok = rabbit_mqtt_retainer:store_confirmed(Pid, <<"oversized">>, Msg, Parent, Corr),
        Parent ! {returned, Corr}
    end),
    receive {'$gen_cast', {queue_event, retained, {Corr, {error, overloaded}}}} -> ok
    after 5000 -> ct:fail(admission_failure_missing) end,
    receive {returned, Corr} -> ok after 5000 -> ct:fail(caller_not_released) end,
    receive {'$gen_cast', {queue_event, retained, {Corr, _}}} -> ct:fail(duplicate_completion)
    after 100 -> ok end.

request(Pid, Topic, Payload) ->
    Msg = #mqtt_msg{topic = Topic, payload = Payload, retain = true, qos = 1, props = #{}},
    {Ref, Corr} = rabbit_mqtt_retainer:store(Pid, Topic, Msg, true, {test, make_ref()}),
    put({?MODULE, Ref}, Corr),
    {Ref, Corr}.

request_unconfirmed(Pid, Topic, Payload) ->
    Msg = #mqtt_msg{topic = Topic, payload = Payload, retain = true, qos = 0, props = #{}},
    {Ref, Corr} = rabbit_mqtt_retainer:store(Pid, Topic, Msg, false, undefined),
    put({?MODULE, Ref}, Corr),
    {Ref, Corr}.

not_submitted(Config) ->
    Tag = ?config(tag, Config),
    receive {Tag, {writes, _, Writes}} -> ct:fail({unexpected_submission, Writes})
    after 100 -> ok
    end.

submit(Config, Topic, Payload) ->
    {Ref, _} = request(?config(retainer, Config), Topic, Payload),
    submitted(Config, Ref),
    Ref.

submitted(Config, Ref) ->
    Tag = ?config(tag, Config),
    receive {Tag, {writes, _, Writes}} -> ?assert(lists:any(fun(W) -> maps:get(ref, W) =:= Ref end, Writes))
    after 5000 -> ct:fail(write_not_submitted)
    end.

complete(Pid, Ref, Result) -> Pid ! {rabbit_mqtt_retained_msg_store_test, complete, [{Ref, Result}]}.

confirmed(Ref, Result) ->
    Corr = get({?MODULE, Ref}),
    receive {'$gen_cast', {queue_event, retained, {Corr, Result}}} -> ok
    after 5000 -> ct:fail({missing_completion, Result})
    end.

read(Pid, Filter) ->
    {ok, Ref} = rabbit_mqtt_retainer:fetch_page(Pid, Filter, #{limit => 128}, start),
    Ref.

page(Ref) ->
    receive {'$gen_cast', {queue_event, retained_replay, {page, Ref, {ok, Msgs, done}}}} -> Msgs
    after 5000 -> ct:fail(read_barrier_failed)
    end.

await_reads(Pid) ->
    rabbit_ct_helpers:eventually(?_assertMatch(#{deferred_reads := 1}, rabbit_mqtt_retainer:info(Pid)), 10, 100).

write_metrics(Config) ->
    Pid = ?config(retainer, Config),
    A = submit(Config, <<"a">>, <<"value">>),
    _ = rabbit_mqtt_retainer:info(Pid),
    ?assertEqual(1, pending_metric(Pid, 3)),
    Pid ! {mqtt_retained_store, [{A, {uncertain, timeout}}]},
    confirmed(A, {error, timeout}),
    _ = rabbit_mqtt_retainer:info(Pid),
    ?assertEqual(0, pending_metric(Pid, 3)),
    ?assertEqual(1, pending_metric(Pid, 4)),
    ?assertEqual(1, write_metric(timeout)),
    complete(Pid, A, ok),
    _ = rabbit_mqtt_retainer:info(Pid),
    ?assertEqual(0, pending_metric(Pid, 4)),
    ?assertEqual(0, write_metric(ok)),
    B = submit(Config, <<"b">>, <<"value">>),
    complete(Pid, B, ok),
    confirmed(B, ok),
    _ = rabbit_mqtt_retainer:info(Pid),
    ?assertEqual(1, write_metric(ok)).

pending_metric(Pid, Position) ->
    [Row] = [R || R <- rabbit_mqtt_retained_metrics:snapshot(),
                  element(1, R) =:= {writes, <<"async-api">>, Pid}],
    element(Position, Row).

write_metric(Outcome) ->
    [N] = [Value || {{counter, <<"async-api">>, writes_total, O}, Value} <- rabbit_mqtt_retained_metrics:snapshot(),
                    O =:= Outcome],
    N.
