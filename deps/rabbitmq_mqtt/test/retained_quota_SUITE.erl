%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(retained_quota_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").
-include("rabbit_mqtt_packet.hrl").

all() -> [batch_reserves_message_count,
          batch_reserves_bytes,
          batch_overwrites_do_not_use_an_extra_slot,
          staged_shrinks_do_not_release_capacity,
          shrinking_overwrites_fit_over_the_limit,
          staged_overwrites_are_looked_up_once,
          pending_writes_reserve_capacity,
          failed_writes_release_capacity,
          uncertain_writes_keep_capacity,
          pending_deletes_do_not_release_capacity,
          purge_resets_usage_read_in_the_same_batch,
          rejected_write_applies_the_delete_it_replaced].

suite() -> [{timetrap, {seconds, 30}}].

batch_reserves_message_count(_Config) ->
    batch(1, infinity, immediate, [],
          [message(<<"a">>, <<"first">>), message(<<"b">>, <<"second">>)],
          fun(Tab) ->
              confirmed(<<"a">>, ok),
              confirmed(<<"b">>, {error, quota_exceeded}),
              ?assertEqual(1, ets:info(Tab, size))
          end).

batch_reserves_bytes(_Config) ->
    A = message(<<"a">>, <<"first">>),
    batch(infinity, size(A), immediate, [], [A, message(<<"b">>, <<"other">>)],
          fun(Tab) ->
              confirmed(<<"a">>, ok),
              confirmed(<<"b">>, {error, quota_exceeded}),
              ?assertEqual(#{count => 1, size_bytes => size(A)}, rabbit_mqtt_retained_msg_store_test:info(Tab))
          end).

batch_overwrites_do_not_use_an_extra_slot(_Config) ->
    batch(2, infinity, immediate, [message(<<"a">>, <<"old">>)],
          [message(<<"a">>, <<"new">>), message(<<"b">>, <<"second">>)],
          fun(Tab) ->
              confirmed(<<"a">>, ok),
              confirmed(<<"b">>, ok),
              ?assertEqual(2, ets:info(Tab, size))
          end).

staged_shrinks_do_not_release_capacity(_Config) ->
    Old = message(<<"a">>, binary:copy(<<"x">>, 100)),
    batch(infinity, size(Old), failing, [Old],
          [message(<<"a">>, <<"new">>), message(<<"b">>, <<"second">>)],
          fun(Tab) ->
              confirmed(<<"a">>, {error, unavailable}),
              confirmed(<<"b">>, {error, quota_exceeded}),
              ?assertEqual(Old, rabbit_mqtt_retained_msg_store_test:lookup(<<"a">>, Tab)),
              ?assertEqual(1, ets:info(Tab, size))
          end).

shrinking_overwrites_fit_over_the_limit(_Config) ->
    A = message(<<"a">>, binary:copy(<<"x">>, 100)),
    B = message(<<"b">>, binary:copy(<<"x">>, 100)),
    batch(infinity, size(A), immediate, [A, B],
          [message(<<"a">>, <<"new">>), message(<<"c">>, <<"third">>)],
          fun(Tab) ->
              confirmed(<<"a">>, ok),
              confirmed(<<"c">>, {error, quota_exceeded}),
              ?assertEqual(2, ets:info(Tab, size))
          end).

staged_overwrites_are_looked_up_once(_Config) ->
    Topics = [<<"t/", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 10)],
    Old = [message(T, binary:copy(<<"x">>, 100)) || T <- Topics],
    New = [message(T, binary:copy(<<"x">>, 101)) || T <- Topics],
    Limit = lists:sum([size(M) || M <- Old]) + length(Topics),
    batch(infinity, Limit, observed, Old, New,
          fun(Tab) ->
              [confirmed(T, ok) || T <- Topics],
              ?assertEqual(length(Topics), meck:num_calls(rabbit_mqtt_retained_msg_store_test, lookup, '_')),
              ?assertEqual(#{count => length(Topics), size_bytes => Limit},
                           rabbit_mqtt_retained_msg_store_test:info(Tab))
          end).

pending_writes_reserve_capacity(_Config) ->
    async(1, pending, fun(Pid, Tag) ->
        A = submitted(Pid, Tag, <<"a">>, <<"first">>),
        B = submit(Pid, <<"b">>, <<"second">>),
        confirmed(<<"b">>, {error, quota_exceeded}),
        complete(Pid, A, ok),
        confirmed(<<"a">>, ok),
        ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
        ?assertEqual(1, length(rabbit_mqtt_retainer:fetch(Pid, <<"#">>))),
        no_submission(Tag, B)
    end).

failed_writes_release_capacity(_Config) ->
    async(1, pending, fun(Pid, Tag) ->
        A = submitted(Pid, Tag, <<"a">>, <<"first">>),
        complete(Pid, A, {error, unavailable}),
        confirmed(<<"a">>, {error, unavailable}),
        B = submitted(Pid, Tag, <<"b">>, <<"second">>),
        complete(Pid, B, ok),
        confirmed(<<"b">>, ok),
        ?assertMatch([{<<"b">>, _}], rabbit_mqtt_retainer:fetch(Pid, <<"#">>))
    end).

uncertain_writes_keep_capacity(_Config) ->
    async(1, pending, fun(Pid, Tag) ->
        A = submitted(Pid, Tag, <<"a">>, <<"first">>),
        complete(Pid, A, {uncertain, timeout}),
        confirmed(<<"a">>, {error, timeout}),
        B = submit(Pid, <<"b">>, <<"second">>),
        confirmed(<<"b">>, {error, quota_exceeded}),
        no_submission(Tag, B),
        complete(Pid, A, {error, unavailable}),
        ?assertMatch(#{in_flight := 0}, rabbit_mqtt_retainer:info(Pid)),
        C = submitted(Pid, Tag, <<"c">>, <<"third">>),
        complete(Pid, C, ok),
        confirmed(<<"c">>, ok)
    end).

pending_deletes_do_not_release_capacity(_Config) ->
    async(1, pending, fun(Pid, Tag) ->
        A = submitted(Pid, Tag, <<"a">>, <<"first">>),
        complete(Pid, A, ok),
        confirmed(<<"a">>, ok),
        Delete = submit(Pid, <<"a">>, undefined),
        submitted(Tag, Delete),
        B = submit(Pid, <<"b">>, <<"second">>),
        confirmed(<<"b">>, {error, quota_exceeded}),
        no_submission(Tag, B),
        complete(Pid, Delete, {error, unavailable}),
        confirmed(<<"a">>, {error, unavailable}),
        ?assertMatch([{<<"a">>, _}], rabbit_mqtt_retainer:fetch(Pid, <<"#">>))
    end).

purge_resets_usage_read_in_the_same_batch(_Config) ->
    with_store(1, infinity, immediate, fun(_Tag) ->
        {ok, State0} = rabbit_mqtt_retainer:init(<<"quota-purge">>),
        Tab = rabbit_mqtt_util:vhost_name_to_table_name(<<"quota-purge">>),
        Old = message(<<"a">>, <<"old">>),
        rabbit_mqtt_retained_msg_store_test:insert(<<"a">>, Old, Tab),
        From = {self(), make_ref()},
        Ops = [store_op(message(<<"a">>, <<"new">>)),
               {call, From, {purge, make_ref()}},
               store_op(message(<<"b">>, <<"second">>))],
        {ok, [{reply, From, ok}], State} = rabbit_mqtt_retainer:handle_batch(Ops, State0),
        try
            confirmed(<<"a">>, ok),
            receive {'$gen_cast', flush} -> ok after 5000 -> ct:fail(no_flush) end,
            {ok, [], _} = rabbit_mqtt_retainer:handle_batch([{cast, flush}], State),
            confirmed(<<"b">>, ok),
            ?assertMatch([{<<"b">>, _}], ets:tab2list(Tab))
        after rabbit_mqtt_retainer:terminate(normal, State), ets:delete(Tab) end
    end).

rejected_write_applies_the_delete_it_replaced(_Config) ->
    Small = message(<<"a">>, <<"small">>),
    with_store(infinity, size(Small), immediate, fun(_Tag) ->
        {ok, State0} = rabbit_mqtt_retainer:init(<<"quota-delete">>),
        Tab = rabbit_mqtt_util:vhost_name_to_table_name(<<"quota-delete">>),
        Ops = [store_op(<<"a">>, Small, false),
               store_op(<<"a">>, undefined, false),
               store_op(<<"a">>, message(<<"a">>, binary:copy(<<"x">>, 100)), false)],
        {ok, [], State} = rabbit_mqtt_retainer:handle_batch(Ops, State0),
        try
            ?assertMatch([{<<"a">>, Small}], ets:tab2list(Tab)),
            receive {'$gen_cast', flush} -> ok after 5000 -> ct:fail(no_flush) end,
            {ok, [], _} = rabbit_mqtt_retainer:handle_batch([{cast, flush}], State),
            ?assertEqual([], ets:tab2list(Tab))
        after rabbit_mqtt_retainer:terminate(normal, State), ets:delete(Tab) end
    end).

store_op(Msg) -> store_op(Msg#mqtt_msg.topic, Msg, true).

store_op(Topic, Msg, Confirm) ->
    _ = rabbit_mqtt_retainer:store(self(), Topic, Msg, Confirm, Topic),
    receive {'$gen_cast', {store, W}} -> {cast, {store, W}} after 5000 -> ct:fail(no_request) end.

batch(MaxCount, MaxBytes, Mode, Initial, Messages, Check) ->
    with_store(MaxCount, MaxBytes, Mode, fun(_Tag) ->
        {ok, State0} = rabbit_mqtt_retainer:init(<<"quota-batch">>),
        Tab = rabbit_mqtt_util:vhost_name_to_table_name(<<"quota-batch">>),
        lists:foreach(fun(Msg) -> rabbit_mqtt_retained_msg_store_test:insert(Msg#mqtt_msg.topic, Msg, Tab) end, Initial),
        Ops = [store_op(Msg) || Msg <- Messages],
        {ok, [], State} = rabbit_mqtt_retainer:handle_batch(Ops, State0),
        try Check(Tab)
        after rabbit_mqtt_retainer:terminate(normal, State), ets:delete(Tab) end
    end).

async(MaxCount, Mode, Check) ->
    async_limits(MaxCount, infinity, Mode, Check).

async_limits(MaxCount, MaxBytes, Mode, Check) ->
    with_store(MaxCount, MaxBytes, Mode, fun(Tag) ->
        {ok, Pid} = rabbit_mqtt_retainer:start_link(<<"quota-async">>),
        try Check(Pid, Tag) after gen_batch_server:stop(Pid) end
    end).

with_store(MaxCount, MaxBytes, Mode, Fun) ->
    Keys = [retained_message_store_max_messages, retained_message_store_max_size_bytes,
            retained_message_store_max_in_flight, retained_message_store_max_in_flight_bytes, retained_store_test_control],
    Previous = [{K, application:get_env(rabbitmq_mqtt, K)} || K <- Keys],
    Tag = make_ref(),
    Control = #{writes => case Mode of preapplied -> pending; failing -> immediate; observed -> immediate; _ -> Mode end,
                observer => self(), tag => Tag},
    Values = [MaxCount, MaxBytes, 32, 1048576, Control],
    Mod = rabbit_mqtt_retained_msg_store_test,
    try
        lists:foreach(fun({K, V}) -> application:set_env(rabbitmq_mqtt, K, V) end, lists:zip(Keys, Values)),
        retained_store_api_SUITE:with_backend(Mod, fun() ->
            case Mode of
                preapplied ->
                    meck:new(Mod, [passthrough, no_link]),
                    meck:expect(Mod, store_batch, fun(Writes, State0) ->
                        {State, Results} = meck:passthrough([Writes, State0]),
                        lists:foreach(fun(W) -> apply_write(W, State) end, Writes),
                        {State, Results}
                    end);
                failing ->
                    meck:new(Mod, [passthrough, no_link]),
                    meck:expect(Mod, store_batch, fun(Writes, State) ->
                        {State, [{Ref, case Topic of <<"a">> -> {error, unavailable}; _ -> apply_write(W, State) end}
                                  || W = #{ref := Ref, topic := Topic} <- Writes]}
                    end);
                observed ->
                    meck:new(Mod, [passthrough, no_link]);
                _ -> ok
            end,
            try Fun(Tag)
            after case Mode of
                      preapplied -> meck:unload(Mod);
                      failing -> meck:unload(Mod);
                      observed -> meck:unload(Mod);
                      _ -> ok
                  end
            end
        end)
    after
        lists:foreach(fun({K, undefined}) -> application:unset_env(rabbitmq_mqtt, K);
                         ({K, {ok, Value}}) -> application:set_env(rabbitmq_mqtt, K, Value)
                      end, Previous)
    end.

apply_write(#{topic := Topic, message := undefined}, State) -> rabbit_mqtt_retained_msg_store_test:delete(Topic, State);
apply_write(#{topic := Topic, message := Msg}, State) -> rabbit_mqtt_retained_msg_store_test:insert(Topic, Msg, State).

message(Topic, Payload) -> #mqtt_msg{topic = Topic, payload = Payload, props = #{}}.
size(Msg) -> {Metadata, Payload} = mc_mqtt:size(Msg), Metadata + Payload.

submit(Pid, Topic, Payload) ->
    Msg = case Payload of undefined -> undefined; _ -> message(Topic, Payload) end,
    submit_message(Pid, Topic, Msg).

submit_message(Pid, Topic, Msg) ->
    {Ref, _} = rabbit_mqtt_retainer:store(Pid, Topic, Msg, true, Topic),
    Ref.

submitted(Pid, Tag, Topic, Payload) ->
    Ref = submit(Pid, Topic, Payload),
    submitted(Tag, Ref),
    Ref.

submitted(Tag, Ref) ->
    receive {Tag, {writes, _, Writes}} -> ?assert(lists:any(fun(W) -> maps:get(ref, W) =:= Ref end, Writes))
    after 5000 -> ct:fail(not_submitted) end.

no_submission(Tag, Ref) ->
    receive {Tag, {writes, _, Writes}} -> ?assertNot(lists:any(fun(W) -> maps:get(ref, W) =:= Ref end, Writes))
    after 0 -> ok end.

complete(Pid, Ref, Result) -> Pid ! {rabbit_mqtt_retained_msg_store_test, complete, [{Ref, Result}]}.

confirmed(Topic, Result) ->
    receive {'$gen_cast', {queue_event, retained, {Topic, Result}}} -> ok
    after 5000 -> ct:fail({missing_completion, Topic, Result}) end.
