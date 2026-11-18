%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(retained_store_api_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include("rabbit_mqtt_packet.hrl").

all() ->
    [missing_write_callback_is_reported_at_startup,
     wildcard_replay_follows_the_matching_callback,
     unavailable_usage_refuses_quota_writes,
     unavailable_usage_does_not_block_unlimited_writes,
     delete_vhost_calls_the_optional_callback,
     purge_local_stores,
     purge_errors_are_reported,
     recovered_expiry_is_owned_by_the_backend,
     status_reports_legacy_modules,
     status_delegates_to_the_configured_store,
     status_reports_an_unavailable_module,
     exact_lookup_without_matching,
     live_pages_observe_replacements_and_deletions,
     expired_pages_can_have_a_continuation,
     oversized_pages_are_rejected,
     quota_checks_account_for_overwrites,
     quota_checks_use_stored_sizes,
     dets_syncs_once_per_confirmed_batch].

wildcard_replay_follows_the_matching_callback(_Config) ->
    lists:foreach(fun(Mod) ->
        with_backend(Mod, fun() ->
            ?assertEqual(false, rabbit_mqtt_retained_msg_store:wildcard_replay())
        end)
    end, [rabbit_mqtt_retained_msg_store_dets, rabbit_mqtt_retained_msg_store_ets,
          rabbit_mqtt_retained_msg_store_noop, nonexistent_mqtt_retained_store]),
    with_mock_backend(fun(Mod) ->
        ok = meck:expect(Mod, match, 2, []),
        ?assertEqual(false, rabbit_mqtt_retained_msg_store:wildcard_replay()),
        ok = meck:expect(Mod, match, 4, {ok, [], done}),
        ?assertEqual(false, rabbit_mqtt_retained_msg_store:wildcard_replay()),
        ok = rabbit_mqtt_retained_msg_store:init_wildcard_replay_support(),
        ?assertEqual(true, rabbit_mqtt_retained_msg_store:wildcard_replay()),
        application:set_env(rabbitmq_mqtt, retained_message_store, rabbit_mqtt_retained_msg_store_noop),
        ?assertEqual(true, rabbit_mqtt_retained_msg_store:wildcard_replay()),
        ok = rabbit_mqtt_retained_msg_store:reset_wildcard_replay(),
        ?assertEqual(false, rabbit_mqtt_retained_msg_store:wildcard_replay())
    end).

delete_vhost_calls_the_optional_callback(_Config) ->
    with_mock_backend(fun(Mod) ->
        ?assertEqual(ok, rabbit_mqtt_retained_msg_store:delete_vhost(<<"/">>)),
        ok = meck:expect(Mod, delete_vhost, fun(<<"/">>) -> {error, unavailable} end),
        ?assertEqual({error, unavailable}, rabbit_mqtt_retained_msg_store:delete_vhost(<<"/">>))
    end).

purge_local_stores(Config) ->
    Dir = proplists:get_value(priv_dir, Config),
    lists:foreach(fun(Mod) ->
        State = Mod:new(Dir, <<"purge">>),
        Other = Mod:new(Dir, <<"purge-other">>),
        Topics = [<<"a">>, <<"a/b">>, <<"$SYS/a">>, <<"/">>],
        try
            lists:foreach(fun(T) -> ok = write(Mod, T, message(T, T), State) end, Topics),
            ok = write(Mod, <<"a">>, message(<<"a">>, <<"other">>), Other),
            ok = Mod:purge(State),
            ?assertMatch(#{count := 0}, Mod:info(State)),
            lists:foreach(fun(T) -> ?assertEqual(undefined, Mod:lookup(T, State)) end, Topics),
            ?assertMatch(#mqtt_msg{payload = <<"other">>}, Mod:lookup(<<"a">>, Other)),
            ok = Mod:purge(State),
            ok = Mod:terminate(State),
            {ok, Recovered, #{}} = Mod:recover(Dir, <<"purge">>),
            try
                ?assertMatch(#{count := 0}, Mod:info(Recovered)),
                ok = write(Mod, <<"a">>, message(<<"a">>, <<"new">>), Recovered),
                ?assertMatch(#mqtt_msg{payload = <<"new">>}, Mod:lookup(<<"a">>, Recovered))
            after Mod:terminate(Recovered) end
        after Mod:terminate(Other) end
    end, [rabbit_mqtt_retained_msg_store_ets, rabbit_mqtt_retained_msg_store_dets]),
    ?assertEqual(ok, rabbit_mqtt_retained_msg_store_noop:purge(ok)).

write(Mod, Topic, Msg, State) ->
    Ref = make_ref(),
    {State, [{Ref, ok}]} = Mod:store_batch([#{ref => Ref, topic => Topic, message => Msg, confirm => true}], State),
    ok.

mock_writes(Mod) ->
    meck:expect(Mod, store_batch, fun(Writes, State) ->
        {State, [{Ref, ok} || #{ref := Ref} <- Writes]}
    end).

missing_write_callback_is_reported_at_startup(_Config) ->
    with_mock_backend(fun(Mod) ->
        meck:delete(Mod, store_batch, 2),
        ?assertError({missing_callback, {Mod, store_batch, 2}}, rabbit_mqtt_retained_msg_store:start(<<"/">>)),
        ?assertNot(meck:called(Mod, recover, '_'))
    end).

purge_errors_are_reported(_Config) ->
    with_mock_backend(fun(Mod) ->
        {State, _} = rabbit_mqtt_retained_msg_store:start(<<"/">>),
        ok = meck:expect(Mod, purge, 1, {error, unavailable}),
        ?assertEqual({error, unavailable}, rabbit_mqtt_retained_msg_store:purge(State)),
        ok = meck:expect(Mod, purge, fun(_) -> error(unavailable) end),
        ?assertEqual({error, {error, unavailable}}, rabbit_mqtt_retained_msg_store:purge(State))
    end).

status_reports_legacy_modules(_Config) ->
    lists:foreach(fun(Mod) ->
        with_backend(Mod, fun() ->
            ?assertEqual([[{<<"Store Module">>, Mod}]], rabbit_mqtt_retained_msg_store:status())
        end)
    end, [rabbit_mqtt_retained_msg_store_ets, rabbit_mqtt_retained_msg_store_dets,
          rabbit_mqtt_retained_msg_store_noop]).

status_delegates_to_the_configured_store(_Config) ->
    with_mock_backend(fun(Mod) ->
        Rows = [[{<<"Node Name">>, first}, {<<"Raft State">>, leader}],
                [{<<"Node Name">>, second}, {<<"Raft State">>, follower}]],
        ok = meck:expect(Mod, status, 0, Rows),
        ?assertEqual([[{<<"Store Module">>, Mod} | Row] || Row <- Rows],
                     rabbit_mqtt_retained_msg_store:status()),
        ok = meck:expect(Mod, status, 0, []),
        ?assertEqual([[{<<"Store Module">>, Mod}]], rabbit_mqtt_retained_msg_store:status()),
        ok = meck:expect(Mod, status, 0, {error, not_running}),
        ?assertEqual({error, not_running}, rabbit_mqtt_retained_msg_store:status())
    end).

status_reports_an_unavailable_module(_Config) ->
    with_backend(nonexistent_mqtt_retained_store, fun() ->
        ?assertEqual({error, {cannot_load_retained_message_store, nonexistent_mqtt_retained_store, nofile}},
                     rabbit_mqtt_retained_msg_store:status())
    end).

dets_syncs_once_per_confirmed_batch(_Config) ->
    Mod = rabbit_mqtt_retained_msg_store_dets,
    State = {store_state, unused},
    RefA = make_ref(),
    RefB = make_ref(),
    A = #{ref => RefA, topic => <<"a">>, message => message(<<"a">>, <<"first">>), confirm => true},
    B = #{ref => RefB, topic => <<"b">>, message => message(<<"b">>, <<"second">>), confirm => true},
    ok = meck:new(dets, [passthrough, no_link, unstick]),
    try
        ok = meck:expect(dets, insert, 2, ok),
        ok = meck:expect(dets, delete, 2, ok),
        ok = meck:expect(dets, sync, 1, ok),
        {State, [{RefA, ok}, {RefB, ok}]} = Mod:store_batch([A, B], State),
        ?assertEqual(1, meck:num_calls(dets, sync, '_')),
        ok = meck:expect(dets, sync, 1, {error, disk_full}),
        {State, [{RefA, {error, disk_full}}, {RefB, {error, disk_full}}]} = Mod:store_batch([A, B], State),
        {State, [{RefA, {error, disk_full}}, {RefB, ok}]} = Mod:store_batch([A, B#{confirm => false}], State),
        {State, [{RefA, ok}]} = Mod:store_batch([A#{confirm => false}], State),
        ?assertEqual(3, meck:num_calls(dets, sync, '_')),
        {State, [{RefA, {error, disk_full}}]} = Mod:store_batch([A#{message => undefined}], State),
        ?assertEqual(1, meck:num_calls(dets, delete, [unused, <<"a">>]))
    after
        meck:unload(dets)
    end.

recovered_expiry_is_owned_by_the_backend(_Config) ->
    Mod = rabbit_mqtt_retained_msg_store_mock,
    Previous = application:get_env(rabbitmq_mqtt, retained_message_store),
    ok = application:set_env(rabbitmq_mqtt, retained_message_store, Mod),
    ok = meck:new(rabbit, [passthrough, no_link]),
    ok = meck:new(Mod, [non_strict, no_link]),
    Expire = #{<<"topic">> => {os:system_time(second), 60}},
    try
        ok = meck:expect(rabbit, data_dir, 0, <<"unused">>),
        ok = mock_writes(Mod),
        ok = meck:expect(Mod, recover, 2, {ok, store_state, Expire}),
        ok = meck:expect(Mod, expires_internally, 0, true),
        {State, Timers} = rabbit_mqtt_retained_msg_store:start(<<"/">>),
        ?assert(rabbit_mqtt_retained_msg_store:expires_internally(State)),
        ?assertEqual(#{}, Timers),
        ok = meck:expect(Mod, expires_internally, 0, false),
        {_, Expire} = rabbit_mqtt_retained_msg_store:start(<<"/">>)
    after
        meck:unload(Mod),
        meck:unload(rabbit),
        case Previous of
            undefined -> application:unset_env(rabbitmq_mqtt, retained_message_store);
            {ok, Value} -> application:set_env(rabbitmq_mqtt, retained_message_store, Value)
        end
    end.

exact_lookup_without_matching(_Config) ->
    with_mock_backend(fun(Mod) ->
        ok = meck:expect(Mod, lookup, fun(<<"a">>, _) -> message(<<"a">>, <<"a">>);
                                       (_, _) -> undefined end),
        {State, _} = rabbit_mqtt_retained_msg_store:start(<<"/">>),
        ?assertEqual({ok, [{<<"a">>, message(<<"a">>, <<"a">>)}], done},
                     rabbit_mqtt_retained_msg_store:match(<<"a">>, #{limit => 1}, start, State)),
        ?assertEqual({ok, [], done},
                     rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 1}, start, State))
    end).

live_pages_observe_replacements_and_deletions(_Config) ->
    with_live_backend(fun(State, Tab) ->
        Mod = rabbit_mqtt_retained_msg_store_test,
        lists:foreach(fun(T) -> Mod:insert(T, message(T, T), Tab) end,
                      [<<"a">>, <<"b">>, <<"c">>, <<"d">>]),
        {ok, [_, _], Next} = rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 2}, start, State),
        ok = Mod:delete(<<"b">>, Tab),
        ok = Mod:delete(<<"d">>, Tab),
        ok = Mod:insert(<<"c">>, message(<<"c">>, <<"replacement">>), Tab),
        ok = Mod:insert(<<"aa">>, message(<<"aa">>, <<"before cursor">>), Tab),
        ok = Mod:insert(<<"e">>, message(<<"e">>, <<"added">>), Tab),
        {ok, Msgs, done} = rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 2}, Next, State),
        ?assertMatch([{<<"c">>, #mqtt_msg{payload = <<"replacement">>}},
                      {<<"e">>, #mqtt_msg{payload = <<"added">>}}], Msgs)
    end).

expired_pages_can_have_a_continuation(_Config) ->
    with_live_backend(fun(State, Tab) ->
        Mod = rabbit_mqtt_retained_msg_store_test,
        Expired = (message(<<"a">>, <<"expired">>))#mqtt_msg{
                      props = #{'Message-Expiry-Interval' => 1}, timestamp = os:system_time(second) - 2},
        ok = Mod:insert(<<"a">>, Expired, Tab),
        ok = Mod:insert(<<"b">>, message(<<"b">>, <<"live">>), Tab),
        {ok, [], Next} = rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 1}, start, State),
        {ok, [{<<"b">>, _}], done} = rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 1}, Next, State)
    end).

oversized_pages_are_rejected(_Config) ->
    with_mock_backend(fun(Mod) ->
        Msgs = [{T, message(T, T)} || T <- [<<"a">>, <<"b">>]],
        ok = meck:expect(Mod, match, 4, {ok, Msgs, done}),
        {State, _} = rabbit_mqtt_retained_msg_store:start(<<"/">>),
        ?assertEqual({error, invalid_match_page},
                     rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 1}, start, State)),
        ok = meck:expect(Mod, match, 4, {ok, Msgs, {continue, resource}}),
        ?assertEqual({error, invalid_match_page},
                     rabbit_mqtt_retained_msg_store:match(<<"#">>, #{limit => 1}, start, State))
    end).

message(Topic, Payload) ->
    #mqtt_msg{retain = true, qos = 1, topic = Topic, payload = Payload, props = #{}}.

with_mock_backend(Fun) ->
    Mod = rabbit_mqtt_retained_msg_store_mock,
    ok = meck:new(Mod, [non_strict, no_link]),
    try
        ok = mock_writes(Mod),
        ok = meck:expect(Mod, recover, 2, {ok, store_state, #{}}),
        ok = meck:expect(Mod, metrics_reader, 1, {Mod, info, [store_state]}),
        with_backend(Mod, fun() -> Fun(Mod) end)
    after
        meck:unload(Mod)
    end.

with_live_backend(Fun) ->
    with_backend(rabbit_mqtt_retained_msg_store_test, fun() ->
        {State, _} = rabbit_mqtt_retained_msg_store:start(<<"api-live">>),
        Tab = rabbit_mqtt_util:vhost_name_to_table_name(<<"api-live">>),
        try Fun(State, Tab) after ets:delete(Tab) end
    end).

with_backend(Mod, Fun) ->
    Previous = application:get_env(rabbitmq_mqtt, retained_message_store),
    ok = application:set_env(rabbitmq_mqtt, retained_message_store, Mod),
    ok = rabbit_mqtt_retained_msg_store:reset_wildcard_replay(),
    ok = meck:new(rabbit, [passthrough, no_link]),
    try
        ok = meck:expect(rabbit, data_dir, 0, <<"unused">>),
        Fun()
    after
        rabbit_mqtt_retained_msg_store:reset_wildcard_replay(),
        meck:unload(rabbit),
        case Previous of
            undefined -> application:unset_env(rabbitmq_mqtt, retained_message_store);
            {ok, Value} -> application:set_env(rabbitmq_mqtt, retained_message_store, Value)
        end
    end.

quota_checks_account_for_overwrites(_Config) ->
    Existing = message(<<"existing">>, <<"old">>),
    {Metadata, Payload} = mc_mqtt:size(Existing),
    Size = Metadata + Payload,
    with_limited_retainer(1, Size, fun(Mod, Pid) ->
        ok = meck:expect(Mod, info, 1, #{count => 1, size_bytes => Size}),
        ok = meck:expect(Mod, lookup, fun(<<"existing">>, _) -> Existing;
                                       (_, _) -> undefined end),
        ?assertEqual(ok, confirmed_write(Pid, message(<<"existing">>, <<"new">>))),
        ?assertEqual({error, quota_exceeded},
                     confirmed_write(Pid, message(<<"existing">>, <<"larger">>))),
        ?assertEqual({error, quota_exceeded},
                     confirmed_write(Pid, message(<<"another">>, <<"new">>))),
        ?assertEqual(1, meck:num_calls(Mod, store_batch, '_'))
    end).

quota_checks_use_stored_sizes(_Config) ->
    {Metadata, Payload} = mc_mqtt:size(message(<<"existing">>, <<"old">>)),
    Size = Metadata + Payload,
    with_limited_retainer(1, Size, fun(Mod, Pid) ->
        ok = meck:expect(Mod, info, 1, #{count => 1, size_bytes => Size}),
        ok = meck:expect(Mod, lookup, 2, {error, unexpected_lookup}),
        ok = meck:expect(Mod, stored_size, fun(<<"existing">>, _) -> Size;
                                            (_, _) -> undefined end),
        ?assertEqual(ok, confirmed_write(Pid, message(<<"existing">>, <<"new">>))),
        ?assertEqual({error, quota_exceeded},
                     confirmed_write(Pid, message(<<"existing">>, <<"larger">>))),
        ?assertEqual({error, quota_exceeded},
                     confirmed_write(Pid, message(<<"another">>, <<"new">>))),
        ?assertNot(meck:called(Mod, lookup, '_')),
        ok = meck:expect(Mod, stored_size, 2, -1),
        ?assertEqual({error, {invalid_stored_size, -1}},
                     confirmed_write(Pid, message(<<"existing">>, <<"new">>))),
        ?assertEqual(1, meck:num_calls(Mod, store_batch, '_'))
    end).

with_limited_retainer(MaxMessages, MaxBytes, Fun) ->
    Keys = [retained_message_store_max_messages, retained_message_store_max_size_bytes],
    Previous = [{K, application:get_env(rabbitmq_mqtt, K)} || K <- Keys],
    try
        lists:foreach(fun({K, V}) -> application:set_env(rabbitmq_mqtt, K, V) end,
                      lists:zip(Keys, [MaxMessages, MaxBytes])),
        with_mock_backend(fun(Mod) ->
            ok = meck:expect(Mod, expires_internally, 0, true),
            ok = meck:expect(Mod, lookup, 2, undefined),
            ok = meck:expect(Mod, terminate, 1, ok),
            {ok, Pid} = rabbit_mqtt_retainer:start_link(<<"quota">>),
            try Fun(Mod, Pid) after gen_server:stop(Pid) end
        end)
    after
        lists:foreach(fun({K, undefined}) -> application:unset_env(rabbitmq_mqtt, K);
                         ({K, {ok, V}}) -> application:set_env(rabbitmq_mqtt, K, V)
                      end, Previous)
    end.

confirmed_write(Pid, Msg = #mqtt_msg{topic = Topic}) ->
    Ref = make_ref(),
    ok = rabbit_mqtt_retainer:store_confirmed(Pid, Topic, Msg, self(), Ref),
    receive
        {'$gen_cast', {queue_event, retained, {Ref, Result}}} -> Result
    after 5000 -> ct:fail(retained_write_not_confirmed)
    end.

unavailable_usage_refuses_quota_writes(_Config) ->
    with_limited_retainer(10, 1000, fun(Mod, Pid) ->
        ok = meck:expect(Mod, info, 1, {error, usage_unavailable}),
        ?assertEqual({error, usage_unavailable},
                     confirmed_write(Pid, message(<<"a">>, <<"value">>))),
        ?assertEqual(0, meck:num_calls(Mod, store_batch, '_')),
        Ref = make_ref(),
        ok = rabbit_mqtt_retainer:store_confirmed(Pid, <<"a">>, undefined, self(), Ref),
        receive {'$gen_cast', {queue_event, retained, {Ref, Result}}} -> ?assertEqual(ok, Result)
        after 5000 -> ct:fail(delete_not_confirmed) end,
        ?assertEqual(1, meck:num_calls(Mod, info, '_')),
        ok = meck:expect(Mod, info, 1, #{count => 0, size_bytes => 0}),
        ?assertEqual(ok, confirmed_write(Pid, message(<<"a">>, <<"value">>)))
    end).

unavailable_usage_does_not_block_unlimited_writes(_Config) ->
    with_limited_retainer(infinity, infinity, fun(Mod, Pid) ->
        ok = meck:expect(Mod, info, 1, {error, usage_unavailable}),
        ?assertEqual(ok, confirmed_write(Pid, message(<<"a">>, <<"value">>))),
        ?assertEqual(0, meck:num_calls(Mod, info, '_'))
    end).
