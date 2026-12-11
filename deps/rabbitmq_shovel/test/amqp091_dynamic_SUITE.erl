%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(amqp091_dynamic_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").

-import(rabbit_ct_helpers, [eventually/1]).
-import(shovel_test_utils, [await_autodelete/2,
                            with_duration_floor/3,
                            invalid_param/2, invalid_param/3,
                            valid_param/2, valid_param/3,
                            with_amqp091_ch/2, amqp091_publish_expect/5,
                            amqp091_publish/4, amqp091_expect_empty/2,
                            amqp091_expect/3]).

-compile(export_all).

-export([spawn_suspender_proc/1]).

all() ->
    [
      {group, core_tests},
      {group, quorum_queue_tests},
      {group, stream_queue_tests}
    ].

groups() ->
    [
      {core_tests, [], [
          set_properties_using_proplist,
          set_properties_using_map,
          set_empty_properties_using_proplist,
          set_empty_properties_using_map,
          headers,
          forward_headers_history_is_capped,
          restart,
          validation,
          runtime_parse_failure,
          connect_with_empty_cacertfile,
          connect_with_unparsable_uri,
          security_validation,
          get_connection_name,
          credit_flow,
          delete_after_duration_autodeletes,
          delete_after_duration_runs,
          delete_after_duration_runs_long,
          delete_after_duration_expired_handled
        ]},
    {quorum_queue_tests, [], [
          quorum_queues
    ]},

    {stream_queue_tests, [], [
          stream_queues,
          stream_queues_with_dest_args
    ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, ?MODULE},
        {ignored_crashes, [
            "server_initiated_close,404",
            "writer,send_failed,closed"
        ]}
      ]),
    rabbit_ct_helpers:run_setup_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(quorum_queue_tests, Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        false -> Config;
        _     -> {skip, "quorum queue tests are skipped in mixed mode"}
    end;
init_per_group(stream_queue_tests, Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        false -> Config;
        _     -> {skip, "stream queue tests are skipped in mixed mode"}
    end;
init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, cleanup1, [Config]),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------
quorum_queues(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              shovel_test_utils:set_param(
                Config,
                <<"test">>, [
                             {<<"src-queue">>,       <<"src">>},
                             {<<"dest-queue">>,      <<"dest">>},
                             {<<"src-queue-args">>,  #{<<"x-queue-type">> => <<"quorum">>}},
                             {<<"dest-queue-args">>, #{<<"x-queue-type">> => <<"quorum">>,
                                                       <<"x-dead-letter-exchange">> => <<"dlx1">>,
                                                       <<"x-dead-letter-routing-key">> => <<"rk1">>}}
                            ]),
              amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hello">>)
      end).

stream_queues(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              shovel_test_utils:set_param(
                Config,
                <<"test">>, [
                             {<<"src-queue">>,       <<"src">>},
                             {<<"dest-queue">>,      <<"dest">>},
                             {<<"src-queue-args">>,  #{<<"x-queue-type">> => <<"stream">>}},
                             {<<"src-consumer-args">>,  #{<<"x-stream-offset">> => <<"first">>}}
                            ]),
              amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hello">>)
      end).

stream_queues_with_dest_args(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              shovel_test_utils:set_param(
                Config,
                <<"test">>, [
                             {<<"src-queue">>,       <<"src">>},
                             {<<"dest-queue">>,      <<"dest">>},
                             {<<"dest-queue-args">>, #{<<"x-queue-type">> => <<"stream">>,
                                                       <<"x-max-age">>    => <<"12h">>}}
                            ]),
              amqp091_publish(Ch, <<>>, <<"src">>, <<"hello">>),
              shovel_test_utils:amqp091_await_empty(Ch, <<"src">>)
      end).

set_properties_using_map(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              Ps = [{<<"src-queue">>,      <<"src">>},
                    {<<"dest-queue">>,     <<"dest">>},
                    {<<"publish-properties">>, #{<<"cluster_id">> => <<"x">>}}],
              shovel_test_utils:set_param(Config, <<"test">>, Ps),
              #amqp_msg{props = #'P_basic'{cluster_id = Cluster}} =
                  amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi">>),
              <<"x">> = Cluster
      end).

set_properties_using_proplist(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              Ps = [{<<"src-queue">>,      <<"src">>},
                    {<<"dest-queue">>,     <<"dest">>},
                    {<<"publish-properties">>, [{<<"cluster_id">>, <<"x">>}]}],
              shovel_test_utils:set_param(Config, <<"test">>, Ps),
              #amqp_msg{props = #'P_basic'{cluster_id = Cluster}} =
                  amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi">>),
              <<"x">> = Cluster
      end).

set_empty_properties_using_map(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              Ps = [{<<"src-queue">>,      <<"src">>},
                    {<<"dest-queue">>,     <<"dest">>},
                    {<<"publish-properties">>, #{}}],
              shovel_test_utils:set_param(Config, <<"test">>, Ps),
              #amqp_msg{props = #'P_basic'{}} =
                  amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi">>)
      end).

set_empty_properties_using_proplist(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              Ps = [{<<"src-queue">>,      <<"src">>},
                    {<<"dest-queue">>,     <<"dest">>},
                    {<<"publish-properties">>, []}],
              shovel_test_utils:set_param(Config, <<"test">>, Ps),
              #amqp_msg{props = #'P_basic'{}} =
                  amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi">>)
      end).

headers(Config) ->
    with_amqp091_ch(Config,
        fun(Ch) ->
            shovel_test_utils:set_param(Config,
                <<"test">>,
                [{<<"src-queue">>,            <<"src">>},
                 {<<"dest-queue">>,           <<"dest">>}]),
            ?assertMatch(#amqp_msg{props = #'P_basic'{headers = [{<<"x-opt-shovel-hops">>, long, 1}]}},
                         amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi1">>)),

            shovel_test_utils:set_param(Config,
                <<"test">>,
                [{<<"src-queue">>,            <<"src">>},
                 {<<"dest-queue">>,           <<"dest">>},
                 {<<"add-forward-headers">>,  true},
                 {<<"add-timestamp-header">>, true}]),
            Timestmp = os:system_time(seconds),
            #amqp_msg{props = #'P_basic'{headers = Headers}} =
                    amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi2">>),
            [{<<"x-opt-shovel-hops">>, long, 1},
             {<<"x-shovelled">>, _, [{table, ShovelledHeader}]},
             {<<"x-shovelled-timestamp">>, long, TS}] = Headers,
            %% We assume that the message was shovelled within a 2 second
            %% window.
            true = TS >= Timestmp andalso TS =< Timestmp + 2,
            {<<"shovel-type">>, _, <<"dynamic">>} =
                lists:keyfind(<<"shovel-type">>, 1, ShovelledHeader),
            {<<"shovel-vhost">>, _, <<"/">>} =
                lists:keyfind(<<"shovel-vhost">>, 1, ShovelledHeader),
            {<<"shovel-name">>, _, <<"test">>} =
                lists:keyfind(<<"shovel-name">>, 1, ShovelledHeader),

            shovel_test_utils:set_param(Config,
                <<"test">>,
                [{<<"src-queue">>,            <<"src">>},
                 {<<"dest-queue">>,           <<"dest">>},
                 {<<"add-timestamp-header">>, true}]),
            #amqp_msg{props = #'P_basic'{headers = [{<<"x-opt-shovel-hops">>, long, 1},
                                                    {<<"x-shovelled-timestamp">>,
                                                     long, _}]}} =
                    amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi3">>),

            shovel_test_utils:set_param(Config,
                <<"test">>,
                [{<<"src-queue">>,            <<"src">>},
                 {<<"dest-queue">>,           <<"dest">>},
                 {<<"add-forward-headers">>,  true}]),
            #amqp_msg{props = #'P_basic'{headers = [{<<"x-opt-shovel-hops">>, long, 1},
                                                    {<<"x-shovelled">>, _, _}]}} =
                    amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hi4">>)

        end).

forward_headers_history_is_capped(Config) ->
    with_amqp091_ch(Config,
        fun(Ch) ->
            shovel_test_utils:set_param(Config,
                <<"test">>,
                [{<<"src-queue">>,           <<"src">>},
                 {<<"dest-queue">>,          <<"dest">>},
                 {<<"add-forward-headers">>, true}]),
            Prior = [{table, [{<<"shovel-name">>, longstr, integer_to_binary(N)}]}
                     || N <- lists:seq(1, 12)],
            shovel_test_utils:amqp091_publish(
              Ch, <<>>, <<"src">>,
              #amqp_msg{props = #'P_basic'{headers = [{<<"x-shovelled">>, array, Prior}]},
                        payload = <<"hi">>}),
            #amqp_msg{props = #'P_basic'{headers = Headers}} =
                shovel_test_utils:amqp091_expect(Ch, <<"dest">>, <<"hi">>),
            {array, [{table, Newest} | Rest]} =
                rabbit_misc:table_lookup(Headers, <<"x-shovelled">>),
            ?assertEqual({longstr, <<"test">>},
                         rabbit_misc:table_lookup(Newest, <<"shovel-name">>)),
            ?assertEqual(lists:sublist(Prior, 9), Rest)
        end).

restart(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              shovel_test_utils:set_param(Config,
                        <<"test">>, [{<<"src-queue">>,  <<"src">>},
                                     {<<"dest-queue">>, <<"dest">>}]),
              %% The catch is because connections link to the shovel,
              %% so one connection will die, kill the shovel, kill
              %% the other connection, then we can't close it
              Conns = rabbit_ct_broker_helpers:rpc(Config, 0,
                rabbit_direct, list, []),
              [catch amqp_connection:close(C) || C <- Conns],
              amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hello">>)
      end).

validation(Config) ->
    URIs = [{<<"src-uri">>,  <<"amqp://">>},
            {<<"dest-uri">>, <<"amqp://">>}],

    %% Need valid src and dest URIs
    invalid_param(Config, []),
    invalid_param(Config,
                  [{<<"src-queue">>, <<"test">>},
                   {<<"src-uri">>,   <<"derp">>},
                   {<<"dest-uri">>,  <<"amqp://">>}]),
    invalid_param(Config,
                  [{<<"src-queue">>, <<"test">>},
                   {<<"src-uri">>,   [<<"derp">>]},
                   {<<"dest-uri">>,  <<"amqp://">>}]),
    [begin
         invalid_param(Config,
                       [{<<"src-queue">>, <<"test">>},
                        {<<"src-uri">>,   BadURIs},
                        {<<"dest-uri">>,  <<"amqp://">>}]),
         invalid_param(Config,
                       [{<<"src-queue">>, <<"test">>},
                        {<<"src-uri">>,   <<"amqp://">>},
                        {<<"dest-uri">>,  BadURIs}])
     end || BadURIs <- [[], [[]], [[<<"amqp://">>]], [<<"amqp://">>, []]]],
    invalid_param(Config,
                  [{<<"src-queue">>, <<"test">>},
                   {<<"dest-uri">>,  <<"amqp://">>}]),

    %% Also need src exchange or queue
    invalid_param(Config,
                  URIs),
    valid_param(Config,
                [{<<"src-exchange">>, <<"test">>} | URIs]),
    QURIs =     [{<<"src-queue">>,    <<"test">>} | URIs],
    valid_param(Config, QURIs),

    %% But not both
    invalid_param(Config,
                  [{<<"src-exchange">>, <<"test">>} | QURIs]),

    %% Check these are of right type
    invalid_param(Config,
                  [{<<"prefetch-count">>,  <<"three">>} | QURIs]),
    invalid_param(Config,
                  [{<<"reconnect-delay">>, <<"three">>} | QURIs]),
    invalid_param(Config,
                  [{<<"ack-mode">>,        <<"whenever">>} | QURIs]),
    invalid_param(Config,
                  [{<<"src-delete-after">>,    <<"whenever">>} | QURIs]),

    valid_param(Config,
                [{<<"src-delete-after-duration">>, 60} | QURIs]),
    invalid_param(Config,
                  [{<<"src-delete-after-duration">>, 0} | QURIs]),
    invalid_param(Config,
                  [{<<"src-delete-after-duration">>, <<"whenever">>} | QURIs]),
    invalid_param(Config,
                  [{<<"src-delete-after-duration">>, 100 * 365 * 24 * 60 * 60} | QURIs]),
    valid_param(Config,
                [{<<"src-delete-after-duration">>, 1} | QURIs]),

    %% Check properties have to look property-ish
    valid_param(Config,
                [{<<"src-exchange">>, <<"test">>},
                 {<<"publish-properties">>, [{<<"cluster_id">>, <<"rabbit@localhost">>},
                                             {<<"delivery_mode">>, 2}]}
                 | URIs]),
    valid_param(Config,
                #{<<"publish-properties">> => #{<<"cluster_id">>    => <<"rabbit@localhost">>,
                                                <<"delivery_mode">> => 2},
                  <<"src-exchange">> => <<"test">>,
                  <<"src-uri">>      => <<"amqp://">>,
                  <<"dest-uri">>     => <<"amqp://">>}),
    invalid_param(Config,
                  [{<<"publish-properties">>, [{<<"nonexistent">>, <<>>}]}]),
    invalid_param(Config,
                  #{<<"publish-properties">> => #{<<"nonexistent">> => <<>>}}),
    invalid_param(Config,
                  [{<<"publish-properties">>, [{<<"cluster_id">>, 2}]}]),
    invalid_param(Config,
                  [{<<"publish-properties">>, <<"something">>}]),

    %% Can't use explicit message count and no-ack together
    invalid_param(Config,
                  [{<<"src-delete-after">>,    1},
                   {<<"ack-mode">>,        <<"no-ack">>} | QURIs]),
    %% superseded by src-delete-after
    invalid_param(Config,
                  [{<<"delete-after">>,    1},
                   {<<"ack-mode">>,        <<"no-ack">>} | QURIs]),
    ok.

%% A definition that fails to parse at worker startup, e.g. one that
%% declaration-time validation could not reject, must stop the worker
%% with the quiet `{shutdown, restart}` reason and leave an inspectable
%% status entry rather than crash with a stack trace.
runtime_parse_failure(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, ?MODULE, runtime_parse_failure1, []).

runtime_parse_failure1() ->
    Name = {<<"/">>, <<"runtime-parse-failure">>},
    %% An unknown publish property fails in rabbit_shovel_parameters:parse/3,
    %% past the declaration-time validation this definition never went through.
    Def = #{<<"src-uri">>            => <<"amqp://">>,
            <<"dest-uri">>           => <<"amqp://">>,
            <<"src-queue">>          => <<"src">>,
            <<"dest-queue">>         => <<"dest">>,
            <<"publish-properties">> => #{<<"nonexistent">> => <<>>}},
    {ok, Pid} = gen_server2:start(rabbit_shovel_worker, [dynamic, Name, Def], []),
    MRef = erlang:monitor(process, Pid),
    receive
        {'DOWN', MRef, process, Pid, Reason} ->
            {shutdown, restart} = Reason
    after 30_000 ->
            exit(shovel_worker_did_not_stop)
    end,
    %% rabbit_shovel_status:report/3 is asynchronous, so the worker's exit
    %% can be observed before the status entry lands.
    Expected = {terminated, "failed to parse configuration"},
    ok = await_status(Name, Expected, 50),
    ok = rabbit_shovel_status:remove(Name).

connect_with_empty_cacertfile(Config) ->
    CACertFile = filename:join(rabbit_ct_helpers:get_config(Config, priv_dir),
                               "empty.pem"),
    ok = file:write_file(CACertFile, <<>>),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, ?MODULE, connect_with_empty_cacertfile1, [CACertFile]).

connect_with_empty_cacertfile1(CACertFile) ->
    Uri = "amqps://user:user-pass@localhost?password=key-pass&cacertfile=" ++ CACertFile,
    Conf = #{name   => {<<"/">>, <<"empty-cacertfile">>},
             source => #{uris => rabbit_shovel_util:obfuscate_uris([Uri])}},
    ok = logger:add_handler(?MODULE, ?MODULE, #{config => #{pid => self()}}),
    try
        ?assertError(failed_to_connect_using_provided_uris,
                     rabbit_amqp091_shovel:connect_source(Conf))
    after
        logger:remove_handler(?MODULE)
    end,
    receive
        {connection_failure_warning, Msg} ->
            ?assertNotEqual(nomatch, string:find(Msg, "cacertfile")),
            ?assertEqual(nomatch, string:find(Msg, "user-pass")),
            ?assertEqual(nomatch, string:find(Msg, "key-pass")),
            ok
    after 5000 ->
            exit(no_connection_failure_warning)
    end.

log(#{level := warning, msg := {Format, Args}}, #{config := #{pid := Pid}}) ->
    Msg = lists:flatten(io_lib:format(Format, Args)),
    case lists:prefix("Shovel 'empty-cacertfile' in vhost '/' failed to connect", Msg) of
        true  -> Pid ! {connection_failure_warning, Msg};
        false -> ok
    end;
log(_, _) ->
    ok.

connect_with_unparsable_uri(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, ?MODULE, connect_with_unparsable_uri1, []).

connect_with_unparsable_uri1() ->
    Uri = "http://localhost",
    ?assertMatch({error, {unexpected_uri_scheme, _}}, amqp_uri:parse(Uri)),
    Uris = rabbit_shovel_util:obfuscate_uris([Uri]),
    Name = {<<"/">>, <<"unparsable-uri">>},
    AMQP091Conf = #{name => Name, source => #{uris => Uris}},
    ?assertError(failed_to_connect_using_provided_uris,
                 rabbit_amqp091_shovel:connect_source(AMQP091Conf)),
    LocalConf = #{name => Name,
                  source => #{uris => Uris,
                              queue => <<"q">>,
                              resource_decl => {erlang, is_list, []}}},
    ?assertExit({shutdown, {invalid_uri, unexpected_uri_scheme}},
                rabbit_local_shovel:connect_source(LocalConf)).

await_status(Name, _Expected, 0) ->
    exit({shovel_status_not_reported, Name, rabbit_shovel_status:status()});
await_status(Name, Expected, Retries) ->
    case lists:any(fun(Status) ->
                           element(1, Status) =:= Name andalso
                               element(3, Status) =:= Expected
                   end, rabbit_shovel_status:status()) of
        true  -> ok;
        false -> timer:sleep(100),
                 await_status(Name, Expected, Retries - 1)
    end.

security_validation(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, security_validation_add_user, []),

    Qs = [{<<"src-queue">>, <<"test">>},
          {<<"dest-queue">>, <<"test2">>}],

    A = lookup_user(Config, <<"a">>),
    valid_param(Config, [{<<"src-uri">>,  <<"amqp://a:@localhost:5672/a">>},
                         {<<"dest-uri">>, <<"amqp://b:pass@localhost:5672/b">>} | Qs], A),
    [invalid_param(Config, [{<<"src-uri">>,  SrcUri},
                            {<<"dest-uri">>, <<"amqp://a:pass@/a">>} | Qs], A)
     || SrcUri <- [<<"amqp://localhost:5672/a">>,
                   <<"amqp://guest:guest@localhost:5672/a">>,
                   <<"amqp://guest:guest@/a">>]],
    %% src-uri and dest-uri are not valid URIs
    invalid_param(Config,
                  [{<<"src-uri">>,  <<"an arbitrary string">>},
                   {<<"dest-uri">>, <<"\o/ \o/ \o/">>} | Qs], A),
    %% missing src-queue and dest-queue
    invalid_param(Config,
                  [{<<"src-uri">>,  <<"amqp://a:@localhost/a">>},
                   {<<"dest-uri">>, <<"amqp://a:@localhost/b">>}], A),
    valid_param(Config, [{<<"src-uri">>,  <<"amqp://a:pass@/a">>},
                         {<<"dest-uri">>, <<"amqp://b:pass@/a">>} | Qs], A),
    [invalid_param(Config, [{<<"src-uri">>,  SrcUri},
                            {<<"dest-uri">>, <<"amqp://a:pass@/a">>} | Qs], A)
     || SrcUri <- [<<"amqp://a@/a">>, <<"amqp://a:@/a">>, <<"amqp:///a">>,
                   <<"amqp://b@/a">>, <<"amqp://b:@/a">>,
                   [<<"amqp://a:pass@/a">>, <<"amqp:///a">>]]],
    invalid_param(Config, [{<<"src-uri">>,  <<"amqp://a:pass@/a">>},
                           {<<"dest-uri">>, <<"amqp:///a">>} | Qs], A),
    ok = rabbit_ct_broker_helpers:set_user_tags(Config, 0, <<"a">>, [administrator]),
    Admin = lookup_user(Config, <<"a">>),
    valid_param(Config, [{<<"src-uri">>,  <<"amqp:///a">>},
                         {<<"dest-uri">>, <<"amqp://b@/a">>} | Qs], Admin),
    valid_param(Config, [{<<"src-uri">>,  <<"amqp://localhost:5672/a">>},
                         {<<"dest-uri">>, <<"amqp://guest:guest@/a">>} | Qs], Admin),

    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, security_validation_remove_user, []),
    ok.

security_validation_add_user() ->
    [begin
         rabbit_vhost:add(U, <<"acting-user">>),
         rabbit_auth_backend_internal:add_user(U, <<>>, <<"acting-user">>),
         rabbit_auth_backend_internal:set_permissions(
           U, U, <<".*">>, <<".*">>, <<".*">>, <<"acting-user">>)
     end || U <- [<<"a">>, <<"b">>]],
    ok.

security_validation_remove_user() ->
    [begin
         rabbit_vhost:delete(U, <<"acting-user">>),
         rabbit_auth_backend_internal:delete_user(U, <<"acting-user">>)
     end || U <- [<<"a">>, <<"b">>]],
    ok.

get_connection_name(_Config) ->
    <<"Shovel static_shovel_name_as_atom">> = rabbit_shovel_worker:get_connection_name(static_shovel_name_as_atom),
    <<"Shovel dynamic_shovel_name_as_binary">> = rabbit_shovel_worker:get_connection_name({<<"/">>, <<"dynamic_shovel_name_as_binary">>}),
    <<"Shovel">> = rabbit_shovel_worker:get_connection_name({<<"/">>, {unexpected, tuple}}),
    <<"Shovel">> = rabbit_shovel_worker:get_connection_name({one, two, three}),
    <<"Shovel">> = rabbit_shovel_worker:get_connection_name(<<"anything else">>).

credit_flow(Config) ->
    OrigCredit = set_default_credit(Config, {20, 10}),

    with_amqp091_ch(Config,
      fun (Ch) ->
              try
                  shovel_test_utils:set_param_nowait(
                    Config,
                    <<"test">>, [{<<"src-queue">>,    <<"src">>},
                                 {<<"dest-queue">>,   <<"dest">>},
                                 {<<"src-prefetch-count">>, 50},
                                 {<<"ack-mode">>,     <<"on-publish">>},
                                 {<<"src-delete-after">>, <<"never">>}]),
                  shovel_test_utils:await_shovel(Config, <<"test">>),
                  running = shovel_test_utils:get_shovel_status(Config, <<"test">>),

                  ShovelPid = find_shovel_pid(Config),
                  #{dest :=
                        #{current :=
                              {_DestConn, DestChan, _DestUri}}} =
                      get_shovel_state(ShovelPid),
                  WriterPid = find_writer_pid_for_channel(Config, DestChan),

                  %% When the broker-side channel is blocked by flow
                  %% control, it stops reading from the tcp
                  %% socket. After all the OS, BEAM and process buffers
                  %% are full, gen_tcp:send/2 will block the writer
                  %% process. Simulate this by suspending the writer process.
                  true = suspend_process(Config, WriterPid),

                  %% Publish 1000 messages to the src queue
                  amqp_channel:call(Ch, #'confirm.select'{}),
                  publish_count(Ch, <<>>, <<"src">>, <<"hello">>, 1000),
                  amqp_channel:wait_for_confirms(Ch),

                  %% Wait until the shovel is blocked
                  rabbit_ct_helpers:await_condition(
                    fun() ->
                            flow =:= shovel_test_utils:get_shovel_status(Config, <<"test">>)
                    end,
                    5000),

                  %% There should be only one process with a message buildup
                  Top = [{WriterPid, MQLen, _}, {_, P, _} | _] =
                      rabbit_ct_broker_helpers:rpc(
                        Config, 0, recon, proc_count, [message_queue_len, 10]),
                  ct:pal("Top processes by message queue length: ~p", [Top]),
                  ?assert(P < 3),

                  %% The writer process should have only a limited
                  %% message queue. The shovel stops sending messages
                  %% when the channel and shovel process used up all
                  %% their initial credit (that is 20 + 20).
                  2 * 20 = MQLen = proc_info(WriterPid, message_queue_len),

                  %% Most messages should still be in the queue either ready or unacked
                  ExpDestCnt = 0,
                  #{messages := ExpDestCnt} = message_count(Config, <<"dest">>),
                  ExpSrcCnt = 1000 - MQLen,
                  #{messages := ExpSrcCnt,
                    messages_unacknowledged := 50} = message_count(Config, <<"src">>),

                  %% After the writer process is resumed all messages
                  %% should be shoveled to the dest queue, and process
                  %% message queues should be empty
                  resume_process(Config),

                  rabbit_ct_helpers:await_condition(
                    fun() ->
                            #{messages := Cnt} = message_count(Config, <<"src">>),
                            Cnt =:= 0
                    end,
                    5000),
                  %% With on-publish ack mode the shovel acks in src when it publishes
                  %% to dest (no confirms), so src reaching 0 does not guarantee that
                  %% dest has already received all messages from the broker's perspective.
                  rabbit_ct_helpers:await_condition(
                    fun() ->
                            #{messages := Cnt} = message_count(Config, <<"dest">>),
                            Cnt =:= 1000
                    end,
                    5000),
                  [{_, P, _}] =
                      rabbit_ct_broker_helpers:rpc(
                        Config, 0, recon, proc_count, [message_queue_len, 1]),
                  ?assert(P < 3),

                  rabbit_ct_helpers:await_condition(
                    fun() ->
                            running =:= shovel_test_utils:get_shovel_status(Config, <<"test">>)
                    end,
                    5000)
              after
                  resume_process(Config),
                  set_default_credit(Config, OrigCredit)
              end
      end).

delete_after_duration_autodeletes(Config) ->
    %% duration to be coerced to the floor
    Duration = 1,
    Floor = 15,
    with_duration_floor(Config, Floor, fun() ->
        Before = erlang:monotonic_time(millisecond),
        shovel_test_utils:set_param(
          Config, <<"test">>,
          [{<<"src-queue">>,                 <<"src">>},
           {<<"dest-queue">>,                <<"dest">>},
           {<<"src-delete-after">>,          <<"never">>},
           {<<"src-delete-after-duration">>, Duration}]),

        await_autodelete(Config, <<"test">>),

        Elapsed = erlang:monotonic_time(millisecond) - Before,
        ?assert(Elapsed >= Floor * 1000)
    end),
    ok.

delete_after_duration_runs(Config) ->
    with_amqp091_ch(Config,
      fun (Ch) ->
              shovel_test_utils:set_param(
                Config, <<"test">>,
                [{<<"src-queue">>,                 <<"src">>},
                 {<<"dest-queue">>,                <<"dest">>},
                 {<<"src-delete-after-duration">>, 300}]),
              amqp091_publish_expect(Ch, <<>>, <<"src">>, <<"dest">>, <<"hello">>),
              ?assertEqual(running,
                           shovel_test_utils:get_shovel_status(Config, <<"test">>))
      end).

delete_after_duration_runs_long(Config) ->
    MaxSeconds = 10 * 365 * 24 * 60 * 60,
    shovel_test_utils:set_param(
      Config, <<"test">>,
      [{<<"src-queue">>,                 <<"src">>},
       {<<"dest-queue">>,                <<"dest">>},
       {<<"src-delete-after-duration">>, MaxSeconds}]),
    ?assertEqual(running,
                 shovel_test_utils:get_shovel_status(Config, <<"test">>)).

delete_after_duration_expired_handled(_Config) ->
    ?assertEqual({stop, {shutdown, autodelete}},
                 rabbit_amqp091_shovel:handle_source(
                   {internal, delete_after_duration_expired}, #{})),
    ok.

%%----------------------------------------------------------------------------
publish_count(Ch, X, Key, M, Count) ->
    [begin

         amqp091_publish(Ch, X, Key, M)
     end || _ <- lists:seq(1, Count)].

expect_count(Ch, Q, M, Count) ->
    [begin
         amqp091_expect(Ch, Q, M)
     end || _ <- lists:seq(1, Count)],
    amqp091_expect_empty(Ch, Q).

lookup_user(Config, Name) ->
    {ok, User} = rabbit_ct_broker_helpers:rpc(Config, 0,
      rabbit_access_control, check_user_login, [Name, []]),
    User.

set_default_credit(Config, Value) ->
    Key = credit_flow_default_credit,
    OrigValue = rabbit_ct_broker_helpers:rpc(Config, persistent_term, get, [Key]),
    ok = rabbit_ct_broker_helpers:rpc(Config, persistent_term, put, [Key, Value]),
    OrigValue.

message_count(Config, QueueName) ->
    Resource = rabbit_misc:r(<<"/">>, queue, QueueName),
    {ok, Q} = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, lookup, [Resource]),
    maps:from_list(
      rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, info,
                                   [Q, [messages, messages_unacknowledged]])).

%% A process can be only suspended by another process on the same node
suspend_process(Config, Pid) ->
    true = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, spawn_suspender_proc, [Pid]),
    suspended = proc_info(Pid, status),
    true.

%% When the suspender process terminates, the suspended process is also resumed
resume_process(Config) ->
    case rabbit_ct_broker_helpers:rpc(Config, 0, erlang, whereis, [suspender]) of
        undefined ->
            false;
        SusPid ->
            exit(SusPid, kill)
    end.

spawn_suspender_proc(Pid) ->
    undefined = whereis(suspender),
    ReqPid = self(),
    SusPid =
        spawn(
          fun() ->
                  register(suspender, self()),
                  Res = try true = erlang:suspend_process(Pid)
                          catch _:E -> E
                          end,
                  ReqPid ! {suspend_res, self(), Res},
                  %% wait indefinitely
                  receive stop -> ok end
          end),
    receive
        {suspend_res, SusPid, Res} -> Res
    after
        5000 -> timeout
    end.

find_shovel_pid(Config) ->
    [ShovelPid] = [P || P <- rabbit_ct_broker_helpers:rpc(
                               Config, 0, erlang, processes, []),
                        rabbit_shovel_worker ==
                            (try element(1, erpc:call(
                                               node(P), proc_lib, initial_call, [P]))
                             catch _:_ -> undefined
                             end)],
    ShovelPid.

get_shovel_state(ShovelPid) ->
    gen_server2:with_state(ShovelPid, fun rabbit_shovel_worker:get_internal_config/1).

find_writer_pid_for_channel(Config, ChanPid) ->
    {amqp_channel, ChanName} = process_name(ChanPid),
    [WriterPid] = [P || P <- rabbit_ct_broker_helpers:rpc(
                               Config, 0, erlang, processes, []),
                        {rabbit_writer, ChanName} == process_name(P)],
    WriterPid.

process_name(Pid) ->
    try proc_info(Pid, dictionary) of
        Dict ->
            proplists:get_value(process_name, Dict)
    catch _:_ ->
            undefined
    end.

proc_info(Pid, Item) ->
    {Item, Value} = erpc:call(node(Pid), erlang, process_info, [Pid, Item]),
    Value.

cleanup1(_Config) ->
    [rabbit_runtime_parameters:clear(rabbit_misc:pget(vhost, P),
                                     rabbit_misc:pget(component, P),
                                     rabbit_misc:pget(name, P),
                                     <<"acting-user">>) ||
        P <- rabbit_runtime_parameters:list()],
    [rabbit_amqqueue:delete(Q, false, false, <<"acting-user">>)
     || Q <- rabbit_amqqueue:list()].
