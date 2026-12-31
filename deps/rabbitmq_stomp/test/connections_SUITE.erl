%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(connections_SUITE).
-compile(export_all).

-import(rabbit_misc, [pget/2]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include("rabbit_stomp_frame.hrl").
-define(DESTINATION, <<"/queue/bulk-test">>).

all() ->
    [
        messages_not_dropped_on_disconnect,
        connections_not_leaked_on_parse_error,
        stats_are_not_leaked,
        stats,
        heartbeat,
        invalid_heartbeat,
        login_timeout,
        credential_expires,
        authenticated_username_used_after_login,
        incomplete_credentials_refused,
        frame_size,
        frame_size_huge,
        unauthenticated_frame_size_limited,
        unauthenticated_send_returns_error,
        unauthenticated_subscribe_returns_error,
        unauthenticated_disconnect_returns_error,
        unauthenticated_error_does_not_crash_reader,
        connection_is_tracked,
        reader_process_flags,
        user_deletion_closes_connection,
        clear_permissions_closes_connection,
        vhost_connection_limit,
        user_connection_limit,
        connection_churn
    ].

merge_app_env(Config) ->
    rabbit_ct_helpers:merge_app_env(Config,
                                    {rabbit, [
                                              {collect_statistics, basic},
                                              {collect_statistics_interval, 100}
                                             ]}).

init_per_suite(Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config,
                                           [{rmq_nodename_suffix, ?MODULE}]),
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config1,
      [ fun merge_app_env/1 ] ++
      rabbit_ct_broker_helpers:setup_steps()).


end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps()).

-define(GARBAGE, <<"bdaf63dda9d78b075c748b740e7c3510ad203b07\nbdaf63dd">>).

count_connections(Config) ->
    StompPort = get_stomp_port(Config),
    %% The default port is 61613 but it's in the middle of the ephemeral
    %% ports range on many operating systems. Therefore, there is a
    %% chance this port is already in use. Let's use a port close to the
    %% AMQP default port.
    IPv4Count = try
        %% Count IPv4 connections. On some platforms, the IPv6 listener
        %% implicitely listens to IPv4 connections too so the IPv4
        %% listener doesn't exist. Thus this try/catch. This is the case
        %% with Linux where net.ipv6.bindv6only is disabled (default in
        %% most cases).
        rpc_count_connections(Config, {acceptor, {0,0,0,0}, StompPort})
    catch
        _:{badarg, _} -> 0;
        _:Other -> exit({foo, Other})
    end,
    IPv6Count = try
        %% Count IPv6 connections. We also use a try/catch block in case
        %% the host is not configured for IPv6.
        rpc_count_connections(Config, {acceptor, {0,0,0,0,0,0,0,0}, StompPort})
    catch
        _:{badarg, _} -> 0;
        _:Other1 -> exit({foo, Other1})
    end,
    IPv4Count + IPv6Count.

rpc_count_connections(Config, ConnSpec) ->
    rabbit_ct_broker_helpers:rpc(Config, 0,
                                 ranch_server, count_connections, [ConnSpec]).

connections_not_leaked_on_parse_error(Config) ->
    StompPort = get_stomp_port(Config),
    N = count_connections(Config),
    lists:foreach(fun (_) ->
                          {ok, Client = {Socket, _}} = rabbit_stomp_client:connect(StompPort),
                          %% send garbage which trips up the parser
                          gen_tcp:send(Socket, ?GARBAGE),
                          rabbit_stomp_client:send(
                           Client, "LOL", [{<<"">>, <<"">>}])
                  end,
                  lists:seq(1, 100)),
    rabbit_ct_helpers:await_condition(fun() -> count_connections(Config) =:= N end, 30_000),
    ok.

messages_not_dropped_on_disconnect(Config) ->
    StompPort = get_stomp_port(Config),
    N = count_connections(Config),
    {ok, Client} = rabbit_stomp_client:connect(StompPort),
    N1 = N + 1,
    N1 = count_connections(Config),
    [rabbit_stomp_client:send(
       Client, 'SEND', [{<<"destination">>, ?DESTINATION}],
       [integer_to_binary(Count)]) || Count <- lists:seq(1, 1000)],
    rabbit_stomp_client:disconnect(Client),
    QName = rabbit_misc:r(<<"/">>, queue, <<"bulk-test">>),
    ?awaitMatch(N, count_connections(Config), 30_000),
    ?awaitMatch(
       1000,
       begin
           case rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, lookup, [QName]) of
               {ok, Q0} ->
                   pget(messages,
                        rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, info, [Q0, [messages]]));
               _ ->
                   0
           end
       end,
       30_000),
    ok.

get_stomp_port(Config) ->
    rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp).

stats_are_not_leaked(Config) ->
    StompPort = get_stomp_port(Config),
    N = rabbit_ct_broker_helpers:rpc(Config, 0, ets, info, [connection_metrics, size]),
    {ok, C} = gen_tcp:connect("localhost", StompPort, []),
    Bin = <<"GET / HTTP/1.1\r\nHost: www.rabbitmq.com\r\nUser-Agent: curl/7.43.0\r\nAccept: */*\n\n">>,
    gen_tcp:send(C, Bin),
    gen_tcp:close(C),
    timer:sleep(1000), %% Wait for stats to be emitted, which it does every 100ms
    N = rabbit_ct_broker_helpers:rpc(Config, 0, ets, info, [connection_metrics, size]),
    ok.

stats(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Client} = rabbit_stomp_client:connect(StompPort),
    timer:sleep(1000), %% Wait for stats to be emitted, which it does every 100ms
    %% Retrieve the connection Pid
    [Reader] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stomp, list, []),
    [{_, Pid}] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stomp_reader,
                                              info, [Reader, [connection]]),
    %% Verify the content of the metrics, garbage_collection must be present
    [{Pid, Props}] = rabbit_ct_broker_helpers:rpc(Config, 0, ets, lookup,
                                                  [connection_metrics, Pid]),
    true = proplists:is_defined(garbage_collection, Props),
    0 = proplists:get_value(timeout, Props),
    %% If the coarse entry is present, stats were successfully emitted
    [{Pid, _, _, _, _}] = rabbit_ct_broker_helpers:rpc(Config, 0, ets, lookup,
                                                       [connection_coarse_metrics, Pid]),
    rabbit_stomp_client:disconnect(Client),
    ok.

heartbeat(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Client} = rabbit_stomp_client:connect("1.2", "guest", "guest", StompPort,
                                               [{<<"heart-beat">>, <<"5000,7000">>}]),
    timer:sleep(1000), %% Wait for stats to be emitted, which it does every 100ms
    %% Retrieve the connection Pid
    [Reader] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stomp, list, []),
    [{_, Pid}] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stomp_reader,
                                              info, [Reader, [connection]]),
    [{Pid, CreatedProps}] = rabbit_ct_broker_helpers:rpc(Config, 0, ets, lookup,
                                                       [connection_created, Pid]),
    5 = proplists:get_value(timeout, CreatedProps),
    %% Verify the content of the heartbeat timeout
    [{Pid, Props}] = rabbit_ct_broker_helpers:rpc(Config, 0, ets, lookup,
                                                  [connection_metrics, Pid]),
    5 = proplists:get_value(timeout, Props),
    rabbit_stomp_client:disconnect(Client),
    ok.

invalid_heartbeat(Config) ->
    StompPort = get_stomp_port(Config),
    [begin
         {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
         Client = {Sock, []},
         rabbit_stomp_client:send(Client, 'CONNECT',
                                  [{<<"accept-version">>, <<"1.2">>},
                                   {<<"login">>, <<"guest">>},
                                   {<<"passcode">>, <<"guest">>},
                                   {<<"heart-beat">>, Value}]),
         {#stomp_frame{command = 'ERROR'}, _} = rabbit_stomp_client:recv(Client),
         gen_tcp:close(Sock)
     end || Value <- [<<"5000">>, <<"1,2,3">>, <<"a,b">>, <<>>, <<"5000,">>, <<" 1,1">>]],
    ok.

login_timeout(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0,
      application, set_env, [rabbitmq_stomp, login_timeout, 400]),
    StompPort = get_stomp_port(Config),
    {ok, C} = gen_tcp:connect("localhost", StompPort, [{active, false}]),

    try
        {error, closed} = gen_tcp:recv(C, 0, 500)
    after
        rabbit_ct_broker_helpers:rpc(
          Config, 0,
          application, unset_env, [rabbitmq_stomp, login_timeout])
    end.

credential_expires(Config) ->
    Mod = rabbit_auth_backend_internal,
    ExpiryTimestamp = os:system_time(second) + 5,
    rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, meck, expect, [Mod, expiry_timestamp, 1, ExpiryTimestamp]),
    StompPort = get_stomp_port(Config),
    try
        {ok, {Socket, _}} = rabbit_stomp_client:connect("1.2", "guest", "guest",
                                                        StompPort, []),
        {error, timeout} = gen_tcp:recv(Socket, 0, 2000),
        {ok, Data} = gen_tcp:recv(Socket, 0, 30000),
        {ok, Frame, _} = rabbit_stomp_frame:parse(
                           Data, rabbit_stomp_frame:initial_state()),
        'ERROR' = Frame#stomp_frame.command,
        {ok, <<"Credential expired">>} = rabbit_stomp_frame:header(
                                           Frame, <<"message">>),
        {error, closed} = gen_tcp:recv(Socket, 0, 30000)
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, meck, unload, [Mod])
    end.

authenticated_username_used_after_login(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        false ->
            authenticated_username_used_after_login0(Config);
        true ->
            {skip, "Should not run in mixed version environments"}
    end.

authenticated_username_used_after_login0(Config) ->
    Username = <<"stomp-identity">>,
    Rpc = fun(M, F, A) -> rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A) end,
    ok = Rpc(rabbit_auth_backend_internal, add_user, [Username, Username, <<"acting-user">>]),
    ok = Rpc(rabbit_auth_backend_internal, set_permissions,
             [Username, <<"/">>, <<".*">>, <<".*">>, <<".*">>, <<"acting-user">>]),
    {ok, TrackSource} = Rpc(application, get_env, [rabbit, track_auth_attempt_source]),
    ok = Rpc(application, set_env, [rabbit, track_auth_attempt_source, true]),
    ok = Rpc(rabbit_core_metrics, reset_auth_attempt_metrics, []),
    rabbit_ct_broker_helpers:setup_meck(Config),
    Mocked = [rabbit_auth_backend_internal, rabbit_event],
    try
        lists:foreach(fun(Mod) -> ok = Rpc(meck, new, [Mod, [no_link, passthrough]]) end,
                      Mocked),
        ok = Rpc(meck, expect, [rabbit_auth_backend_internal, user_login_authentication, 2,
                                {ok, #auth_user{username = Username, tags = [], impl = none}}]),
        {ok, Client} = rabbit_stomp_client:connect("1.2", "login-header", "password",
                                                   get_stomp_port(Config), []),
        rabbit_stomp_client:send(
          Client, 'SUBSCRIBE', [{<<"destination">>, <<"/topic/identity">>},
                                {<<"id">>, <<"identity">>}, {<<"receipt">>, <<"r">>},
                                {<<"durable">>, <<"true">>}, {<<"auto-delete">>, <<"false">>}]),
        {#stomp_frame{command = 'RECEIPT'}, Client1} = rabbit_stomp_client:recv(Client),
        rabbit_stomp_client:send(
          Client1, 'SUBSCRIBE', [{<<"destination">>, <<"/topic/identity-refused">>},
                                 {<<"id">>, <<"identity-refused">>},
                                 {<<"durable">>, <<"true">>}, {<<"auto-delete">>, <<"false">>},
                                 {<<"x-queue-type">>, <<"stream">>}, {<<"ack">>, <<"auto">>}]),
        {#stomp_frame{command = 'ERROR'}, _} = rabbit_stomp_client:recv(Client1, 30_000),

        Events = [binding_created, binding_deleted, queue_deleted],
        ?awaitMatch(
           [{binding_created, [Username]}, {binding_deleted, [Username]},
            {queue_deleted, [Username]}],
           [{Type, lists:usort(
                     [proplists:get_value(user_who_performed_action, Props)
                      || {_, {rabbit_event, notify, [T, Props | _]}, _}
                             <- Rpc(meck, history, [rabbit_event]),
                         T =:= Type])}
            || Type <- Events],
           30_000),
        Attempts = [A || A <- Rpc(rabbit_core_metrics, get_auth_attempts_by_source, []),
                         pget(protocol, A) =:= <<"stomp">>],
        ?assertEqual([Username], lists:usort([pget(username, A) || A <- Attempts]))
    after
        lists:foreach(fun(Mod) -> _ = Rpc(meck, unload, [Mod]) end, Mocked),
        _ = Rpc(rabbit_amqqueue, delete_with,
                [rabbit_misc:r(<<"/">>, queue,
                               rabbit_stomp_util:subscription_queue_name(
                                 <<"identity">>, <<"identity">>, #stomp_frame{headers = #{}})),
                 false, false, <<"acting-user">>]),
        ok = Rpc(application, set_env, [rabbit, track_auth_attempt_source, TrackSource]),
        _ = Rpc(rabbit_auth_backend_internal, delete_user, [Username, <<"acting-user">>])
    end.

incomplete_credentials_refused(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        false ->
            incomplete_credentials_refused0(Config);
        true ->
            {skip, "Should not run in mixed version environments"}
    end.

incomplete_credentials_refused0(Config) ->
    Rpc = fun(M, F, A) -> rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A) end,
    {ok, DefaultUser} = Rpc(application, get_env, [rabbitmq_stomp, default_user]),
    rabbit_ct_broker_helpers:setup_meck(Config),
    try
        ok = restart_with_default_user(Config, []),
        ok = Rpc(meck, new, [rabbit_auth_backend_internal, [no_link, passthrough]]),
        ok = Rpc(meck, expect, [rabbit_auth_backend_internal, user_login_authentication, 2,
                                {ok, #auth_user{username = <<"guest">>, tags = [], impl = none}}]),
        ?assertEqual('CONNECTED',
                     raw_connect(Config, <<"login:guest\npasscode:guest\n">>)),
        ?assertEqual(1, Rpc(meck, num_calls, [rabbit_auth_backend_internal,
                                              user_login_authentication, '_'])),
        [?assertEqual({'ERROR', {ok, <<"Bad CONNECT">>}}, raw_connect(Config, Headers))
         || Headers <- [<<"login:guest\n">>, <<"passcode:guest\n">>, <<>>]],
        ?assertEqual(1, Rpc(meck, num_calls, [rabbit_auth_backend_internal,
                                              user_login_authentication, '_']))
    after
        _ = Rpc(meck, unload, [rabbit_auth_backend_internal]),
        ok = restart_with_default_user(Config, DefaultUser)
    end.

restart_with_default_user(Config, DefaultUser) ->
    Rpc = fun(M, F, A) -> rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A) end,
    ok = Rpc(application, stop, [rabbitmq_stomp]),
    ok = Rpc(application, set_env, [rabbitmq_stomp, default_user, DefaultUser]),
    ok = Rpc(application, start, [rabbitmq_stomp]).

raw_connect(Config, Headers) ->
    {ok, Sock} = gen_tcp:connect(localhost, get_stomp_port(Config), [{active, false}, binary]),
    ok = gen_tcp:send(Sock, [<<"CONNECT\naccept-version:1.2\n">>, Headers, <<"\n\0">>]),
    {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
    ok = gen_tcp:close(Sock),
    {ok, Frame, _} = rabbit_stomp_frame:parse(Data, rabbit_stomp_frame:initial_state()),
    case Frame of
        #stomp_frame{command = 'ERROR'} ->
            {'ERROR', rabbit_stomp_frame:header(Frame, <<"message">>)};
        #stomp_frame{command = Command} ->
            Command
    end.

frame_size(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0,
      application, set_env, [rabbitmq_stomp, max_frame_size, 80]),
    StompPort = get_stomp_port(Config),
    {ok, Client} = rabbit_stomp_client:connect("1.2", "guest", "guest", StompPort,
                                               [{<<"heart-beat">>, <<"5000,7000">>}]),
    ok = rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"qwe">>}],
      ["Lorem ipsum dolor sit amet viverra fusce. "
       "Lorem ipsum dolor sit amet viverra fusce. "
       "Lorem ipsum dolor sit amet viverra fusce."
       "Lorem ipsum dolor sit amet viverra fusce."
       "Lorem ipsum dolor sit amet viverra fusce."]),
    {S, _} = Client,
    {error, closed} = gen_tcp:recv(S, 0, 500),
    ok.


frame_size_huge(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0,
      application, set_env, [rabbitmq_stomp, max_frame_size, 700]),
    StompPort = get_stomp_port(Config),
    {ok, Client} = rabbit_stomp_client:connect("1.2", "guest", "guest", StompPort,
                                               [{<<"heart-beat">>, <<"5000,7000">>}]),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"qwe">>}],
      [base64:encode(crypto:strong_rand_bytes(100000000))]),
    {S, _} = Client,
    {error, closed} = gen_tcp:recv(S, 0, 500),
    ok.

unauthenticated_frame_size_limited(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
    Pad = binary:copy(<<"a">>, 70000),
    Frame = <<"CONNECT\naccept-version:1.2\nx-pad:", Pad/binary, "\n">>,
    ok = gen_tcp:send(Sock, Frame),
    {error, closed} = gen_tcp:recv(Sock, 0, 5000),
    gen_tcp:close(Sock).

%% Sending a SEND frame before CONNECT must produce an ERROR
%% frame, not crash the reader process.
unauthenticated_send_returns_error(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
    ok = gen_tcp:send(Sock, <<"SEND\ndestination:/queue/foo\n\nhello\0">>),
    {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
    {ok, Frame, _} = rabbit_stomp_frame:parse(Data, rabbit_stomp_frame:initial_state()),
    'ERROR' = Frame#stomp_frame.command,
    gen_tcp:close(Sock).

unauthenticated_subscribe_returns_error(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
    ok = gen_tcp:send(Sock, <<"SUBSCRIBE\ndestination:/queue/foo\nid:0\n\n\0">>),
    {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
    {ok, Frame, _} = rabbit_stomp_frame:parse(Data, rabbit_stomp_frame:initial_state()),
    'ERROR' = Frame#stomp_frame.command,
    gen_tcp:close(Sock).

unauthenticated_disconnect_returns_error(Config) ->
    StompPort = get_stomp_port(Config),
    {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
    ok = gen_tcp:send(Sock, <<"DISCONNECT\n\n\0">>),
    {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
    {ok, Frame, _} = rabbit_stomp_frame:parse(Data, rabbit_stomp_frame:initial_state()),
    'ERROR' = Frame#stomp_frame.command,
    gen_tcp:close(Sock).

%% After rejecting an unauthenticated frame, the reader must still
%% be alive and able to accept a proper CONNECT.
unauthenticated_error_does_not_crash_reader(Config) ->
    StompPort = get_stomp_port(Config),
    N = count_connections(Config),
    {ok, Sock} = gen_tcp:connect(localhost, StompPort, [{active, false}, binary]),
    ok = gen_tcp:send(Sock, <<"SEND\ndestination:/queue/foo\n\nhello\0">>),
    {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
    {ok, ErrFrame, _} = rabbit_stomp_frame:parse(Data, rabbit_stomp_frame:initial_state()),
    'ERROR' = ErrFrame#stomp_frame.command,
    gen_tcp:close(Sock),
    ?awaitMatch(N, count_connections(Config), 5_000),
    ok.

connection_is_tracked(Config) ->
    {ok, Client} = rabbit_stomp_client:connect(get_stomp_port(Config)),
    ?awaitMatch(1, count_tracked_stomp_connections(Config), 30_000),
    ?assertEqual(1, rabbit_ct_broker_helpers:rpc(
                      Config, 0, rabbit_connection_tracking,
                      count_tracked_items_in, [{user, <<"guest">>}])),
    rabbit_stomp_client:disconnect(Client),
    ?awaitMatch(0, count_tracked_stomp_connections(Config), 30_000).

reader_process_flags(Config) ->
    {ok, Client} = rabbit_stomp_client:connect(get_stomp_port(Config)),
    [Reader] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stomp, list, []),
    MemoryLimit = rabbit_ct_broker_helpers:rpc(Config, 0, vm_memory_monitor, get_memory_limit, []),
    MaxHeapSize = MemoryLimit div erlang:system_info(wordsize),
    ?assertMatch({max_heap_size, #{size := MaxHeapSize}},
                 rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info,
                                              [Reader, max_heap_size])),
    rabbit_stomp_client:disconnect(Client).

user_deletion_closes_connection(Config) ->
    User = <<"stomp-tracked-user">>,
    connection_closed_on(Config, User,
                         fun() -> rabbit_ct_broker_helpers:delete_user(Config, User) end).

clear_permissions_closes_connection(Config) ->
    User = atom_to_binary(?FUNCTION_NAME),
    connection_closed_on(Config, User,
                         fun() ->
                                 rabbit_ct_broker_helpers:clear_permissions(Config, User, <<"/">>)
                         end),
    ok = rabbit_ct_broker_helpers:delete_user(Config, User).

connection_closed_on(Config, User, Revoke) ->
    ok = rabbit_ct_broker_helpers:add_user(Config, 0, User, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, <<"/">>),
    {ok, {Sock, _}} = rabbit_stomp_client:connect("1.2", binary_to_list(User),
                                                  binary_to_list(User),
                                                  get_stomp_port(Config), []),
    ?assertEqual(1, count_tracked_stomp_connections(Config)),
    ok = Revoke(),
    ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 30_000)),
    ?awaitMatch(0, count_tracked_stomp_connections(Config), 30_000).

vhost_connection_limit(Config) ->
    ok = rabbit_ct_broker_helpers:set_vhost_limit(Config, 0, <<"/">>, max_connections, 1),
    try
        {ok, Client} = rabbit_stomp_client:connect(get_stomp_port(Config)),
        ?assertEqual(<<"Connection refused: vhost connection limit reached">>,
                     connect_error(Config, "guest")),
        rabbit_stomp_client:disconnect(Client)
    after
        ok = rabbit_ct_broker_helpers:clear_vhost_limit(Config, 0, <<"/">>)
    end.

user_connection_limit(Config) ->
    ok = rabbit_ct_broker_helpers:set_user_limits(Config, <<"guest">>,
                                                  #{max_connections => 1}),
    try
        {ok, Client} = rabbit_stomp_client:connect(get_stomp_port(Config)),
        ?assertEqual(<<"Connection refused: user connection limit reached">>,
                     connect_error(Config, "guest")),
        rabbit_stomp_client:disconnect(Client)
    after
        ok = rabbit_ct_broker_helpers:clear_user_limits(Config, <<"guest">>, all)
    end.

count_tracked_stomp_connections(Config) ->
    length([C || #tracked_connection{protocol = {'STOMP', _}} = C
                     <- rabbit_ct_broker_helpers:rpc(
                          Config, 0, rabbit_connection_tracking, list, [])]).

connect_error(Config, User) ->
    {ok, Sock} = gen_tcp:connect(localhost, get_stomp_port(Config),
                                 [{active, false}, binary]),
    Client = {Sock, []},
    rabbit_stomp_client:send(Client, 'CONNECT',
                             [{<<"accept-version">>, <<"1.2">>},
                              {<<"login">>, list_to_binary(User)},
                              {<<"passcode">>, list_to_binary(User)}]),
    {#stomp_frame{command = 'ERROR'} = Frame, _} = rabbit_stomp_client:recv(Client),
    gen_tcp:close(Sock),
    iolist_to_binary(lists:reverse(Frame#stomp_frame.body_iolist_rev)).

connection_churn(Config) ->
    User = atom_to_binary(?FUNCTION_NAME),
    ok = rabbit_ct_broker_helpers:add_user(Config, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, <<"/">>),
    Port = get_stomp_port(Config),
    Open = churn_connect(Port, User),
    Workers = [spawn_monitor(
                 fun() ->
                         [ok = gen_tcp:close(churn_connect(Port, User))
                          || _ <- lists:seq(1, 50)]
                 end) || _ <- lists:seq(1, 20)],
    [receive {'DOWN', Ref, process, Pid, Reason} -> ?assertEqual(normal, Reason)
     end || {Pid, Ref} <- Workers],
    Tracked = fun() ->
                      {rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_connection_tracking,
                                                    count_tracked_items_in, [{user, User}]),
                       rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_connection_tracking,
                                                    list_of_user, [User])}
              end,
    ?awaitMatch({1, [_]}, Tracked(), 30_000),
    ok = gen_tcp:close(Open),
    ?awaitMatch({0, []}, Tracked(), 30_000),
    ok = rabbit_ct_broker_helpers:delete_user(Config, User).

churn_connect(Port, User) ->
    {ok, Sock} = gen_tcp:connect(localhost, Port, [{active, false}, binary]),
    Client = {Sock, []},
    rabbit_stomp_client:send(Client, 'CONNECT', [{<<"accept-version">>, <<"1.2">>},
                                                 {<<"login">>, User},
                                                 {<<"passcode">>, User}]),
    {#stomp_frame{command = 'CONNECTED'}, _} = rabbit_stomp_client:recv(Client, 30_000),
    Sock.
