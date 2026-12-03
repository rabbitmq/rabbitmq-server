%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_web_stomp_handler).
-behaviour(cowboy_websocket).
-behaviour(cowboy_sub_protocol).

-include_lib("kernel/include/logger.hrl").
-include_lib("rabbitmq_stomp/include/rabbit_stomp.hrl").
-include_lib("rabbitmq_stomp/include/rabbit_stomp_frame.hrl").
-include_lib("rabbit_common/include/logging.hrl").

%% Websocket.
-export([
    init/2,
    websocket_init/1,
    websocket_handle/2,
    websocket_info/2,
    terminate/3
]).
-export([close_connection/2]).
-export([conserve_resources/3]).

%% cowboy_sub_protocol
-export([upgrade/4,
         upgrade/5,
         takeover/7]).

-record(state, {
    frame_type,
    heartbeat_mode,
    heartbeat,
    heartbeat_sup,
    parse_state,
    parser_config,
    proc_state,
    state,
    blocked_by = sets:new([{version, 2}]) :: sets:set(rabbit_alarm:resource_alarm_source()),
    replies_before_login = 0 :: non_neg_integer(),
    pings = {undefined, 0} :: {integer() | undefined, non_neg_integer()},
    stream_buffer :: {{pid(), cowboy_stream:streamid()}, non_neg_integer()} | undefined,
    socket,
    peername,
    auth_hd,
    stats_timer,
    connection,
    current_frame_size = 0,
    max_frame_size,
    idle_timeout
}).

-define(APP, rabbitmq_web_stomp).
-define(MAX_REPLIES_BEFORE_LOGIN, 100).
-define(MAX_PINGS_PER_SECOND, 10).

%% cowboy_sub_protcol
upgrade(Req, Env, Handler, HandlerState) ->
    upgrade(Req, Env, Handler, HandlerState, #{}).

%% We create a proxy socket for HTTP/2 even if no proxy was used,
%% and add a special field 'http_version' to indicate this is HTTP/2.
upgrade(Req=#{version := 'HTTP/2', pid := Parent, peer := Peer, sock := Sock},
        Env, Handler, HandlerState, Opts) ->
    %% Cowboy doesn't expose the socket when HTTP/2 is used.
    %% We take it directly from the connection's state.
    %%
    %% @todo Ideally we would not need the real socket for
    %%       normal operations. But we currently need it for
    %%       the heartbeat processes to do their job. In the
    %%       future we should not rely on those processes
    %%       and instead do the heartbeating directly in the
    %%       Websocket handler.
    RealSocket = element(4,element(1,sys:get_state(Parent))),
    ProxyInfo = case Req of
        #{proxy_header := ProxyHeader} ->
            ProxyHeader#{http_version => 'HTTP/2'};
        _ ->
            {SrcAddr, SrcPort} = Peer,
            {DestAddr, DestPort} = Sock,
            #{
                http_version => 'HTTP/2',
                src_address => SrcAddr,
                src_port => SrcPort,
                dest_address => DestAddr,
                dest_port => DestPort
            }
    end,
    ProxySocket = {rabbit_proxy_socket, RealSocket, ProxyInfo},
    cowboy_websocket:upgrade(Req, Env, Handler, HandlerState#state{socket = ProxySocket}, Opts);
upgrade(Req, Env, Handler, HandlerState, Opts) ->
    cowboy_websocket:upgrade(Req, Env, Handler, HandlerState, Opts).

%% This is only called for HTTP/1.1.
takeover(Parent, Ref, Socket, Transport, Opts, Buffer, {Handler, HandlerState}) ->
    Sock = case HandlerState#state.socket of
               undefined ->
                   Socket;
               ProxyInfo ->
                   {rabbit_proxy_socket, Socket, ProxyInfo}
           end,
    Env0 = maps:get(env, Opts, #{}),
    Env = Env0#{socket => Sock},
    cowboy_websocket:takeover(Parent, Ref, Socket, Transport, maps:put(env, Env, Opts), Buffer,
                              {Handler, HandlerState#state{socket = Sock}}).

%% Websocket.
init(Req0, Opts) ->
    case check_origin(Req0) of
        ok ->
            logger:set_process_metadata(#{domain => ?RMQLOG_DOMAIN_CONN}),
            {PeerAddr, _PeerPort} = maps:get(peer, Req0),
            {_, KeepaliveSup} = lists:keyfind(keepalive_sup, 1, Opts),
            SockInfo = maps:get(proxy_header, Req0, undefined),
            Req = case cowboy_req:parse_header(<<"sec-websocket-protocol">>, Req0) of
                undefined  -> Req0;
                Protocols ->
                    case filter_stomp_protocols(Protocols) of
                        [] -> Req0;
                        [StompProtocol|_] ->
                            cowboy_req:set_resp_header(<<"sec-websocket-protocol">>,
                                StompProtocol, Req0)
                    end
            end,
            WsOpts0 = proplists:get_value(ws_opts, Opts, #{}),
            WsOpts = maps:merge(#{compress => true,
                                   idle_timeout => 60_000,
                                   max_frame_size => unauthenticated_frame_size()}, WsOpts0),
            {?MODULE, Req, #state{
                frame_type         = proplists:get_value(type, Opts, text),
                heartbeat_sup      = KeepaliveSup,
                heartbeat          = {none, none},
                heartbeat_mode     = heartbeat,
                state              = running,
                idle_timeout       = maps:get(idle_timeout, WsOpts),
                socket             = SockInfo,
                peername           = PeerAddr,
                auth_hd            = cowboy_req:header(<<"authorization">>, Req)
            }, WsOpts#{data_delivery => relay}};
        {error, origin_not_allowed} ->
            ?LOG_WARNING("Web STOMP: WebSocket connection rejected, "
                         "origin not in allow_origins: ~0tP",
                         [cowboy_req:header(<<"origin">>, Req0), 10]),
            {ok,
             cowboy_req:reply(403, #{<<"connection">> => <<"close">>}, Req0),
             #state{}}
    end.

websocket_init(State) ->
    process_flag(trap_exit, true),
    rabbit_access_control:set_max_heap_size_unauthenticated(rabbitmq_web_stomp),
    {ok, ProcessorState, ParserConfig} = init_processor_state(State),
    LoginTimeout = application:get_env(rabbitmq_stomp, login_timeout, 10_000),
    erlang:send_after(LoginTimeout, self(), login_timeout),
    Alarms = rabbit_alarm:register(self(), {?MODULE, conserve_resources, []}),
    %% A non-`normal` exit reason makes `cowboy_stream_h` reset the HTTP/2 stream,
    %% which discards replies the client has not read yet.
    {[{shutdown_reason, unauthenticated}], rabbit_event:init_stats_timer(control_throttle(
           State#state{proc_state     = ProcessorState,
                       parser_config  = ParserConfig,
                       blocked_by     = sets:from_list(Alarms, [{version, 2}]),
                       max_frame_size = unauthenticated_frame_size(),
                       parse_state    = rabbit_stomp_frame:initial_state(ParserConfig)}),
           #state.stats_timer)}.

-spec conserve_resources(pid(),
                         rabbit_alarm:resource_alarm_source(),
                         rabbit_alarm:resource_alert()) -> ok.
conserve_resources(Pid, Source, {_, Conserve, _}) ->
    Pid ! {conserve_resources, Source, Conserve},
    ok.

-spec close_connection(pid(), string()) -> 'ok'.
close_connection(Pid, Reason) ->
    ?LOG_INFO("Web STOMP: will terminate connection process ~tp, reason: ~ts",
                               [Pid, Reason]),
    try
        sys:terminate(Pid, Reason)
    catch
        exit:{noproc, _} -> ok
    end.

init_processor_state(#state{socket=Sock, auth_hd=AuthHd}) ->
    Self = self(),
    SendFun = fun(Data) ->
                      Self ! {send, Data},
                      ok
              end,

    SSLLogin = application:get_env(rabbitmq_stomp, ssl_cert_login, false),
    Defaults = #stomp_parser_config{},
    StompConfig0 = #stomp_configuration{
                      ssl_cert_login    = SSLLogin,
                      implicit_connect  = false,
                      max_headers       = application:get_env(
                                            rabbitmq_stomp, max_headers,
                                            Defaults#stomp_parser_config.max_headers),
                      max_header_length = application:get_env(
                                            rabbitmq_stomp, max_header_length,
                                            Defaults#stomp_parser_config.max_header_length),
                      max_body_length   = rabbit_stomp:max_body_length()},
    UseHTTPAuth = application:get_env(rabbitmq_web_stomp, use_http_auth, false),
    UserConfig = application:get_env(rabbitmq_stomp, default_user, undefined),
    StompConfig1 = rabbit_stomp:parse_default_user(UserConfig, StompConfig0),
    StompConfig2 = case UseHTTPAuth of
        true ->
            case AuthHd of
                undefined ->
                    %% We fall back to the default STOMP credentials.
                    StompConfig1#stomp_configuration{force_default_creds = true};
                _ ->
                    {basic, HTTPLogin, HTTPPassCode}
                        = cow_http_hd:parse_authorization(AuthHd),
                    StompConfig0#stomp_configuration{
                      default_login = HTTPLogin,
                      default_passcode = HTTPPassCode,
                      force_default_creds = true}
            end;
        false ->
            StompConfig1
    end,

    RealSocket = rabbit_net:unwrap_socket(Sock),
    {ok, ConnStr} = rabbit_net:connection_string(Sock, inbound),
    ConnName = rabbit_data_coercion:to_binary(ConnStr),
    {ok, {PeerHost, PeerPort, Host, Port}} = rabbit_net:socket_ends(Sock, inbound),
    logger:update_process_metadata(#{connection => ConnName}),
    LoginNameFromCertificate = rabbit_stomp_reader:ssl_login_name(RealSocket, StompConfig2),
    ProcessorState = rabbit_stomp_processor:initial_state(
        StompConfig2,
        {SendFun, LoginNameFromCertificate, ConnName,
         Host, Port, PeerHost, PeerPort}),
    ParserConfig = #stomp_parser_config{
                      max_headers       = StompConfig2#stomp_configuration.max_headers,
                      max_header_length = StompConfig2#stomp_configuration.max_header_length,
                      max_body_length   = StompConfig2#stomp_configuration.max_body_length},
    {ok, ProcessorState, ParserConfig}.

websocket_handle({text, Data}, State) ->
    handle_data(Data, State);
websocket_handle({binary, Data}, State) ->
    handle_data(Data, State);
websocket_handle(ping, State) ->
    count_ping(State);
websocket_handle({ping, _}, State) ->
    count_ping(State);
websocket_handle(_Frame, State) ->
    {ok, State}.

websocket_info({stream_buffer_sync, StreamBuffer}, State) ->
    {ok, State#state{stream_buffer = StreamBuffer}};
websocket_info({send, Msg}, State=#state{frame_type=FrameType, stream_buffer=StreamBuffer0}) ->
    case reply_before_login(State) of
        {ok, State1} ->
            case rabbit_web_stomp_stream_handler:sync(Msg, StreamBuffer0, State1#state.state =/= blocked) of
                {ok, StreamBuffer} -> {reply, {FrameType, Msg}, State1#state{stream_buffer = StreamBuffer}};
                Limit -> websocket_info(Limit, State1)
            end;
        Stop -> Stop
    end;

websocket_info({conserve_resources, Source, Conserve},
               State = #state{blocked_by = BlockedBy0}) ->
    BlockedBy = case Conserve of
                    true ->
                        sets:add_element(Source, BlockedBy0);
                    false ->
                        sets:del_element(Source, BlockedBy0)
                end,
    handle_credits(State#state{blocked_by = BlockedBy});
%% A non-`normal` exit reason makes `cowboy_stream_h` reset the HTTP/2 stream.
websocket_info(send_buffer_limit_reached, State) ->
    {[{shutdown_reason, send_buffer_full}, close], State};
websocket_info({bump_credit, Msg}, State) ->
    credit_flow:handle_bump_msg(Msg),
    handle_credits(State);

websocket_info({'$gen_cast', QueueEvent = {queue_event, _, _}},
               State = #state{proc_state = ProcState0}) ->
    case rabbit_stomp_processor:handle_queue_event(QueueEvent, ProcState0) of
        {ok, ProcState} ->
            {ok, State#state{proc_state = ProcState}};
        {error, _Reason, ProcState} ->
            stop(State#state{proc_state = ProcState})
    end;
websocket_info({{'DOWN', _QName}, _MRef, process, _Pid, _Reason} = Evt,
               State = #state{proc_state = ProcState0}) ->
    {ok, ProcState} = rabbit_stomp_processor:handle_down(Evt, ProcState0),
    {ok, State#state{proc_state = ProcState}};
websocket_info({'DOWN', _MRef, process, QPid, _Reason}, State) ->
    rabbit_amqqueue_common:notify_sent_queue_down(QPid),
    {ok, State};
websocket_info(connection_created, State = #state{proc_state = ProcState}) ->
    State1 = State#state{connection = self()},
    Infos = [{pid, self()},
             {name, rabbit_stomp_processor:adapter_name(ProcState)},
             {protocol, rabbit_stomp_processor:info(protocol, ProcState)},
             {peer_host, rabbit_stomp_processor:info(peer_host, ProcState)},
             {peer_port, rabbit_stomp_processor:info(peer_port, ProcState)},
             {host, rabbit_stomp_processor:info(host, ProcState)},
             {port, rabbit_stomp_processor:info(port, ProcState)},
             {user, rabbit_stomp_processor:info(user, ProcState)},
             {vhost, rabbit_stomp_processor:info(vhost, ProcState)},
             {node, node()},
             {connected_at, rabbit_stomp_processor:info(connected_at, ProcState)}],
    rabbit_core_metrics:connection_created(self(), Infos),
    rabbit_event:notify(connection_created, Infos),
    logger:update_process_metadata(
      #{connection => rabbit_stomp_processor:adapter_name(ProcState),
        vhost => rabbit_stomp_processor:info(vhost, ProcState),
        user => rabbit_stomp_processor:info(user, ProcState)}),
    {ok, State1};

websocket_info({start_heartbeats, _},
               State = #state{heartbeat_mode = no_heartbeat}) ->
    {ok, State};

websocket_info({start_heartbeats, {0, 0}}, State) ->
    {ok, State};
websocket_info({start_heartbeats, {SendTimeout, ReceiveTimeout}},
               State = #state{socket         = Sock,
                              heartbeat_sup  = SupPid,
                              heartbeat_mode = heartbeat,
                              state          = ConnState}) ->
    Self = self(),
    SendFun = fun () -> Self ! {send, <<$\n>>}, ok end,
    ReceiveFun = fun() -> Self ! client_timeout end,
    Heartbeat = case Sock of
        {rabbit_proxy_socket, RealSocket, #{http_version := 'HTTP/2'}} ->
            %% HTTP/2 Websocket may have multiple Websocket sessions
            %% on a single connection (this can happen for example
            %% when refreshing a page). As a result we need to attach
            %% the heartbeat processes to the session. We do this via
            %% a link for now. @todo In the future we will have a
            %% mechanism in Cowboy to attach them to the stream.
            {ok, Sender} = rabbit_heartbeat:start_heartbeat_sender(RealSocket,
                SendTimeout, SendFun, {heartbeat_sender, unknown}),
            {ok, Receiver} = rabbit_heartbeat:start_heartbeat_receiver(RealSocket,
                ReceiveTimeout, ReceiveFun, {heartbeat_receiver, unknown}),
            {Sender, Receiver};
        _ ->
            rabbit_heartbeat:start(SupPid, Sock, SendTimeout,
                                   SendFun, ReceiveTimeout, ReceiveFun)
    end,
    case ConnState of
        blocked -> rabbit_heartbeat:pause_monitor(Heartbeat);
        _ -> ok
    end,
    {ok, State#state{heartbeat = Heartbeat}};
websocket_info(client_timeout, State) ->
    stop(State);

websocket_info({shutdown, Reason}, State) ->
    stop(State, 1000, Reason);

websocket_info(credential_expired, State = #state{proc_state = ProcState}) ->
    ?LOG_WARNING("Web STOMP: closing connection ~ts of user '~ts': "
                 "credential has expired",
                 [rabbit_stomp_processor:adapter_name(ProcState),
                  rabbit_stomp_processor:info(user, ProcState)]),
    ProcState1 = rabbit_stomp_processor:send_credential_expired_error(ProcState),
    self() ! close_websocket,
    {[], State#state{proc_state = ProcState1}};

%%----------------------------------------------------------------------------
websocket_info({'EXIT', _From, _Reason}, State) ->
    stop(State);
websocket_info(close_websocket, State) ->
    stop(State);

%%----------------------------------------------------------------------------

websocket_info(emit_stats, State) ->
    {ok, emit_stats(State)};

websocket_info(increase_max_frame_size, State) ->
    {[{set_options, #{max_frame_size => authenticated_frame_size() + 4096}}, {shutdown_reason, normal}], State};

websocket_info(login_timeout, State = #state{proc_state = ProcState}) ->
    case rabbit_stomp_processor:info(user, ProcState) of
        undefined ->
            ?LOG_ERROR("Web STOMP: closing connection (login timeout)"),
            stop(State);
        _ ->
            {ok, State}
    end;

websocket_info(Msg, State) ->
    ?LOG_INFO("Web STOMP: unexpected message ~tp",
                    [Msg]),
    {ok, State}.

terminate(_Reason, _Req, State = #state{proc_state = undefined}) ->
    terminate_heartbeaters(State);
terminate(_Reason, _Req, State = #state{proc_state = ProcState}) ->
    maybe_notify_connection_closed(State),
    _ = rabbit_stomp_processor:flush_and_die(ProcState),
    terminate_heartbeaters(State).

maybe_notify_connection_closed(#state{connection = undefined}) ->
    ok;
maybe_notify_connection_closed(#state{proc_state = ProcState}) ->
    rabbit_core_metrics:connection_closed(self()),
    rabbit_event:notify(connection_closed,
                        [{pid, self()},
                         {name, rabbit_stomp_processor:adapter_name(ProcState)},
                         {node, node()}]).

terminate_heartbeaters(#state{heartbeat = {none, none}}) ->
    ok;
terminate_heartbeaters(#state{heartbeat = {SPid, RPid}}) ->
    %% Don't assume that these processes are still alive.
    safe_terminate(SPid),
    safe_terminate(RPid),
    ok.

safe_terminate(none) ->
    ok;
safe_terminate(Pid) ->
    try
        sys:terminate(Pid, shutdown)
    catch
        exit:{noproc, _} -> ok
    end.

%%----------------------------------------------------------------------------

check_origin(Req) ->
    case application:get_env(?APP, allow_origins, []) of
        [] ->
            ok;
        AllowedOrigins ->
            case cowboy_req:header(<<"origin">>, Req) of
                undefined ->
                    ok;
                Origin ->
                    case lists:member(binary_to_list(Origin), AllowedOrigins) of
                        true -> ok;
                        false -> {error, origin_not_allowed}
                    end
            end
    end.

%% The protocols v10.stomp, v11.stomp and v12.stomp are registered
%% at IANA: https://www.iana.org/assignments/websocket/websocket.xhtml

filter_stomp_protocols(Protocols) ->
    lists:reverse(lists:sort(lists:filter(
        fun(<< "v1", C, ".stomp">>)
            when C =:= $2; C =:= $1; C =:= $0 -> true;
           (_) ->
            false
        end,
        Protocols))).

%%----------------------------------------------------------------------------

handle_data(Data, State0) ->
    case handle_data1(Data, State0) of
        {ok, State1 = #state{state = blocked}} ->
            {[{set_options, #{idle_timeout => infinity}}, {active, false}], State1};
        {error, Error0} ->
            %% A WebSocket Close reason is limited to 123 bytes. `~P` without `t`
            %% produces one byte per character.
            Error1 = lists:sublist(rabbit_misc:format("~0P", [Error0, 10]), 123),
            ?LOG_ERROR("STOMP detected framing error '~ts'", [Error1]),
            stop(State0, 1007, Error1);
        Other ->
            Other
    end.

handle_data1(<<>>, State) ->
    {ok, ensure_stats_timer(State)};
handle_data1(Bytes, State = #state{proc_state         = ProcState,
                                   parse_state        = ParseState,
                                   parser_config      = ParserConfig,
                                   current_frame_size = FrameSize,
                                   max_frame_size     = MaxFrameSize,
                                   connection         = OldConn}) ->
    case rabbit_stomp_frame:parse(Bytes, ParseState) of
        {more, ParseState1} ->
            FrameSize1 = FrameSize + byte_size(Bytes),
            case frame_size_exceeded(FrameSize1, MaxFrameSize) of
                true ->
                    {error, {frame_too_big, {FrameSize1, MaxFrameSize}}};
                false ->
                    {ok, ensure_stats_timer(
                           State#state{parse_state        = ParseState1,
                                       current_frame_size = FrameSize1})}
            end;
        {ok, Frame, Rest} ->
            FrameSize1 = FrameSize + byte_size(Bytes) - byte_size(Rest),
            case frame_size_exceeded(FrameSize1, MaxFrameSize) of
                true ->
                    {error, {frame_too_big, {FrameSize1, MaxFrameSize}}};
                false ->
                    case rabbit_stomp_processor:process_frame(Frame, ProcState) of
                        {ok, ProcState1} ->
                            MaxFrameSize1 = maybe_raise_frame_size_limit(
                                              OldConn, ProcState1, MaxFrameSize),
                            ParseState1 = rabbit_stomp_frame:initial_state(ParserConfig),
                            State1 = maybe_block(State, Frame),
                            handle_data1(
                              Rest,
                              State1 #state{ parse_state        = ParseState1,
                                             proc_state         = ProcState1,
                                             current_frame_size = 0,
                                             max_frame_size     = MaxFrameSize1 });
                        {stop, _Reason, ProcState1} ->
                            %% do not exit here immediately, because we need to wait for messages eventually enqueued by process_request
                            self() ! close_websocket,
                            {ok, State#state{ proc_state = ProcState1 }}
                    end
            end;
        Other ->
            Other
    end.

-spec frame_size_exceeded(non_neg_integer(), non_neg_integer()) -> boolean().
frame_size_exceeded(Size, Max) -> Size > Max.

-spec unauthenticated_frame_size() -> pos_integer().
unauthenticated_frame_size() ->
    application:get_env(rabbitmq_stomp, max_frame_size_unauthenticated,
                        ?DEFAULT_MAX_FRAME_SIZE_UNAUTHENTICATED) + 4096.

-spec authenticated_frame_size() -> non_neg_integer().
authenticated_frame_size() ->
    application:get_env(rabbitmq_stomp, max_frame_size, ?DEFAULT_MAX_FRAME_SIZE).

%% A STOMP frame may span many WebSocket messages that each stay within the
%% per-message limit while the parser continuation retains their sum, and
%% permessage-deflate lets small unauthenticated input expand into a large
%% continuation. Cap that sum until the client authenticates.
-spec maybe_raise_frame_size_limit(pid() | none | undefined,
                                   term(),
                                   non_neg_integer()) ->
    non_neg_integer().
maybe_raise_frame_size_limit(OldConn, ProcState, Max)
  when OldConn =:= none; OldConn =:= undefined ->
    case rabbit_stomp_processor:info(user, ProcState) of
        undefined ->
            Max;
        _ ->
            self() ! increase_max_frame_size,
            authenticated_frame_size()
    end;
maybe_raise_frame_size_limit(_, _, Max) ->
    Max.

maybe_block(State = #state{state = blocking, heartbeat = Heartbeat},
            #stomp_frame{command = 'SEND'}) ->
    rabbit_heartbeat:pause_monitor(Heartbeat),
    State#state{state = blocked};
maybe_block(State, _) ->
    State.

stop(State) ->
    stop(State, 1000, "STOMP died").

reply_before_login(State = #state{proc_state = ProcState, replies_before_login = N}) ->
    case rabbit_stomp_processor:info(user, ProcState) of
        undefined when N >= ?MAX_REPLIES_BEFORE_LOGIN ->
            stop(State, 1002, "Too many frames before CONNECT");
        undefined ->
            {ok, State#state{replies_before_login = N + 1}};
        _ ->
            {ok, State}
    end.

count_ping(State = #state{pings = {Second, N}}) ->
    case erlang:monotonic_time(second) of
        Second when N >= ?MAX_PINGS_PER_SECOND ->
            stop(State, 1002, "Too many pings");
        Second ->
            {ok, State#state{pings = {Second, N + 1}}};
        Now ->
            {ok, State#state{pings = {Now, 1}}}
    end.

stop(State, CloseCode, Error0) ->
    maybe_emit_stats(State),
    Error1 = rabbit_data_coercion:to_binary(Error0),
    {[{close, CloseCode, Error1}], State}.

%%----------------------------------------------------------------------------

handle_credits(State0) ->
    State = control_throttle(State0),
    case {State0#state.state, State#state.state} of
        {blocked, running} ->
            {[{set_options, #{idle_timeout => State#state.idle_timeout}},
              {active, true}], State};
        {_, running} ->
            {[{active, true}], State};
        _ ->
            {ok, State}
    end.

control_throttle(State = #state{state = CS, blocked_by = BlockedBy}) ->
    Conserve = not sets:is_empty(BlockedBy),
    case {CS, Conserve orelse credit_flow:blocked()} of
        {running,   true} -> blocking(State);
        {blocking, false} -> running(State);
        {blocked,  false} -> running(State);
        {_,            _} -> State
    end.

blocking(State) ->
    State#state{state = blocking}.

running(State = #state{state = blocked, heartbeat = Heartbeat}) ->
    rabbit_heartbeat:resume_monitor(Heartbeat),
    State#state{state = running};
running(State) ->
    State#state{state = running}.

%%----------------------------------------------------------------------------

ensure_stats_timer(State) ->
    rabbit_event:ensure_stats_timer(State, #state.stats_timer, emit_stats).

maybe_emit_stats(State) ->
    rabbit_event:if_enabled(State, #state.stats_timer,
                                fun() -> emit_stats(State) end).

emit_stats(State=#state{connection = C}) when C == none; C == undefined ->
    %% Avoid emitting stats on terminate when the connection has not yet been
    %% established, as this causes orphan entries on the stats database
    State1 = rabbit_event:reset_stats_timer(State, #state.stats_timer),
    State1;
emit_stats(State=#state{socket=Sock, state=RunningState, connection=Conn}) ->
    SockInfos = case rabbit_net:getstat(Sock,
            [recv_oct, recv_cnt, send_oct, send_cnt, send_pend]) of
        {ok,    SI} -> SI;
        {error,  _} -> []
    end,
    Infos = [{pid, Conn}, {state, RunningState}|SockInfos],
    rabbit_core_metrics:connection_stats(Conn, Infos),
    rabbit_event:notify(connection_stats, Infos),
    State1 = rabbit_event:reset_stats_timer(State, #state.stats_timer),
    State1.
