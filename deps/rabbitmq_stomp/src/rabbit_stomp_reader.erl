%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_stomp_reader).
-behaviour(gen_server2).

-export([start_link/3]).
-export([conserve_resources/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         code_change/3, terminate/2]).
-export([start_heartbeats/2]).
-export([info/2, close_connection/2]).
-export([ssl_login_name/2]).

-include("rabbit_stomp.hrl").
-include("rabbit_stomp_frame.hrl").
-include_lib("rabbit_common/include/logging.hrl").
-include_lib("kernel/include/logger.hrl").


-record(reader_state, {
    socket,
    proxy_socket,
    conn_name,
    parse_state,
    processor_state,
    state,
    blocked_by :: sets:set(rabbit_alarm:resource_alarm_source()),
    recv_outstanding,
    max_frame_size,
    current_frame_size,
    stats_timer,
    parent,
    connection,
    heartbeat_sup, heartbeat,
    %% heartbeat timeout value used, 0 means
    %% heartbeats are disabled
    timeout_sec,
    parser_config
}).

%%----------------------------------------------------------------------------

start_link(SupHelperPid, Ref, Configuration) ->
    Pid = proc_lib:spawn_link(?MODULE, init,
                              [[SupHelperPid, Ref, Configuration]]),
    {ok, Pid}.

info(Pid, InfoItems) ->
    case InfoItems -- ?INFO_ITEMS of
        [] ->
            gen_server2:call(Pid, {info, InfoItems});
        UnknownItems -> throw({bad_argument, UnknownItems})
    end.

close_connection(Pid, Reason) ->
    gen_server:cast(Pid, {close_connection, Reason}).


init([SupHelperPid, Ref, Configuration]) ->
    logger:set_process_metadata(#{domain => ?RMQLOG_DOMAIN_CONN ++ [stomp]}),
    process_flag(trap_exit, true),
    rabbit_access_control:set_max_heap_size_unauthenticated(rabbitmq_stomp),
    {ok, Sock} = rabbit_networking:handshake(Ref,
        application:get_env(rabbitmq_stomp, proxy_protocol, false)),
    RealSocket = rabbit_net:unwrap_socket(Sock),
    ProxySocket = rabbit_net:maybe_get_proxy_socket(Sock),

    case rabbit_net:connection_string(Sock, inbound) of
        {ok, ConnStr} ->
            ConnName = rabbit_data_coercion:to_binary(ConnStr),
            logger:update_process_metadata(#{connection => ConnName}),
            case rabbit_net:socket_ends(Sock, inbound) of
                {ok, {PeerHost, PeerPort, Host, Port}} ->
                    SSLLoginName = ssl_login_name(RealSocket, Configuration),
                    SendFun = mk_send_fun(RealSocket),
                    ProcInitArgs = {SendFun, SSLLoginName, ConnName,
                                    Host, Port, PeerHost, PeerPort},
                    ProcState = rabbit_stomp_processor:initial_state(
                                  Configuration, ProcInitArgs),

                    ?LOG_INFO("accepting STOMP connection ~tp (~ts)",
                        [self(), ConnName]),

                    ParserConfig = #stomp_parser_config{
                                      max_headers       = Configuration#stomp_configuration.max_headers,
                                      max_header_length = Configuration#stomp_configuration.max_header_length,
                                      max_body_length   = Configuration#stomp_configuration.max_body_length
                                     },
                    ParseState = rabbit_stomp_frame:initial_state(ParserConfig),
                    Alarms = register_resource_alarm(),

                    LoginTimeout = application:get_env(rabbitmq_stomp, login_timeout, 10_000),
                    MaxFrameSize = application:get_env(rabbitmq_stomp, max_frame_size, ?DEFAULT_MAX_FRAME_SIZE),
                    erlang:send_after(LoginTimeout, self(), login_timeout),

                    rabbit_networking:register_non_amqp_connection(self()),

                    gen_server2:enter_loop(?MODULE, [],
                      rabbit_event:init_stats_timer(
                        run_socket(control_throttle(
                          #reader_state{socket             = RealSocket,
                                        proxy_socket       = ProxySocket,
                                        conn_name          = ConnName,
                                        parse_state        = ParseState,
                                        parser_config      = ParserConfig,
                                        processor_state    = ProcState,
                                        heartbeat_sup      = SupHelperPid,
                                        heartbeat          = {none, none},
                                        max_frame_size     = MaxFrameSize,
                                        current_frame_size = 0,
                                        state              = running,
                                        blocked_by         = sets:from_list(Alarms, [{version, 2}]),
                                        recv_outstanding   = false})), #reader_state.stats_timer),
                      {backoff, 1000, 1000, 10000});
                {error, Reason} ->
                    rabbit_net:fast_close(RealSocket),
                    terminate({network_error, {socket_ends, Reason}}, undefined)
            end;
        {error, enotconn} ->
            rabbit_net:fast_close(RealSocket),
            terminate(shutdown, undefined);
        {error, Reason} ->
            rabbit_net:fast_close(RealSocket),
            terminate({network_error, Reason}, undefined)
    end.


handle_call({info, InfoItems}, _From, State) ->
    Infos = lists:map(
              fun(InfoItem) ->
                      {InfoItem, info_internal(InfoItem, State)}
              end,
              InfoItems),
    {reply, Infos, State};
handle_call(Msg, From, State) ->
    {stop, {stomp_unexpected_call, Msg, From}, State}.

handle_cast(QueueEvent = {queue_event, _, _}, State) ->
    ProcState = processor_state(State),
    case rabbit_stomp_processor:handle_queue_event(QueueEvent, ProcState) of
        {ok, NewProcState} ->
            {noreply, processor_state(NewProcState, State), hibernate};
        {error, Reason, NewProcState} ->
            {stop, {shutdown, Reason}, processor_state(NewProcState, State)}
    end;
handle_cast({force_event_refresh, Ref}, State) ->
    Infos = infos(?EVENT_KEYS, State),
    rabbit_event:notify(connection_created, Infos, Ref),
    {noreply, rabbit_event:init_stats_timer(State, #reader_state.stats_timer),
     hibernate};
handle_cast({close_connection, Reason}, State) ->
    {stop, {shutdown, {server_initiated_close, Reason}}, State};
handle_cast(client_timeout, State) ->
    {stop, {shutdown, client_heartbeat_timeout}, State};
handle_cast(Msg, State) ->
    {stop, {stomp_unexpected_cast, Msg}, State}.

handle_info({Tag, Sock, Data}, State=#reader_state{socket=Sock})
        when Tag =:= tcp; Tag =:= ssl ->
    case process_received_bytes(Data, State#reader_state{recv_outstanding = false}) of
      {ok, NewState} ->
          {noreply, ensure_stats_timer(run_socket(control_throttle(NewState))), hibernate};
      {stop, Reason, NewState} ->
          {stop, Reason, NewState}
    end;
handle_info({Tag, Sock}, State=#reader_state{socket=Sock})
        when Tag =:= tcp_closed; Tag =:= ssl_closed ->
    {stop, normal, State};
handle_info({Tag, Sock, Reason}, State=#reader_state{socket=Sock})
        when Tag =:= tcp_error; Tag =:= ssl_error ->
    {stop, {inet_error, Reason}, State};
handle_info(emit_stats, State) ->
    {noreply, emit_stats(State), hibernate};
handle_info({conserve_resources, Source, Conserve},
            #reader_state{blocked_by = BlockedBy0} = State) ->
    BlockedBy = case Conserve of
                    true ->
                        sets:add_element(Source, BlockedBy0);
                    false ->
                        sets:del_element(Source, BlockedBy0)
                end,
    NewState = State#reader_state{blocked_by = BlockedBy},
    {noreply, run_socket(control_throttle(NewState)), hibernate};
handle_info({bump_credit, Msg}, State) ->
    credit_flow:handle_bump_msg(Msg),
    {noreply, run_socket(control_throttle(State)), hibernate};

handle_info({{'DOWN', _QName}, _MRef, process, _Pid, _Reason} = Evt, State) ->
    ProcState = processor_state(State),
    {ok, NewProcState} = rabbit_stomp_processor:handle_down(Evt, ProcState),
    {noreply, processor_state(NewProcState, State), hibernate};

handle_info({'DOWN', _MRef, process, QPid, _Reason}, State) ->
    rabbit_amqqueue_common:notify_sent_queue_down(QPid),
    {noreply, State, hibernate};

%%----------------------------------------------------------------------------

handle_info(client_timeout, State) ->
    {stop, {shutdown, client_heartbeat_timeout}, State};

handle_info(credential_expired, State) ->
    ProcState = processor_state(State),
    NewProcState = rabbit_stomp_processor:send_credential_expired_error(ProcState),
    {stop, {shutdown, credential_expired}, processor_state(NewProcState, State)};

handle_info(login_timeout, State) ->
    ProcState = processor_state(State),
    case rabbit_stomp_processor:info(user, ProcState) of
        undefined ->
            {stop, {shutdown, login_timeout}, State};
        _ ->
            {noreply, State, hibernate}
    end;

%%----------------------------------------------------------------------------

handle_info({start_heartbeats, {0, 0}}, State) ->
    {noreply, State#reader_state{timeout_sec = {0, 0}}};

handle_info({start_heartbeats, {SendTimeout, ReceiveTimeout}},
            State = #reader_state{heartbeat_sup = SupPid, socket = Sock}) ->

    SendFun = fun() -> try rabbit_net:send(Sock, <<$\n>>) catch _:_ -> ok end end,
    Pid = self(),
    ReceiveFun = fun() -> gen_server2:cast(Pid, client_timeout) end,
    Heartbeat = rabbit_heartbeat:start(SupPid, Sock, SendTimeout,
                                       SendFun, ReceiveTimeout, ReceiveFun),
    {noreply, State#reader_state{heartbeat = Heartbeat,
                                 timeout_sec = {SendTimeout, ReceiveTimeout}}};


%%----------------------------------------------------------------------------
handle_info({shutdown, Reason}, State) ->
    {stop, {shutdown, {server_initiated_close, Reason}}, State};
handle_info({'EXIT', _From, Reason}, State) ->
    {stop, {connection_died, Reason}, State}.
%%----------------------------------------------------------------------------

process_received_bytes([], State) ->
    {ok, State};
%% Detect a TLS ClientHello (TLS record content type 22) sent to a non-TLS
%% listener and emit a user-friendly error instead of a confusing parse failure.
process_received_bytes(<<16#16, _/binary>>,
                       State = #reader_state{current_frame_size = 0,
                                             conn_name = ConnName}) ->
    ?LOG_ERROR("STOMP detected TLS ClientHello from ~ts: TLS-enabled client is "
               "connecting to a non-TLS STOMP listener",
               [ConnName]),
    {stop, normal, State};
process_received_bytes(Bytes,
                       State = #reader_state{
                         max_frame_size = MaxFrameSize,
                         current_frame_size = FrameLength,
                         processor_state  = ProcState,
                         parse_state      = ParseState}) ->
    EffectiveMaxFrameSize =
        case rabbit_stomp_processor:is_authenticated(ProcState) of
            true  -> MaxFrameSize;
            false -> min(MaxFrameSize, ?DEFAULT_MAX_FRAME_SIZE_UNAUTHENTICATED)
        end,
    case rabbit_stomp_frame:parse(Bytes, ParseState) of
        {more, ParseState1} ->
            FrameLength1 = FrameLength + byte_size(Bytes),
            case FrameLength1 > EffectiveMaxFrameSize of
                true ->
                    log_reason({network_error, {frame_too_big, {FrameLength1, EffectiveMaxFrameSize}}}, State),
                    {stop, normal, State};
                false ->
                    {ok, State#reader_state{parse_state = ParseState1,
                                            current_frame_size = FrameLength1}}
            end;
        {ok, Frame, Rest} ->
            FrameLength1 = FrameLength + byte_size(Bytes) - byte_size(Rest),
            case FrameLength1 > EffectiveMaxFrameSize of
                true ->
                    log_reason({network_error, {frame_too_big, {FrameLength1, EffectiveMaxFrameSize}}}, State),
                    {stop, normal, State};
                false ->
                    Process = fun() -> rabbit_stomp_processor:process_frame(Frame, ProcState) end,
                    case process_frame(Process, State) of
                        {ok, State1} ->
                            PS = rabbit_stomp_frame:initial_state(State#reader_state.parser_config),
                            NextState = (maybe_block(State1, Frame))#reader_state{
                                            current_frame_size = 0, parse_state = PS},
                            process_received_bytes(Rest, NextState);
                        Stop ->
                            Stop
                    end
            end;
        {error, Reason} ->
            %% The parser couldn't parse data. We log the reason right
            %% now and stop with the reason 'normal' instead of the
            %% actual parsing error, because the supervisor would log
            %% a crash report (which is not that useful) and handle
            %% recovery, but it's too slow.
            log_reason({network_error, Reason}, State),
            {stop, normal, State}
    end.

process_frame(Process, State) ->
    try Process() of
        {connected, ProcState, Timeouts, Continue} ->
            Connected = State#reader_state{processor_state = ProcState, timeout_sec = Timeouts},
            process_frame(fun() ->
                                  connection_created(Connected),
                                  Continue()
                          end, Connected);
        {ok, ProcState} ->
            {ok, processor_state(ProcState, State)};
        {stop, Reason, ProcState} ->
            {stop, Reason, processor_state(ProcState, State)}
    catch
        exit:{send_failed, Reason} when Reason =:= closed; Reason =:= einval ->
            {stop, normal, State};
        exit:{send_failed, Reason} ->
            {stop, Reason, State};
        Class:Reason:Stacktrace ->
            ?LOG_ERROR("STOMP frame processing failed on connection ~ts: ~p:~0tP ~0tP",
                       [State#reader_state.conn_name, Class, Reason, 10, Stacktrace, 10]),
            {stop, {shutdown, {frame_processing_failed, Class}}, State}
    end.

-spec conserve_resources(pid(),
                         rabbit_alarm:resource_alarm_source(),
                         rabbit_alarm:resource_alert()) -> ok.
conserve_resources(Pid, Source, {_, Conserve, _}) ->
    Pid ! {conserve_resources, Source, Conserve},
    ok.

register_resource_alarm() ->
    rabbit_alarm:register(self(), {?MODULE, conserve_resources, []}).


control_throttle(State = #reader_state{state = CS,
                                       blocked_by = BlockedBy,
                                       heartbeat = Heartbeat}) ->
    Conserve = not sets:is_empty(BlockedBy),
    case {CS, Conserve orelse credit_flow:blocked()} of
        {running,   true} -> State#reader_state{state = blocking};
        {blocking, false} -> rabbit_heartbeat:resume_monitor(Heartbeat),
                             State#reader_state{state = running};
        {blocked,  false} -> rabbit_heartbeat:resume_monitor(Heartbeat),
                             State#reader_state{state = running};
        {_,            _} -> State
    end.

maybe_block(State = #reader_state{state = blocking, heartbeat = Heartbeat},
            #stomp_frame{command = 'SEND'}) ->
    rabbit_heartbeat:pause_monitor(Heartbeat),
    State#reader_state{state = blocked};
maybe_block(State, _) ->
    State.

run_socket(State = #reader_state{state = blocked}) ->
    State;
run_socket(State = #reader_state{recv_outstanding = true}) ->
    State;
run_socket(State = #reader_state{socket = Sock}) ->
    _ = rabbit_net:setopts(Sock, [{active, once}]),
    State#reader_state{recv_outstanding = true}.


terminate(Reason, undefined) ->
    log_reason(Reason, undefined),
    {stop, Reason};
terminate(Reason, State = #reader_state{processor_state = ProcState}) ->
    maybe_emit_stats(State),
    rabbit_core_metrics:connection_closed(self()),
    Infos = infos([pid, node, name | ?OTHER_METRICS], State),
    rabbit_event:notify(connection_closed, Infos),
    rabbit_networking:unregister_non_amqp_connection(self()),
    log_reason(Reason, State),
    _ = rabbit_stomp_processor:flush_and_die(ProcState),
    {stop, Reason}.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.


log_reason({network_error, {ssl_upgrade_error, closed}, ConnName}, _State) ->
    ?LOG_ERROR("STOMP detected TLS upgrade error on ~ts: connection closed",
        [ConnName]);


log_reason({network_error,
            {ssl_upgrade_error,
             {tls_alert, "handshake failure"}}, ConnName}, _State) ->
    log_tls_alert(handshake_failure, ConnName);
log_reason({network_error,
            {ssl_upgrade_error,
             {tls_alert, "unknown ca"}}, ConnName}, _State) ->
    log_tls_alert(unknown_ca, ConnName);
log_reason({network_error,
            {ssl_upgrade_error,
             {tls_alert, {Err, _}}}, ConnName}, _State) ->
    log_tls_alert(Err, ConnName);
log_reason({network_error,
            {ssl_upgrade_error,
             {tls_alert, Alert}}, ConnName}, _State) ->
    log_tls_alert(Alert, ConnName);
log_reason({network_error, {ssl_upgrade_error, Reason}, ConnName}, _State) ->
    ?LOG_ERROR("STOMP detected TLS upgrade error on ~ts: ~tp",
        [ConnName, Reason]);

log_reason({network_error, Reason, ConnName}, _State) ->
    ?LOG_ERROR("STOMP detected network error on ~ts: ~tp",
        [ConnName, Reason]);

log_reason({network_error, Reason}, _State) ->
    ?LOG_ERROR("STOMP detected network error: ~tp", [Reason]);

log_reason({shutdown, client_heartbeat_timeout},
           #reader_state{ processor_state = ProcState }) ->
    AdapterName = rabbit_stomp_processor:adapter_name(ProcState),
    ?LOG_WARNING("STOMP detected missed client heartbeat(s) "
                                  "on connection ~ts, closing it", [AdapterName]);

log_reason({shutdown, credential_expired},
           #reader_state{conn_name = ConnName, processor_state = ProcState}) ->
    ?LOG_WARNING("closing STOMP connection ~tp (~ts) of user '~ts': "
                 "credential has expired",
                 [self(), ConnName,
                  rabbit_stomp_processor:info(user, ProcState)]);

log_reason({shutdown, {server_initiated_close, Reason}},
           #reader_state{conn_name = ConnName}) ->
    ?LOG_INFO("closing STOMP connection ~tp (~ts), reason: ~ts",
                               [self(), ConnName, Reason]);

log_reason(normal, #reader_state{conn_name  = ConnName}) ->
    ?LOG_INFO("closing STOMP connection ~tp (~ts)", [self(), ConnName]);

log_reason(shutdown, undefined) ->
    ?LOG_ERROR("closing STOMP connection that never completed connection handshake (negotiation)");

log_reason(Reason, #reader_state{processor_state = ProcState}) ->
    AdapterName = rabbit_stomp_processor:adapter_name(ProcState),
    ?LOG_WARNING("STOMP connection ~ts terminated"
                                  " with reason ~tp, closing it", [AdapterName, Reason]).

log_tls_alert(handshake_failure, ConnName) ->
    ?LOG_ERROR("STOMP detected TLS upgrade error on ~ts: handshake failure",
        [ConnName]);
log_tls_alert(unknown_ca, ConnName) ->
    ?LOG_ERROR("STOMP detected TLS certificate verification error on ~ts: alert 'unknown CA'",
        [ConnName]);
log_tls_alert(Alert, ConnName) ->
    ?LOG_ERROR("STOMP detected TLS upgrade error on ~ts: alert ~ts",
        [ConnName, Alert]).


%%----------------------------------------------------------------------------

mk_send_fun(RealSocket) ->
    fun(IoData) ->
            case rabbit_net:send(RealSocket, IoData) of
                ok ->
                    ok;
                {error, Reason} ->
                    exit({send_failed, Reason})
            end
    end.

ssl_login_name(_Sock, #stomp_configuration{ssl_cert_login = false}) ->
    none;
ssl_login_name(Sock, #stomp_configuration{ssl_cert_login = true}) ->
    case rabbit_net:peercert(Sock) of
        {ok, C}              -> case rabbit_ssl:peer_cert_auth_name(C) of
                                    unsafe    -> none;
                                    not_found -> none;
                                    Name      -> Name
                                end;
        {error, no_peercert} -> none;
        nossl                -> none
    end.

%%----------------------------------------------------------------------------

start_heartbeats(_,   {0,0}    ) -> ok;
start_heartbeats(Pid, Heartbeat) -> Pid ! {start_heartbeats, Heartbeat}.

maybe_emit_stats(State) ->
    rabbit_event:if_enabled(State, #reader_state.stats_timer,
                            fun() -> emit_stats(State) end).

emit_stats(State) ->
    [{_, Pid},
     {_, Recv_oct},
     {_, Send_oct},
     {_, Reductions}] = infos(?SIMPLE_METRICS, State),
    Infos = infos(?OTHER_METRICS, State),
    rabbit_core_metrics:connection_stats(Pid, Infos),
    rabbit_core_metrics:connection_stats(Pid, Recv_oct, Send_oct, Reductions),
    State1 = rabbit_event:reset_stats_timer(State, #reader_state.stats_timer),
    ensure_stats_timer(State1).

ensure_stats_timer(State = #reader_state{}) ->
    rabbit_event:ensure_stats_timer(State, #reader_state.stats_timer, emit_stats).

%%----------------------------------------------------------------------------

connection_created(State) ->
    rabbit_stomp_processor:connection_created(processor_state(State), infos(?EVENT_KEYS, State)).

processor_state(#reader_state{ processor_state = ProcState }) -> ProcState.
processor_state(ProcState, #reader_state{} = State) ->
    State#reader_state{ processor_state = ProcState}.

%%----------------------------------------------------------------------------

infos(Items, State) -> [{Item, info_internal(Item, State)} || Item <- Items].

info_internal(pid, _) -> self();
info_internal(SockStat, #reader_state{socket = Sock}) when SockStat =:= recv_oct;
                                                           SockStat =:= recv_cnt;
                                                           SockStat =:= send_oct;
                                                           SockStat =:= send_cnt;
                                                           SockStat =:= send_pend ->
    rabbit_net:getstat_or_zero(Sock, SockStat);
info_internal(state, State) -> info_internal(connection_state, State);
info_internal(garbage_collection, _State) ->
    rabbit_misc:get_gc_info(self());
info_internal(reductions, _State) ->
    {reductions, Reductions} = erlang:process_info(self(), reductions),
    Reductions;
info_internal(timeout, #reader_state{timeout_sec = {_, Receive}}) ->
    Receive;
info_internal(timeout, #reader_state{timeout_sec = undefined}) ->
    0;
info_internal(conn_name, #reader_state{conn_name = Val}) ->
    rabbit_data_coercion:to_binary(Val);
info_internal(name, #reader_state{conn_name = Val}) ->
    rabbit_data_coercion:to_binary(Val);
info_internal(connection, _) ->
    self();
info_internal(connection_state, #reader_state{state = Val}) ->
    Val;
info_internal(ssl, #reader_state{socket = Sock, proxy_socket = ProxySock}) ->
    rabbit_net:proxy_ssl_info(Sock, ProxySock) /= nossl;
info_internal(SSL, #reader_state{socket = Sock, proxy_socket = ProxySock})
  when SSL =:= ssl_protocol;
       SSL =:= ssl_key_exchange;
       SSL =:= ssl_cipher;
       SSL =:= ssl_hash ->
    rabbit_ssl:info(SSL, {Sock, ProxySock});
info_internal(Key, #reader_state{processor_state = ProcState}) ->
    rabbit_stomp_processor:info(Key, ProcState).
