%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_stomp_processor).

-compile({no_auto_import, [error/3]}).

-export([initial_state/2,
         process_frame/2,
         connection_created/2,
         flush_and_die/1,
         info/2,
         is_authenticated/1,
         send_credential_expired_error/1]).

-export([flush_pending_receipts/3,
         cancel_consumer/2,
         handle_down/2,
         handle_queue_event/2]).

-ifdef(TEST).
-export([check_dead_letter_exchange_access/4,
         check_subscription_binding_access/5,
         ensure_exchange_exists/3,
         check_user_id/2,
         collect_acks/3,
         pending_ack/3,
         record_transaction_settlements/1,
         unknown_delivery_tag/2]).
-endif.

-include_lib("kernel/include/logger.hrl").
-include("rabbit_stomp_frame.hrl").
-include("rabbit_stomp.hrl").
-include("rabbit_stomp_headers.hrl").
-include_lib("rabbit/include/amqqueue.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbit_common/include/rabbit_framing.hrl").

-import(rabbit_misc, [maps_put_truthy/3]).

-define(QUEUE, lqueue).
-define(MAX_PERMISSION_CACHE_SIZE, 12).
-define(DEFAULT_MAX_PREFETCH_COUNT, 4000).
-define(MAX_TRANSACTIONS, 16).
-define(MAX_TRANSACTION_ACTIONS, 1024).
-define(MAX_TRANSACTION_BODY_BYTES, 128 * 1024 * 1024).

-record(conn_info, {
         conn_name    :: binary(),
         host         :: inet:ip_address(),
         port         :: inet:port_number(),
         peer_host    :: inet:ip_address(),
         peer_port    :: inet:port_number(),
         connected_at :: integer()
        }).

-record(subscription, {dest_hdr, ack_mode, multi_ack, description, queue_name}).
-type session_id() :: string().
-type subscriptions() :: #{rabbit_types:ctag() => #subscription{}}.

-type frame_transformer() :: fun ((#stomp_frame{}) -> #stomp_frame{}).

-record(pending_ack, {
                      %% delivery identifier used by clients
                      %% to acknowledge and reject deliveries
                      delivery_tag :: non_neg_integer(),
                      %% consumer tag
                      tag :: rabbit_types:ctag(),
                      delivered_at :: integer(),
                      %% queue name
                      queue :: rabbit_amqqueue:name(),
                      %% message ID used by queue and message store implementations
                      msg_id :: rabbit_amqqueue:msg_id(),
                      multi_ack :: boolean()
                     }).

-record(cfg,
        {
         session_id                  :: none | session_id(),
         version                     :: none | string(),
         proto_ver                   :: undefined | atom(),
         default_login               :: undefined | binary(),
         default_passcode            :: undefined | binary(),
         ssl_login_name              :: none | binary(),
         force_default_creds         :: boolean(),
         implicit_connect            :: boolean(),
         frame_transformer           :: undefined | frame_transformer(),
         send_fun                    :: send_fun(),
         conn_info                   :: #conn_info{},
         trailing_lf                 :: boolean(),
         auth_mechanism              :: undefined | config | ssl | stomp_headers,
         auth_login                  :: undefined | binary(),
         vhost                       :: undefined | binary(),
         default_topic_exchange      :: binary(),
         default_nack_requeue = true :: boolean(),
         delivery_flow               :: flow | noflow,
         trace_state                 :: undefined | rabbit_trace:state(),
         msg_interceptor_ctx         :: undefined | map()
        }).

-record(state,
        {
         cfg               :: #cfg{},
         user              :: undefined | #user{},
         authz_ctx         :: undefined | map(),
         subscriptions     :: subscriptions(),
         pending_receipts  :: gb_trees:tree(integer(), binary()),
         route_state       :: sets:set(),
         reply_queues      :: #{binary() => binary()},
         confirmed         :: [[rabbit_confirms:mx()]],
         rejected          :: [[rabbit_confirms:mx()]],
         unconfirmed       :: rabbit_confirms:state(),
         %% a map of queue names to consumer tag lists
         queue_consumers   :: #{rabbit_amqqueue:name() => rabbit_types:ctag()},
         unacked_message_q :: ?QUEUE:?QUEUE(#pending_ack{}),
         queue_states      :: rabbit_queue_type:state(),
         deleted_queues = sets:new([{version, 2}]) :: sets:set(rabbit_amqqueue:name()),
         delivery_tag = 0  :: non_neg_integer(),
         msg_seq_no = 1    :: pos_integer(),
         publisher = false :: boolean()
        }).

-type process_frame_result() ::
        {ok, #state{}} |
        {stop, term(), #state{}}.

-export_type ([process_frame_result/0]).

-export([adapter_name/1]).

%%----------------------------------------------------------------------------
%% Public API
%%----------------------------------------------------------------------------
adapter_name(#state{cfg = #cfg{conn_info = #conn_info{conn_name = Name}}}) ->
    Name.

-spec initial_state(
  #stomp_configuration{},
  {SendFun, SSLLoginName, ConnName, Host, Port, PeerHost, PeerPort})
    -> #state{}
  when SendFun :: send_fun(),
       SSLLoginName :: none | binary(),
       ConnName :: binary(),
       Host :: inet:ip_address(),
       Port :: inet:port_number(),
       PeerHost :: inet:ip_address(),
       PeerPort :: inet:port_number().
initial_state(Configuration,
              {SendFun, SSLLoginName, ConnName,
               Host, Port, PeerHost, PeerPort}) ->
    Flow = case rabbit_misc:get_env(rabbit, mirroring_flow_control, true) of
               true   -> flow;
               false  -> noflow
           end,
    ConnInfo = #conn_info{conn_name    = ConnName,
                          host         = Host,
                          port         = Port,
                          peer_host    = PeerHost,
                          peer_port    = PeerPort,
                          connected_at = os:system_time(millisecond)},
    #state {
       cfg = #cfg{
                send_fun               = SendFun,
                ssl_login_name         = SSLLoginName,
                conn_info              = ConnInfo,
                session_id             = none,
                frame_transformer      = undefined,
                version                = none,
                trailing_lf            = application:get_env(rabbitmq_stomp, trailing_lf, true),
                default_topic_exchange = application:get_env(rabbitmq_stomp, default_topic_exchange, <<"amq.topic">>),
                default_nack_requeue   = application:get_env(rabbitmq_stomp, default_nack_requeue, true),
                implicit_connect       = Configuration#stomp_configuration.implicit_connect,
                default_login          = Configuration#stomp_configuration.default_login,
                default_passcode       = Configuration#stomp_configuration.default_passcode,
                force_default_creds    = Configuration#stomp_configuration.force_default_creds,
                delivery_flow          = Flow
               },
       subscriptions       = #{},
       queue_consumers     = #{},
       route_state         = routing_init_state(),
       reply_queues        = #{},
       msg_seq_no          = 1,
       unconfirmed         = rabbit_confirms:init(),
       confirmed           = [],
       unacked_message_q   = ?QUEUE:new(),
       rejected            = [],
       queue_states        = rabbit_queue_type:init(),
       pending_receipts    = gb_trees:empty()
      }.

connection_created(State, Infos) ->
    ok = rabbit_connection_tracking:connection_created(Infos),
    logger:update_process_metadata(
      #{connection => adapter_name(State),
        vhost => info(vhost, State),
        user => info(user, State)}).

-spec process_frame(#stomp_frame{}, #state{}) ->
          process_frame_result() | {connected, #state{}, {non_neg_integer(), non_neg_integer()}, fun(() -> process_frame_result())}.
process_frame(Frame = #stomp_frame{command = Command}, State) ->
    command({Command, Frame}, State).

-spec flush_and_die(#state{}) -> #state{}.
flush_and_die(State = #state{cfg = #cfg{proto_ver = undefined}}) ->
    State;
flush_and_die(State = #state{publisher = IsPublisher,
                             subscriptions = Subs,
                             queue_states = QStates,
                             cfg = #cfg{proto_ver = ProtoVer}}) ->
    case IsPublisher of
        true  -> rabbit_global_counters:publisher_deleted(ProtoVer);
        false -> ok
    end,
    maps:foreach(fun(_, _) -> rabbit_global_counters:consumer_deleted(ProtoVer) end, Subs),
    ok = rabbit_queue_type:close(QStates),
    State.

-spec info(Key, State) -> Result
              when
      Key :: atom(),
      State :: #state{},
      Result :: term(). %% TODO: somewhere these values are used to render things
                        %% to CLI and Management UI, what types do they support?
info(session_id, #state{cfg=#cfg{session_id = Val}}) ->
    Val;
info(version, #state{cfg = #cfg{version = Val}}) -> Val;
info(implicit_connect, #state{cfg = #cfg{implicit_connect = Val}}) -> Val;
info(auth_login, #state{cfg = #cfg{auth_login = Val}}) -> Val;
info(auth_mechanism, #state{cfg = #cfg{auth_mechanism = Val}}) -> Val;
info(peer_addr, #state{cfg = #cfg{conn_info = #conn_info{peer_host = Val}}}) -> Val;
info(host, #state{cfg = #cfg{conn_info = #conn_info{host = Val}}}) -> Val;
info(port, #state{cfg = #cfg{conn_info = #conn_info{port = Val}}}) -> Val;
info(peer_host, #state{cfg = #cfg{conn_info = #conn_info{peer_host = Val}}}) -> Val;
info(peer_port, #state{cfg = #cfg{conn_info = #conn_info{peer_port = Val}}}) -> Val;
info(connected_at, #state{cfg = #cfg{conn_info = #conn_info{connected_at = Val}}}) -> Val;
info(protocol, #state{cfg = #cfg{version = Version}}) ->
    VersionTuple = case Version of
                       "1.0" -> {1, 0};
                       "1.1" -> {1, 1};
                       "1.2" -> {1, 2};
                       _ -> none
                   end,
    {'STOMP', VersionTuple};
info(vhost, #state{cfg = #cfg{vhost = Val}}) -> Val;
info(node, _) -> node();
info(user, #state{user = undefined}) -> undefined;
info(user, #state{user = #user{username = Username}}) -> Username;
info(channels, _) -> 1;
info(channel_max, _) -> 1;
info(frame_max, _) -> 0;
info(client_properties, _) ->
    [{<<"product">>, longstr, <<"STOMP client">>}];
info(user_who_performed_action, S) -> info(user, S);
info(Other, _) -> throw({bad_argument, Other}).

is_authenticated(#state{user = undefined}) -> false;
is_authenticated(#state{}) -> true.

-spec send_credential_expired_error(#state{}) -> #state{}.
send_credential_expired_error(State) ->
    send_error("Credential expired",
               "The credential used to authenticate this connection has expired",
               State).


%%----------------------------------------------------------------------------
%% Private Parts (Including callbacks)
%%----------------------------------------------------------------------------

maybe_start_credential_expiry_timer(User) ->
    case rabbit_access_control:expiry_timestamp(User) of
        never ->
            ok;
        Ts when is_integer(Ts) ->
            Time = (Ts - os:system_time(second)) * 1000,
            _ = erlang:send_after(max(Time, 0), self(), credential_expired),
            ok
    end.

command({'STOMP', Frame}, State) ->
    process_connect(no_implicit, Frame, State);

command({'CONNECT', Frame}, State) ->
    process_connect(no_implicit, Frame, State);

command(Request, State = #state{user = undefined,
                                cfg = #cfg{
                                         implicit_connect = true}}) ->

    case process_connect({implicit, Request}, #stomp_frame{headers = #{}}, State) of
        {ok, State1 = #state{user = undefined}} ->
            {stop, normal, State1};
        Res -> Res
    end;

command(_Request, State = #state{user = undefined,
                                 cfg = #cfg{
                                          implicit_connect = false}}) ->
    {ok, send_error("Illegal command",
                    "You must log in using CONNECT first",
                    State)};

command({Command, Frame}, State = #state{cfg = #cfg{frame_transformer = FT}})
  when is_function(FT) ->
    Frame1 = FT(Frame),
    process_request(
      fun(StateN) ->
              case validate_frame(Command, Frame1, StateN) of
                  R = {error, _, _, _} -> R;
                  _                    -> handle_frame(Command, Frame1, StateN)
              end
      end,
      fun(StateM) -> ensure_receipt(Frame1, StateM) end,
      State).

handle_consuming_queue_down_or_eol(QName,
                                   State = #state{queue_consumers = QCons}) ->
    ConsumerTags = case maps:find(QName, QCons) of
                       error       -> gb_sets:new();
                       {ok, CTags} -> CTags
                   end,
    gb_sets:fold(
      fun (CTag, StateN) ->
              {ok, S} = cancel_consumer(CTag, StateN),
              S
      end, State#state{queue_consumers = maps:remove(QName, QCons)}, ConsumerTags).

cancel_consumer(CTag, State) ->
    process_request(
      fun(StateN) -> server_cancel_consumer(CTag, StateN) end,
      State).

process_request(ProcessFun, State) ->
    process_request(ProcessFun, fun (StateM) -> StateM end, State).


process_request(ProcessFun, SuccessFun, State) ->
    Res = try ProcessFun(State) of
              Result -> Result
          catch
              error:{shutdown, {server_initiated_close, ReplyCode, Explanation}}:_ ->
                  amqp_death(ReplyCode, Explanation, State);
              exit:{amqp_error, Name, Msg, _} ->
                  amqp_death(Name, Msg, State);
              Class:Reason ->
                  priv_error("Processing error", "Processing error",
                             {Class, Reason}, State)
          end,
    case Res of
        {connected, _, _, _} ->
            Res;
        {ok, Frame, NewState} ->
            _ = case Frame of
                    none -> ok;
                    _    -> send_frame(Frame, NewState)
                end,
            {ok, SuccessFun(NewState)};
        {ok, NewState} ->
            {ok, SuccessFun(NewState)};
        {error, Message, Detail, NewState} ->
            {ok, send_error(Message, Detail, NewState)};
        {stop, error_close, NewState} ->
            {stop, normal, NewState};
        {stop, normal, NewState} ->
            {stop, normal, SuccessFun(NewState)};
        {stop, R, NewState} ->
            {stop, R, NewState}
    end.

process_connect(Implicit, Frame,
                State = #state{user = undefined,
                               cfg  = Config = #cfg{
                                                  conn_info      = ConnInfo,
                                                  ssl_login_name = SSLLoginName}}) ->
    PeerIp = ConnInfo#conn_info.peer_host,
    process_request(
      fun(StateN) ->
              maybe
                  ok ?= check_node_connection_limit(),
                  {ok, Version} ?= negotiate_version(Frame),
                  ProtoVer = stomp_proto_ver(Version),
                  FT = frame_transformer(Version),
                  Frame1 = FT(Frame),
                  {Auth, {Username, _}} = Creds = creds(Frame1, SSLLoginName, Config),
                  ok ?= check_creds(Creds, PeerIp),
                  {ok, DefaultVHost} = application:get_env(rabbitmq_stomp, default_vhost),
                  VHost = login_header(Frame1, ?HEADER_HOST, DefaultVHost),
                  {ok, Heartbeat} ?= parse_heartbeat(
                                       login_header(Frame1, ?HEADER_HEART_BEAT, <<"0,0">>)),
                  StateN1 = StateN#state{cfg = Config#cfg{vhost = VHost,
                                                          proto_ver = ProtoVer,
                                                          frame_transformer = FT,
                                                          auth_mechanism = Auth,
                                                          auth_login = Username}},
                  {Username, AuthProps} = auth_props_for_creds(Creds, StateN1),
                  {ok, User} ?= rabbit_access_control:check_user_login(Username, AuthProps),
                  #user{username = AuthUsername} = User,
                  ok ?= check_vhost_exists(VHost, AuthUsername, PeerIp),
                  {ok, AuthzCtx} ?= check_vhost_access(VHost, User, PeerIp),
                  ok ?= check_vhost_connection_limit(VHost),
                  ok ?= check_user_connection_limit(AuthUsername),
                  ok ?= check_user_loopback(AuthUsername, PeerIp),
                  rabbit_core_metrics:auth_attempt_succeeded(PeerIp, AuthUsername, stomp),
                  ok = register_connection(),
                  TraceState = rabbit_trace:init(VHost),
                  MsgIcptCtx = #{protocol => stomp,
                                 vhost => VHost,
                                 username => AuthUsername,
                                 connection_name => ConnInfo#conn_info.conn_name},
                  SessionId = rabbit_guid:string(rabbit_guid:gen_secure(), "session"),
                  {SendTimeout, ReceiveTimeout} = ensure_heartbeats(Heartbeat),
                  ok = maybe_start_credential_expiry_timer(User),

                  Headers0 = #{?HEADER_SESSION => list_to_binary(SessionId),
                               ?HEADER_HEART_BEAT =>
                                   <<(integer_to_binary(SendTimeout))/binary, $,,
                                     (integer_to_binary(ReceiveTimeout))/binary>>,
                               ?HEADER_VERSION => list_to_binary(Version)},
                  Headers = case application:get_env(rabbitmq_stomp, hide_server_info, false) of
                                true  -> Headers0;
                                false -> Headers0#{?HEADER_SERVER => iolist_to_binary(server_header())}
                            end,

                  rabbit_access_control:clear_max_heap_size(),

                  Connected = StateN1#state{cfg = StateN1#state.cfg#cfg{
                                                     session_id = SessionId, version = Version,
                                                     trace_state = TraceState, msg_interceptor_ctx = MsgIcptCtx},
                                            user = User, authz_ctx = AuthzCtx},
                  Continue = case Implicit of
                                 no_implicit ->
                                     fun() -> {ok, send_frame("CONNECTED", Headers, [], Connected)} end;
                                 {implicit, Request} ->
                                     fun() -> command(Request, Connected) end
                             end,
                  {connected, Connected, {SendTimeout div 1000, ReceiveTimeout div 1000}, Continue}
              else
                  {error, no_common_version} ->
                      error("Version mismatch",
                            "Supported versions are ~ts~n",
                            [string:join(?SUPPORTED_VERSIONS, ",")],
                            StateN);
                  {error, not_allowed, EUsername, EVHost} ->
                      ?LOG_WARNING("STOMP login failed for user '~ts': "
                                   "virtual host '~ts' access not allowed",
                                   [EUsername, EVHost]),
                      error("Bad CONNECT",
                            "Virtual host '~ts' access denied",
                            [EVHost], State);
                  {refused, Username1, _Msg, _Args} ->
                      ?LOG_WARNING("STOMP login failed for user '~ts': "
                                   "authentication failed", [Username1]),
                      error("Bad CONNECT",
                            "Access refused for user '~ts'",
                            [Username1], State);
                  {error, missing_credentials} ->
                      ?LOG_WARNING("STOMP login failed: no login or passcode provided"),
                      error("Bad CONNECT", "No login or passcode provided", State);
                  {error, not_loopback, EUsername} ->
                      ?LOG_WARNING("STOMP login failed for user '~ts': "
                                   "this user's access is restricted to localhost",
                                   [EUsername]),
                      error("Bad CONNECT", "non-loopback access denied", State);
                  {error, quota_exceeded} ->
                      error("Bad CONNECT",
                            "Connection refused: vhost connection limit reached",
                            State);
                  {error, user_quota_exceeded} ->
                      error("Bad CONNECT",
                            "Connection refused: user connection limit reached",
                            State);
                  {error, node_connection_limit_exceeded} ->
                      error("Bad CONNECT",
                            "Connection refused: node connection limit reached",
                            State);
                  {error, invalid_heartbeat} ->
                      error("Bad CONNECT", "Invalid heart-beat header", State)
              end
      end,
      State).

stomp_proto_ver("1.0") -> ?STOMP_PROTO_V1_0;
stomp_proto_ver("1.1") -> ?STOMP_PROTO_V1_1;
stomp_proto_ver("1.2") -> ?STOMP_PROTO_V1_2.

creds(_, _, #cfg{default_login       = DefLogin,
                 default_passcode    = DefPasscode,
                 force_default_creds = true}) ->
    {config, {default_cred(DefLogin), default_cred(DefPasscode)}};
creds(Frame, SSLLoginName,
      #cfg{default_login    = DefLogin,
           default_passcode = DefPasscode}) ->
    PasswordCreds = {login_header(Frame, ?HEADER_LOGIN,    DefLogin),
                     login_header(Frame, ?HEADER_PASSCODE, DefPasscode)},
    case {rabbit_stomp_frame:header(Frame, ?HEADER_LOGIN), SSLLoginName} of
        {not_found, none}    -> {config, PasswordCreds};
        {not_found, SSLName} -> {ssl, {SSLName, none}};
        _                    -> {stomp_headers, PasswordCreds}
    end.

%% A missing login or passcode is not a passwordless login, so the
%% authentication backends must not see it.
check_creds({_, {Username, Passcode}}, PeerIp)
  when Username =:= undefined; Passcode =:= undefined ->
    MetricUsername = case Username of
                         undefined -> <<>>;
                         _         -> Username
                     end,
    rabbit_core_metrics:auth_attempt_failed(PeerIp, MetricUsername, stomp),
    {error, missing_credentials};
check_creds(_, _) ->
    ok.

default_cred(undefined) -> undefined;
default_cred(Value) -> iolist_to_binary(Value).

auth_props_for_creds(Creds, #state{cfg = #cfg{
                                            vhost = VHost}}) ->
    case Creds of
        {ssl, {Username0, none}}-> {Username0, []};
        {_, {Username0, Password}} -> {Username0, [{password, Password},
                                                   {vhost, VHost}]}
    end.

login_header(Frame, Key, Default) when is_list(Default) ->
    login_header(Frame, Key, list_to_binary(Default));
login_header(Frame, Key, Default) ->
    rabbit_stomp_frame:header(Frame, Key, Default).

%%----------------------------------------------------------------------------
%% Frame Transformation
%%----------------------------------------------------------------------------

frame_transformer("1.0") -> fun rabbit_stomp_util:trim_headers/1;
frame_transformer(_) -> fun(Frame) -> Frame end.

%%----------------------------------------------------------------------------
%% Frame Validation
%%----------------------------------------------------------------------------

report_missing_id_header(State) ->
    error("Missing Header",
          "Header 'id' is required for durable subscriptions", State).

validate_frame('SUBSCRIBE', Frame, State) ->
    case rabbit_stomp_util:consumer_tag(Frame) of
        {error, invalid_prefix} ->
            error("Invalid id",
                  "SUBSCRIBE 'id' may not start with ~ts~n",
                  [?TEMP_QUEUE_ID_PREFIX],
                  State);
        _ ->
            validate_subscription_queue_name(Frame, State)
    end;
validate_frame('UNSUBSCRIBE', Frame, State) ->
    validate_durable_id(Frame, State);
validate_frame(_Command, _Frame, State) ->
    ok(State).

validate_subscription_queue_name(Frame, State) ->
    EmptyName = case rabbit_stomp_frame:header(Frame, ?HEADER_X_QUEUE_NAME) of
                    {ok, Name} -> string:trim(rabbit_stomp_util:strip_cr_lf(Name)) =:= <<>>;
                    not_found  -> false
                end,
    case EmptyName andalso rabbit_stomp_util:has_durable_header(Frame) of
        true ->
            error("Invalid x-queue-name",
                  "Header 'x-queue-name' may not be empty for durable subscriptions",
                  State);
        false ->
            validate_durable_id(Frame, State)
    end.

validate_durable_id(Frame, State) ->
    case rabbit_stomp_util:has_durable_header(Frame) andalso
         rabbit_stomp_frame:header(Frame, ?HEADER_ID) =:= not_found of
        true  -> report_missing_id_header(State);
        false -> ok(State)
    end.

%%----------------------------------------------------------------------------
%% Frame handlers
%%----------------------------------------------------------------------------

handle_frame('DISCONNECT', _Frame, State) ->
    {stop, normal, State};

handle_frame('SUBSCRIBE', Frame, State) ->
    with_destination('SUBSCRIBE', Frame, State, fun do_subscribe/4);

handle_frame('UNSUBSCRIBE', Frame, State) ->
    ConsumerTag = rabbit_stomp_util:consumer_tag(Frame),
    cancel_subscription(ConsumerTag, Frame, State);

handle_frame('SEND', Frame, State) ->
    check_expiration_header(Frame),
    maybe_with_transaction(
      Frame,
      fun(State0) ->
              ensure_no_headers(?HEADERS_NOT_ON_SEND, 'SEND', Frame, State0,
                                fun (_Command, Frame1, State1) ->
                                        with_destination('SEND', Frame1, State1, fun do_send/4)
                                end)
      end, State);

handle_frame('ACK', Frame, State) ->
    maybe_with_transaction(
      Frame,
      fun(State0) ->
              ack_action('ACK', Frame, State0, fun handle_ack/3)
      end,
      State);

handle_frame('NACK', Frame, State) ->
    maybe_with_transaction(
      Frame,
      fun(State0) ->
              ack_action('NACK', Frame, State0, fun handle_nack/3)
      end,
      State);

handle_frame('BEGIN', Frame, State) ->
    transactional_action(Frame, 'BEGIN', fun begin_transaction/2, State);

handle_frame('COMMIT', Frame, State) ->
    transactional_action(Frame, 'COMMIT', fun commit_transaction/2, State);

handle_frame('ABORT', Frame, State) ->
    transactional_action(Frame, 'ABORT', fun abort_transaction/2, State);

handle_frame(Command, _Frame, State) ->
    error("Bad command",
          "Could not interpret command \"~ts\"~n",
          [Command],
          State).

%%----------------------------------------------------------------------------
%% Internal helpers for processing frames callbacks
%%----------------------------------------------------------------------------

ack_action(Command, Frame,
           State = #state{cfg = #cfg{
                                   version              = Version,
                                   session_id           = SessionId,
                                   default_nack_requeue = DefaultNackRequeue}}, Fun) ->
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    case rabbit_stomp_frame:header(Frame, AckHeader) of
        {ok, AckValue} ->
            %% SessionId is bound above: this also rejects an ack/message-id
            %% token that wasn't issued for this connection, e.g. one sent
            %% by a publisher via a message header.
            case rabbit_stomp_util:parse_message_id(AckValue) of
                {ok, {ConsumerTag, SessionId, DeliveryTag}} ->
                    %% Settle using state's `unacked_message_q` and the `#pending_ack` records.
                    %% This handles two problematic scenarios: a delivery that outlived its
                    %% subscription and the original ack mode for the race condition case where
                    %% a recently cancelled subscription is immediately recreated with the same subscription ID.
                    Requeue = rabbit_stomp_frame:boolean_header(Frame, <<"requeue">>, DefaultNackRequeue),
                    case Fun({ConsumerTag, DeliveryTag}, Requeue, State) of
                        {error, _, _, _} = Err -> Err;
                        State1 -> ok(State1)
                    end;
                _ ->
                    error("Invalid header",
                          "~tp must include a valid ~tp header~n",
                          [Command, AckHeader],
                          State)
            end;
        not_found ->
            error("Missing header",
                  "~tp must include the ~tp header~n",
                  [Command, AckHeader],
                  State)
    end.

%%----------------------------------------------------------------------------
%% Internal helpers for processing frames callbacks
%%----------------------------------------------------------------------------

server_cancel_consumer(ConsumerTag, State = #state{subscriptions = Subs}) ->
    case maps:find(ConsumerTag, Subs) of
        error ->
            error("Server cancelled unknown subscription",
                  "Consumer tag ~tp is not associated with a subscription.~n",
                  [ConsumerTag],
                  State);
        {ok, Subscription = #subscription{description = Description}} ->
            Id = case rabbit_stomp_util:tag_to_id(ConsumerTag) of
                     {ok,    {_, Id1}} -> Id1;
                     {error, {_, Id1}} -> <<"Unknown[", Id1/binary, "]">>
                 end,
            _ = send_error_frame("Server cancelled subscription",
                                 [{?HEADER_SUBSCRIPTION, Id}],
                                 "The server has canceled a subscription.~n"
                                 "No more messages will be delivered for ~tp.~n",
                                 [Description],
                                 State),
            tidy_canceled_subscription(ConsumerTag, Subscription,
                                       undefined, State)
    end.

cancel_subscription({error, invalid_prefix}, _Frame, State) ->
    error("Invalid id",
          "UNSUBSCRIBE 'id' may not start with ~ts~n",
          [?TEMP_QUEUE_ID_PREFIX],
          State);

cancel_subscription({error, _}, _Frame, State) ->
    error("Missing destination or id",
          "UNSUBSCRIBE must include a 'destination' or 'id' header",
          State);

cancel_subscription({ok, ConsumerTag, Description}, Frame,
                    State = #state{subscriptions = Subs,
                                        user = #user{username = Username},
                                        queue_states  = QueueStates0}) ->
    case maps:find(ConsumerTag, Subs) of
        error ->
            error("No subscription found",
                  "UNSUBSCRIBE must refer to an existing subscription.~n"
                  "Subscription to ~0tP not found.~n",
                  [Description, 10],
                  State);
        {ok, Subscription = #subscription{queue_name = Queue}} ->

            case rabbit_misc:with_exit_handler(
                   fun () -> {error, not_found} end,
                   fun () ->
                           %% default NoWait is false, so was the basic.cancel here
                           %% however there is no cancel.ok in the STOMP world
                           %% so OkMsg is undefined
                           rabbit_amqqueue:with_or_die(
                             Queue,
                             fun(Q1) ->
                                     rabbit_queue_type:cancel(
                                       Q1,
                                       #{consumer_tag => ConsumerTag,
                                         ok_msg => undefined,
                                         user => Username},
                                       QueueStates0)
                             end)
                   end) of
                {ok, QueueStates} ->
                    {ok, _, NewState} = tidy_canceled_subscription(ConsumerTag, Subscription,
                                                                   Frame, State#state{queue_states = QueueStates}),
                    {ok, NewState};
                {error, not_found} ->
                    {ok, _, NewState} = tidy_canceled_subscription(ConsumerTag, Subscription,
                                                                   Frame, State),
                    {ok, NewState}
            end
    end.

%% Server-initiated cancelations will pass an undefined instead of a
%% STOMP frame. In this case we know that the queue was deleted and
%% thus we don't have to clean it up.
tidy_canceled_subscription(ConsumerTag, Subscription,
                           undefined, State) ->
    tidy_canceled_subscription_state(ConsumerTag, Subscription, State);

%% Client-initiated cancelations will pass an actual frame

tidy_canceled_subscription(ConsumerTag,
                           Subscription = #subscription{dest_hdr = DestHdr,
                                                        queue_name = QRes},
                           Frame, State0) ->
    {ok, State1} = tidy_canceled_subscription_state(ConsumerTag, Subscription, State0),
    {ok, Dest} = parse_endpoint(DestHdr),
    maybe_delete_durable_sub_queue(Dest, QRes, Frame, State1).

tidy_canceled_subscription_state(ConsumerTag,
                                 _Subscription = #subscription{queue_name = QName},
                                 State = #state{subscriptions = Subs,
                                                queue_consumers = QCons,
                                                cfg = #cfg{proto_ver = ProtoVer}}) ->
    rabbit_global_counters:consumer_deleted(ProtoVer),
    Subs1 = maps:remove(ConsumerTag, Subs),
    QCons1 =
        case maps:find(QName, QCons) of
            error       -> QCons;
            {ok, CTags} -> CTags1 = gb_sets:delete(ConsumerTag, CTags),
                           case gb_sets:is_empty(CTags1) of
                               true  -> maps:remove(QName, QCons);
                               false -> maps:put(QName, CTags1, QCons)
                           end
        end,
    {ok, State#state{subscriptions = Subs1,
                          queue_consumers = QCons1}}.

%% Take the queue from the subscription, never from the UNSUBSCRIBE frame.
maybe_delete_durable_sub_queue({topic, _Name}, QRes, Frame, State) ->
    case rabbit_stomp_util:has_durable_header(Frame) of
        true ->
            delete_durable_sub_queue(QRes, State);
        false ->
            ok(State)
    end;
maybe_delete_durable_sub_queue(_Destination, _QRes, _Frame, State) ->
    ok(State).

%% Matches the check performed during a queue deletion.
%%
%% This module never invalidates the permission cache, therefore here the cache
%% is intentionally bypassed.
-spec delete_durable_sub_queue(rabbit_amqqueue:name(), #state{}) ->
          {ok, none, #state{}}.
delete_durable_sub_queue(QRes, State = #state{user = #user{username = Username} = User,
                                              authz_ctx = AuthzCtx,
                                              queue_states = QStates0,
                                              deleted_queues = Deleted}) ->
    ok = rabbit_access_control:check_resource_access(
           User, QRes, configure, AuthzCtx),
    {ok, _} = rabbit_amqqueue:delete_with(QRes, self(), false, false,
                                          Username, true),
    case rabbit_queue_type:module(QRes, QStates0) of
        {ok, Mod} ->
            {ConfirmMXs, UC} = rabbit_confirms:remove_queue(QRes, State#state.unconfirmed),
            _ = erase_queue_stats(QRes),
            State1 = record_confirms(ConfirmMXs, State#state{unconfirmed = UC}),
            ok(send_confirms_and_nacks(
                 State1#state{queue_states = rabbit_queue_type:remove(QRes, QStates0),
                              deleted_queues = mark_deleted(Mod, QRes, Deleted)}));
        {error, not_found} ->
            ok(State)
    end.

%% A quorum queue's `eol`, if any, is sent before the delete reply, so it is
%% already in the mailbox. A classic queue's `DOWN` and a stream's `eol` can
%% arrive after a queue with the same name is redeclared.
mark_deleted(rabbit_quorum_queue, QRes, Deleted) ->
    receive
        {'$gen_cast', {queue_event, QRes, {_, {machine, eol}}}} -> Deleted
    after 0 -> Deleted
    end;
mark_deleted(_Mod, QRes, Deleted) ->
    sets:add_element(QRes, Deleted).

with_destination(Command, Frame, State, Fun) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_DESTINATION) of
        {ok, DestHdr} ->
            case parse_endpoint(DestHdr) of
                {ok, Destination} ->
                    case Fun(Destination, DestHdr, Frame, State) of
                        {error, invalid_endpoint} ->
                            error("Invalid destination",
                                  "'~ts' is not a valid destination for '~ts'~n",
                                  [DestHdr, Command],
                                  State);
                        {error, {invalid_destination, Msg}} ->
                            error("Invalid destination",
                                  "~ts",
                                  [Msg],
                                  State);
                        {error, Reason} ->
                            throw(Reason);
                        Result ->
                            Result
                    end;
                {error, {invalid_destination, Type, Content}} ->
                    error("Invalid destination",
                          "'~ts' is not a valid ~tp destination~n",
                          [Content, Type],
                          State);
                {error, {unknown_destination, Content}} ->
                    error("Unknown destination",
                          "'~ts' is not a valid destination.~n"
                          "Valid destination types are: ~ts.~n",
                          [Content,
                           lists:join(<<", ">>, ?ALL_DEST_PREFIXES)], State)
            end;
        not_found ->
            error("Missing destination",
                  "~tp must include a 'destination' header~n",
                  [Command],
                  State)
    end.

ensure_no_headers([Hdr | Hdrs], Command, Frame, State, Fun) -> %
    case rabbit_stomp_frame:header(Frame, Hdr) of
        {ok, _} ->
            error("Invalid header",
                  "'~ts' is not allowed on '~ts'.~n",
                  [Hdr, Command],
                  State);
        not_found ->
            ensure_no_headers(Hdrs, Command, Frame, State, Fun)
    end;
ensure_no_headers([], Command, Frame, State, Fun) ->
    Fun(Command, Frame, State).

server_header() ->
    {ok, Product} = application:get_key(rabbit, description),
    {ok, Version} = application:get_key(rabbit, vsn),
    rabbit_misc:format("~ts/~ts", [Product, Version]).

do_subscribe(Destination, DestHdr, Frame, State0) ->
    check_subscription_access(Destination, State0),

    {ok, {_Global, DefaultPrefetch}} = application:get_env(rabbit, default_consumer_prefetch),
    MaxPrefetch = application:get_env(rabbitmq_stomp, max_prefetch_count,
                                      ?DEFAULT_MAX_PREFETCH_COUNT),
    case rabbit_stomp_frame:integer_header(Frame, ?HEADER_PREFETCH_COUNT) of
        {ok, Prefetch} when Prefetch > MaxPrefetch ->
            error("Invalid header",
                  "~ts must not exceed ~b, got ~b",
                  [?HEADER_PREFETCH_COUNT, MaxPrefetch, Prefetch],
                  State0);
        {ok, Prefetch} ->
            do_subscribe(Destination, DestHdr, Frame, Prefetch, State0);
        not_found ->
            do_subscribe(Destination, DestHdr, Frame, DefaultPrefetch, State0)
    end.

do_subscribe(Destination, DestHdr, Frame, Prefetch,
             State0 = #state{subscriptions = Subs,
                             cfg = #cfg{default_topic_exchange = DfltTopicEx},
                             queue_consumers = QCons}) ->
    %% io:format("Prefetch: ~p~n", [Prefetch]),
    {AckMode, IsMulti} = rabbit_stomp_util:ack_mode(Frame),
    Arguments = subscribe_arguments(Frame),
    {ok, ConsumerTag, Description} = rabbit_stomp_util:consumer_tag(Frame),
    case maps:is_key(ConsumerTag, Subs) of
        true ->
            Message = "Duplicated subscription identifier",
            Detail = "A subscription identified by '~ts' already exists.",
            _ = error(Message, Detail, [ConsumerTag], State0),
            _ = send_error(Message, Detail, [ConsumerTag], State0),
            {stop, error_close, State0};
        false ->
            case ensure_endpoint(source, Destination, Frame, State0) of
                {ok, QueueName, State, Created} ->
                    ExchangeAndKey = parse_routing(Destination, DfltTopicEx),
                    Added = try
                                ensure_binding(QueueName, ExchangeAndKey, State)
                            catch Class0:Reason0:Stacktrace0 ->
                                    ok = maybe_delete_new_queue(Created, QueueName, State),
                                    erlang:raise(Class0, Reason0, Stacktrace0)
                            end,
                    State1 =
                        try
                            {ok, State2} =
                                consume_queue(QueueName, #{no_ack => (AckMode == auto),
                                                           mode => {simple_prefetch, Prefetch},
                                                           consumer_tag => ConsumerTag,
                                                           exclusive_consume => false,
                                                           args => Arguments},
                                              State),
                            State2
                        catch Class:Reason:Stacktrace ->
                                ok = remove_added_binding(Added, State),
                                ok = maybe_delete_new_queue(Created, QueueName, State),
                                erlang:raise(Class, Reason, Stacktrace)
                        end,
                    CTags1 = case maps:find(QueueName, QCons) of
                                 {ok, CTags} -> gb_sets:insert(ConsumerTag, CTags);
                                 error -> gb_sets:singleton(ConsumerTag)
                             end,
                    QCons1 = maps:put(QueueName, CTags1, QCons),
                    ok(State1#state{subscriptions = maps:put(
                                                           ConsumerTag,
                                                           #subscription{dest_hdr    = DestHdr,
                                                                         ack_mode    = AckMode,
                                                                         multi_ack   = IsMulti,
                                                                         description = Description,
                                                                         queue_name  = QueueName},
                                                           Subs),
                                         queue_consumers = QCons1});
                {error, _} = Err ->
                    Err
            end
    end.

maybe_delete_new_queue(new, QRes, #state{user = #user{username = Username}}) ->
    _ = try
            rabbit_amqqueue:delete_with(QRes, self(), true, false, Username, true)
        catch _:_ -> ok
        end,
    ok;
maybe_delete_new_queue(_Created, _QRes, _State) ->
    ok.

subscribe_arguments(Frame) ->
    subscribe_arguments([?HEADER_X_STREAM_OFFSET,
                         ?HEADER_X_STREAM_FILTER,
                         ?HEADER_X_STREAM_MATCH_UNFILTERED,
                         ?HEADER_X_PRIORITY], Frame, []).

subscribe_arguments([], _Frame , Acc) ->
    Acc;
subscribe_arguments([K | T], Frame, Acc0) ->
    Acc1 = subscribe_argument(K, Frame, Acc0),
    subscribe_arguments(T, Frame, Acc1).

subscribe_argument(?HEADER_X_STREAM_OFFSET, Frame, Acc) ->
    StreamOffset = rabbit_stomp_frame:stream_offset_header(Frame),
    case StreamOffset of
        not_found ->
            Acc;
        invalid ->
            rabbit_stomp_util:invalid_header(?HEADER_X_STREAM_OFFSET);
        {OffsetType, OffsetValue} ->
            [{?HEADER_X_STREAM_OFFSET, OffsetType, OffsetValue}] ++ Acc
    end;
subscribe_argument(?HEADER_X_STREAM_FILTER, Frame, Acc) ->
    StreamFilter = rabbit_stomp_frame:stream_filter_header(Frame),
    case StreamFilter of
        not_found ->
            Acc;
        {FilterType, FilterValue} ->
            [{?HEADER_X_STREAM_FILTER, FilterType, FilterValue}] ++ Acc
    end;
subscribe_argument(?HEADER_X_STREAM_MATCH_UNFILTERED, Frame, Acc) ->
    MatchUnfiltered = rabbit_stomp_frame:boolean_header(Frame, ?HEADER_X_STREAM_MATCH_UNFILTERED),
    case MatchUnfiltered of
        {ok, MU} ->
            [{?HEADER_X_STREAM_MATCH_UNFILTERED, bool, MU}] ++ Acc;
        not_found ->
            Acc
    end;
subscribe_argument(?HEADER_X_PRIORITY, Frame, Acc) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_X_PRIORITY) of
        {ok, Val} ->
            P = rabbit_stomp_util:integer_argument(?HEADER_X_PRIORITY, Val),
            [{?HEADER_X_PRIORITY, byte, P}] ++ Acc;
        not_found ->
            Acc
    end.

check_subscription_access(Destination = {topic, _Topic},
                          #state{user = #user{username = Username} = User,
                                 cfg = #cfg{
                                          default_topic_exchange = DfltTopicEx,
                                          vhost = VHost}}) ->
    {Exchange, RoutingKey} = parse_routing(Destination, DfltTopicEx),
    Resource = #resource{virtual_host = VHost,
                         kind = topic,
                         name = rabbit_data_coercion:to_binary(Exchange)},
    Context = #{routing_key  => rabbit_data_coercion:to_binary(RoutingKey),
                variable_map => #{<<"vhost">> => VHost, <<"username">> => Username}
               },
    rabbit_access_control:check_topic_access(User, Resource, read, Context);
check_subscription_access(_, _) ->
    authorized.

remove_added_binding({added, Binding}, #state{user = #user{username = Username}}) ->
    _ = try rabbit_binding:remove(Binding, Username) catch _:_ -> ok end,
    ok;
remove_added_binding(_, _State) ->
    ok.

do_send(Destination, _DestHdr,
        Frame = #stomp_frame{body_iolist_rev = BodyFragments},
        State0 = #state{
                        user = #user{username = Username} = User,
                        authz_ctx = AuthzCtx,
                        cfg = #cfg{
                                 proto_ver = ProtoVer,
                                 delivery_flow = Flow,
                                 conn_info = #conn_info{conn_name = ConnName},
                                 trace_state = TraceState,
                                 default_topic_exchange = DfltTopicEx,
                                 vhost = VHost}}) ->
    case ensure_endpoint(dest, Destination, Frame, State0) of
        {ok, _Q, State, _Created} ->
            {Frame1, State1} =
                ensure_reply_to(Frame, State),

            Props = rabbit_stomp_util:message_properties(Frame1),

            {Exchange0, RoutingKey} = parse_routing(Destination, DfltTopicEx),

            rabbit_global_counters:messages_received(ProtoVer, 1),

            ExchangeName = rabbit_misc:r(VHost, exchange, Exchange0),
            check_resource_access(User, ExchangeName, write, AuthzCtx),
            Exchange = rabbit_exchange:lookup_or_die(ExchangeName),
            check_internal_exchange(Exchange),
            check_topic_authorisation(Exchange, User, RoutingKey, AuthzCtx, write),

            {DeliveryOptions, _MsgSeqNo, State2} =
                case rabbit_stomp_frame:header(Frame, ?HEADER_RECEIPT) of
                    not_found ->
                        {maps_put_truthy(flow, Flow, #{}), undefined, State1};
                    {ok, Id} ->
                        rabbit_global_counters:messages_received_confirm(ProtoVer, 1),
                        SeqNo = State1#state.msg_seq_no,
                        StateRR = record_receipt(true, SeqNo, Id, State1),
                        Opts = maps_put_truthy(flow, Flow, #{correlation => SeqNo}),
                        {Opts, SeqNo, StateRR#state{msg_seq_no = SeqNo + 1}}
                end,

            {ClassId, _MethodId} = rabbit_framing_amqp_0_9_1:method_id('basic.publish'),

            Content0 = #content{
                          class_id = ClassId,
                          properties = Props,
                          properties_bin = none,
                          protocol = none,
                          payload_fragments_rev = BodyFragments
                         },

            {ok, Message0} = mc_amqpl:message(ExchangeName, RoutingKey, Content0),
            check_user_id(Message0, User),
            MsgIcptCtx = State2#state.cfg#cfg.msg_interceptor_ctx,
            Message = rabbit_msg_interceptor:intercept_incoming(Message0, MsgIcptCtx),

            QNames = rabbit_exchange:route(Exchange, Message, #{return_binding_keys => true}),
            Queues = rabbit_db_queue:get_targets(QNames),
            rabbit_trace:tap_in(Message, QNames, ConnName, Username, TraceState),

            Delivery = {Message, DeliveryOptions, Queues},
            mark_publisher(deliver_to_queues(ExchangeName, Delivery, State2));
        {error, _} = Err ->
            Err
    end.

mark_publisher({ok, State = #state{publisher = false, cfg = #cfg{proto_ver = ProtoVer}}}) ->
    rabbit_global_counters:publisher_created(ProtoVer),
    {ok, State#state{publisher = true}};
mark_publisher(Res) ->
    Res.

deliver_to_queues(_XName,
                  {_Message, Options, _RoutedToQueues = []},
                  #state{cfg = #cfg{proto_ver = ProtoVer}} = State)
  when not is_map_key(correlation, Options) ->
    rabbit_global_counters:messages_unroutable_dropped(ProtoVer, 1),
    {ok, State};

deliver_to_queues(XName,
                  {_Message, #{correlation := MsgSeqNo}, _RoutedToQueues = []},
                  #state{cfg = #cfg{proto_ver = ProtoVer}} = State) ->
    rabbit_global_counters:messages_unroutable_dropped(ProtoVer, 1),
    {ok, send_confirms_and_nacks(record_confirms([{MsgSeqNo, XName}], State))};

deliver_to_queues(XName,
                  {Message, Options, RoutedToQNames},
                  State0 = #state{cfg = #cfg{proto_ver = ProtoVer},
                                  queue_states = QStates0}) ->
    Qs = rabbit_amqqueue:prepend_extra_bcc(RoutedToQNames),
    MsgSeqNo = maps:get(correlation, Options, undefined),
    case rabbit_queue_type:deliver(Qs, Message, Options, QStates0) of
        {ok, QStates, Actions} ->
            rabbit_global_counters:messages_routed(ProtoVer, length(Qs)),
            QueueNames = rabbit_amqqueue:queue_names(Qs),
            State1 = process_routing_confirm(MsgSeqNo, QueueNames, XName, State0),
            %% Actions must be processed after registering confirms as actions may
            %% contain rejections of publishes.
            {ok, handle_queue_actions(Actions, State1#state{queue_states = QStates})};
        {error, Reason} ->
            log_error("Failed to deliver message with packet_id=~p to queues: ~p",
                      [MsgSeqNo, Reason], none),
            {error, Reason, State0}
    end.


record_rejects([], State) ->
    State;
record_rejects(MXs, State = #state{rejected = R}) ->
    State#state{rejected = [MXs | R]}.

record_confirms([], State) ->
    State;
record_confirms(MXs, State = #state{confirmed = C}) ->
    State#state{confirmed = [MXs | C]}.

process_routing_confirm(undefined, _, _, State) ->
    State;
process_routing_confirm(MsgSeqNo, QRefs, XName, State) ->
    State#state{unconfirmed =
                         rabbit_confirms:insert(MsgSeqNo, QRefs, XName, State#state.unconfirmed)}.

confirm(MsgSeqNos, QRef, State = #state{unconfirmed = UC}) ->
    %% NOTE: if queue name does not exist here it's likely that the ref also
    %% does not exist in unconfirmed messages.
    %% Neither does the 'ignore' atom, so it's a reasonable fallback.
    {ConfirmMXs, UC1} = rabbit_confirms:confirm(MsgSeqNos, QRef, UC),
    %% NB: don't call noreply/1 since we don't want to send confirms.
    record_confirms(ConfirmMXs, State#state{unconfirmed = UC1}).

send_confirms_and_nacks(State = #state{confirmed = [], rejected = []}) ->
    State;
send_confirms_and_nacks(State = #state{confirmed = C, rejected = R}) ->
    Confirms = lists:append(C),
    Rejects = lists:append(R),
    ConfirmMsgSeqNos =
        lists:foldl(
          fun ({MsgSeqNo, _XName}, MSNs) ->
                  [MsgSeqNo | MSNs]
          end, [], Confirms),
    RejectMsgSeqNos = [MsgSeqNo || {MsgSeqNo, _} <- Rejects],
    State1 = send_confirms(ConfirmMsgSeqNos,
                           RejectMsgSeqNos,
                           State#state{confirmed = []}),
    State1#state{rejected = []}.

send_confirms([], _, State) ->
    State;
send_confirms([MsgSeqNo], _, State) ->
    flush_pending_receipts(MsgSeqNo, false, State);
send_confirms(Cs, Rs, State) ->
    coalesce_and_send(Cs, Rs,
                      fun(MsgSeqNo, Multiple, StateN) ->
                              flush_pending_receipts(MsgSeqNo, Multiple, StateN)
                      end, State).

coalesce_and_send(MsgSeqNos, NegativeMsgSeqNos, MkMsgFun, State = #state{unconfirmed = UC}) ->
    SMsgSeqNos = lists:usort(MsgSeqNos),
    UnconfirmedCutoff = case rabbit_confirms:is_empty(UC) of
                            true  -> lists:last(SMsgSeqNos) + 1;
                            false -> rabbit_confirms:smallest(UC)
                        end,
    Cutoff = lists:min([UnconfirmedCutoff | NegativeMsgSeqNos]),
    {Ms, Ss} = lists:splitwith(fun(X) -> X < Cutoff end, SMsgSeqNos),
    State1 = case Ms of
                 [] -> State;
                 _  -> MkMsgFun(lists:last(Ms), true, State)
             end,
    lists:foldl(fun(SeqNo, StateN) ->
                        MkMsgFun(SeqNo, false, StateN)
                end, State1, Ss).

handle_ack(Ack = {CTag, DeliveryTag}, _Requeue,
           State = #state{unacked_message_q = UAMQ}) ->
    case collect_acks(UAMQ, CTag, DeliveryTag) of
        {error, not_found} ->
            unknown_delivery_tag(Ack, State);
        {Acked, Remaining} ->
            State1 = State#state{unacked_message_q = Remaining},
            {State2, Actions} = settle_acks(Acked, State1),
            State3 = handle_queue_actions(Actions, State2),
            record_transaction_settlements(Acked),
            State3
    end.

handle_nack(Ack = {CTag, DeliveryTag}, Requeue,
            State = #state{unacked_message_q = UAMQ}) ->
    case collect_acks(UAMQ, CTag, DeliveryTag) of
        {error, not_found} ->
            unknown_delivery_tag(Ack, State);
        {Acked, Remaining} ->
            State1 = State#state{unacked_message_q = Remaining},
            {State2, Actions} = internal_reject(Requeue, Acked, State1),
            State3 = handle_queue_actions(Actions, State2),
            record_transaction_settlements(Acked),
            State3
    end.

unknown_delivery_tag(Ack, State) ->
    case get(tx_settled_delivery_tags) of
        undefined ->
            unknown_delivery_tag_error(Ack, State);
        Settled ->
            case sets:is_element(Ack, Settled) of
                true ->
                    State;
                false ->
                    unknown_delivery_tag_error(Ack, State)
            end
    end.

unknown_delivery_tag_error({_CTag, DeliveryTag}, State) ->
    error("Message not found", "unknown delivery tag ~w~n", [DeliveryTag], State).

%% Only the older deliveries a multi-ack settled can make a later action in the
%% same commit redundant. The delivery the client named is not recorded, so
%% settling it twice remains an error.
record_transaction_settlements([_Named | Older]) ->
    case get(tx_settled_delivery_tags) of
        undefined ->
            ok;
        Settled0 ->
            Settled = lists:foldl(
                        fun(#pending_ack{tag = CTag,
                                         delivery_tag = DeliveryTag}, Acc) ->
                                sets:add_element({CTag, DeliveryTag}, Acc)
                        end, Settled0, Older),
            put(tx_settled_delivery_tags, Settled),
            ok
    end.

%% Records a client-sent acknowledgement. Handles both single delivery acks
%% and multi-acks.
%%
%% The ack mode comes from the `state.unacked_message_q` entry.
%%
%% Returns a tuple of acknowledged pending acks and remaining pending acks.
%% Sorts each group in the youngest-first order (descending by delivery tag).
collect_acks(UAMQ, CTag, DeliveryTag) ->
    collect_acks([], UAMQ, CTag, DeliveryTag).

collect_acks(OlderAcc, UAMQ, CTag, DeliveryTag) ->
    case ?QUEUE:out(UAMQ) of
        {{value, UnackedMsg = #pending_ack{delivery_tag = CurrentDT,
                                           tag = CurrentCTag,
                                           multi_ack = Multiple}},
         UAMQTail} ->
            if CurrentDT == DeliveryTag andalso CurrentCTag == CTag ->
                    case Multiple of
                        true ->
                            %% Prune older deliveries across subscriptions, as
                            %% cumulative basic.ack does on an AMQP channel.
                            {[UnackedMsg | OlderAcc], UAMQTail};
                        false ->
                            {[UnackedMsg],
                             case OlderAcc of
                                 [] -> UAMQTail;
                                 _  -> ?QUEUE:join(
                                          ?QUEUE:from_list(
                                            lists:reverse(OlderAcc)),
                                          UAMQTail)
                             end}
                    end;
               CurrentDT == DeliveryTag ->
                    %% Same delivery tag, different subscription.
                    {error, not_found};
               true ->
                    collect_acks([UnackedMsg | OlderAcc], UAMQTail,
                                 CTag, DeliveryTag)
            end;
        {empty, _} ->
            {error, not_found}
    end.

-ifdef(TEST).
pending_ack(ConsumerTag, DeliveryTag, MultiAck) ->
    #pending_ack{delivery_tag = DeliveryTag,
                 tag          = ConsumerTag,
                 delivered_at = 0,
                 queue        = undefined,
                 msg_id       = DeliveryTag,
                 multi_ack    = MultiAck}.
-endif.

foreach_per_queue(F, [#pending_ack{tag = CTag,
                                   queue = QName,
                                   msg_id = MsgId}], Acc) ->
    %% quorum queue, needs the consumer tag
    F({QName, CTag}, [MsgId], Acc);
foreach_per_queue(F, UAL, Acc) ->
    T = lists:foldl(fun (#pending_ack{tag = CTag,
                                      queue = QName,
                                      msg_id = MsgId}, T) ->
                            rabbit_misc:gb_trees_cons({QName, CTag}, MsgId, T)
                    end, gb_trees:empty(), UAL),
    rabbit_misc:gb_trees_fold(fun (Key, Val, Acc0) -> F(Key, Val, Acc0) end, Acc, T).

settle_acks(Acks, State = #state{queue_states = QueueStates0}) ->
    {QueueStates, Actions} =
        foreach_per_queue(
          fun ({QRef, CTag}, MsgIds, {Acc0, ActionsAcc0}) ->
                  case rabbit_queue_type:settle(QRef, complete, CTag,
                                                MsgIds, Acc0) of
                      {ok, Acc, ActionsAcc} ->
                          messages_acknowledged(QRef, length(MsgIds), State),
                          {Acc, ActionsAcc0 ++ ActionsAcc};
                      {protocol_error, ErrorType, Reason, ReasonArgs} ->
                          rabbit_misc:protocol_error(ErrorType, Reason, ReasonArgs)
                  end
          end, Acks, {QueueStates0, []}),
    {State#state{queue_states = QueueStates}, Actions}.

%% NB: Acked is in youngest-first order
internal_reject(Requeue, Acked,
                State = #state{queue_states = QueueStates0}) ->
    {QueueStates, Actions} =
        foreach_per_queue(
          fun({QRef, CTag}, MsgIds, {Acc0, Actions0}) ->
                  Op = case Requeue of
                           false -> discard;
                           true -> requeue
                       end,
                  case rabbit_queue_type:settle(QRef, Op, CTag, MsgIds, Acc0) of
                      {ok, Acc, Actions} ->
                          {Acc, Actions0 ++ Actions};
                      {protocol_error, ErrorType, Reason, ReasonArgs} ->
                          rabbit_misc:protocol_error(ErrorType, Reason, ReasonArgs)
                  end
          end, Acked, {QueueStates0, []}),
    {State#state{queue_states = QueueStates}, Actions}.

negotiate_version(Frame) ->
    ClientVers = re:split(rabbit_stomp_frame:header(
                            Frame, ?HEADER_ACCEPT_VERSION, <<"1.0">>),
                          <<",">>, [{return, list}]),
    rabbit_stomp_util:negotiate_version(ClientVers, ?SUPPORTED_VERSIONS).


deliver_to_client(ConsumerTag, Ack, Msgs, State) ->
    lists:foldl(fun(Msg, S) ->
                        deliver_one_to_client(ConsumerTag, Ack, Msg, S)
                end, State, Msgs).

deliver_one_to_client(ConsumerTag, _Ack,
                      {QName, QPid, MsgId, Redelivered, MsgCont0} = Msg,
                      State = #state{queue_states = QStates,
                                     delivery_tag = DeliveryTag,
                                     cfg = #cfg{trace_state = TraceState,
                                                msg_interceptor_ctx = MsgIcptCtx,
                                                conn_info = #conn_info{conn_name = ConnName}},
                                     user = #user{username = Username}}) ->

    [RoutingKey | _] = mc:routing_keys(MsgCont0),
    ExchangeNameBin = mc:exchange(MsgCont0),
    MsgCont1 = rabbit_msg_interceptor:intercept_outgoing(MsgCont0, MsgIcptCtx),
    MsgCont = mc:convert(mc_amqpl, MsgCont1),
    Content = mc:protocol_state(MsgCont),
    {Props, Payload} = rabbit_basic_common:from_content(Content),

    rabbit_trace:tap_out(Msg, ConnName, Username, TraceState),

    DeliveryCtx = case rabbit_queue_type:module(QName, QStates) of
                      {ok, rabbit_classic_queue} ->
                          {ok, QPid, ok};
                      _ -> undefined
                  end,

    State1 = send_delivery(QName, MsgId,
                           ConsumerTag, DeliveryTag,
                           ExchangeNameBin, RoutingKey, Redelivered,
                           Props, Payload, DeliveryCtx, State),

    State1#state{delivery_tag = DeliveryTag + 1}.


send_delivery(QName, MsgId,
              ConsumerTag, DeliveryTag,
              ExchangeNameBin, RoutingKey, Redelivered,
              Properties, Body, DeliveryCtx,
              State = #state{
                         cfg = #cfg{
                                  session_id = SessionId,
                                  version    = Version
                                 },
                         subscriptions = Subs,
                         unacked_message_q = UAMQ}) ->
    case maps:find(ConsumerTag, Subs) of
        {ok, #subscription{ack_mode = AckMode,
                           multi_ack = IsMulti}} ->
            NewState = send_frame(
                         'MESSAGE',
                         rabbit_stomp_util:headers(
                           SessionId, ConsumerTag, DeliveryTag,
                           ExchangeNameBin, RoutingKey, Redelivered,
                           Properties, AckMode, Version),
                         Body,
                         State),
            maybe_notify_sent(DeliveryCtx),
            messages_delivered(QName, AckMode, Redelivered, State),
            case AckMode of
                client ->
                    DeliveredAt = os:system_time(millisecond),
                    NewState#state{unacked_message_q =
                                       ?QUEUE:in(#pending_ack{delivery_tag = DeliveryTag,
                                                              tag = ConsumerTag,
                                                              delivered_at = DeliveredAt,
                                                              queue = QName,
                                                              msg_id = MsgId,
                                                              multi_ack = IsMulti}, UAMQ)};
                _ -> NewState
            end;
        error ->
            send_error("Subscription not found",
                       "There is no current subscription with tag '~ts'.",
                       [ConsumerTag],
                       State)
    end.

maybe_notify_sent(undefined) ->
    ok;
maybe_notify_sent({_, QPid, _}) ->
    ok = rabbit_amqqueue:notify_sent(QPid, self()).

messages_delivered(QName, AckMode, Redelivered,
                   #state{queue_states = QStates,
                          cfg = #cfg{proto_ver = ProtoVer}}) ->
    case rabbit_queue_type:module(QName, QStates) of
        {ok, QType} ->
            rabbit_global_counters:messages_delivered(ProtoVer, QType, 1),
            case AckMode of
                client ->
                    rabbit_global_counters:messages_delivered_consume_manual_ack(ProtoVer, QType, 1);
                _ ->
                    rabbit_global_counters:messages_delivered_consume_auto_ack(ProtoVer, QType, 1)
            end,
            case Redelivered of
                true -> rabbit_global_counters:messages_redelivered(ProtoVer, QType, 1);
                false -> ok
            end;
        _ ->
            ok
    end.

messages_acknowledged(QName, Num, #state{queue_states = QStates,
                                         cfg = #cfg{proto_ver = ProtoVer}}) ->
    case rabbit_queue_type:module(QName, QStates) of
        {ok, QType} ->
            rabbit_global_counters:messages_acknowledged(ProtoVer, QType, Num);
        _ ->
            ok
    end.

%%----------------------------------------------------------------------------
%% Reply-To
%%----------------------------------------------------------------------------

ensure_reply_to(Frame = #stomp_frame{headers = Headers}, State) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_REPLY_TO) of
        not_found ->
            {Frame, State};
        {ok, ReplyTo} ->
            {ok, Destination} = parse_endpoint(ReplyTo),
            case dest_temp_queue(Destination) of
                none ->
                    {Frame, State};
                TempQueueId ->
                    {ReplyQueue, State1} =
                        ensure_reply_queue(TempQueueId, State),
                    {Frame#stomp_frame{
                       headers = Headers#{?HEADER_REPLY_TO => ReplyQueue}},
                     State1}
            end
    end.

ensure_reply_queue(TempQueueId, State = #state{reply_queues  = RQS,
                                                    subscriptions = Subs}) ->
    case maps:find(TempQueueId, RQS) of
        {ok, RQ} ->
            {RQ, State};
        error ->
            {_, Queue} = create_queue(State),
            #resource{name = QNameBin} = QName = amqqueue:get_name(Queue),

            ConsumerTag = rabbit_stomp_util:consumer_tag_reply_to(TempQueueId),

            {ok, {_Global, DefaultPrefetch}} = application:get_env(rabbit, default_consumer_prefetch),
            Spec = #{no_ack => true,
                     mode => {simple_prefetch, DefaultPrefetch},
                     consumer_tag => ConsumerTag,
                     exclusive_consume => false,
                     args => []},
            {ok, State1} = consume_queue(QName, Spec, State),

            %% synthesise a subscription to the reply queue destination
            Subs1 = maps:put(ConsumerTag,
                             #subscription{dest_hdr  = QNameBin,
                                           multi_ack = false},
                             Subs),

            {QNameBin, State1#state{
                            reply_queues  = maps:put(TempQueueId, QNameBin, RQS),
                            subscriptions = Subs1}}
    end.

%%----------------------------------------------------------------------------
%% Receipt Handling
%%----------------------------------------------------------------------------

ensure_receipt(Frame = #stomp_frame{command = Command}, State) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_RECEIPT) of
        {ok, Id}  -> do_receipt(Command, Id, State);
        not_found -> State
    end.

do_receipt('SEND', _, State) ->
    %% SEND frame receipts are handled when messages are confirmed
    State;
do_receipt(_Frame, ReceiptId, State) ->
    send_frame('RECEIPT', #{<<"receipt-id">> => ReceiptId}, <<>>, State).

record_receipt(_DoConfirm = true, MsgSeqNo, ReceiptId, State = #state{pending_receipts = PR}) ->
    State#state{pending_receipts = gb_trees:insert(MsgSeqNo, ReceiptId, PR)}.

flush_pending_receipts(DeliveryTag, IsMulti,
                       State = #state{pending_receipts = PR}) ->
    {Receipts, PR1} = accumulate_receipts(DeliveryTag, IsMulti, PR),
    State1 = lists:foldl(fun(ReceiptId, StateN) ->
                                 do_receipt(none, ReceiptId, StateN)
                         end, State, Receipts),
    State1#state{pending_receipts = PR1}.

accumulate_receipts(DeliveryTag, false, PR) ->
    case gb_trees:lookup(DeliveryTag, PR) of
        {value, ReceiptId} -> {[ReceiptId], gb_trees:delete(DeliveryTag, PR)};
        none               -> {[], PR}
    end;

accumulate_receipts(DeliveryTag, true, PR) ->
    case gb_trees:is_empty(PR) of
        true  -> {[], PR};
        false -> accumulate_receipts1(DeliveryTag,
                                      gb_trees:take_smallest(PR), [])
    end.

accumulate_receipts1(DeliveryTag, {Key, Value, PR}, Acc)
  when Key > DeliveryTag ->
    {lists:reverse(Acc), gb_trees:insert(Key, Value, PR)};
accumulate_receipts1(DeliveryTag, {_Key, Value, PR}, Acc) ->
    Acc1 = [Value | Acc],
    case gb_trees:is_empty(PR) of
        true  -> {lists:reverse(Acc1), PR};
        false -> accumulate_receipts1(DeliveryTag,
                                      gb_trees:take_smallest(PR), Acc1)
    end.

%%----------------------------------------------------------------------------
%% Transaction Support
%%----------------------------------------------------------------------------

transactional(Frame) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_TRANSACTION) of
        {ok, Transaction} -> {yes, Transaction};
        not_found         -> no
    end.

transactional_action(Frame, Name, Fun, State) ->
    case transactional(Frame) of
        {yes, Transaction} ->
            Fun(Transaction, State);
        no ->
            error("Missing transaction",
                  "~tp must include a 'transaction' header~n",
                  [Name],
                  State)
    end.

maybe_with_transaction(Frame, Fun, State) ->
    case transactional(Frame) of
        {yes, Transaction} ->
            extend_transaction(
              Transaction,
              Fun,
              Frame,
              State);
        no ->
            Fun(State)
    end.

with_transaction(Transaction, State, Fun) ->
    case get({transaction, Transaction}) of
        undefined ->
            error("Bad transaction",
                  "Invalid transaction identifier: ~0tP~n",
                  [Transaction, 10],
                  State);
        Actions ->
            Fun(Actions, State)
    end.

begin_transaction(Transaction, State) ->
    case transaction_count() >= ?MAX_TRANSACTIONS of
        true ->
            error("Transaction limit exceeded",
                  "Too many concurrent transactions (limit ~B)",
                  [?MAX_TRANSACTIONS], State);
        false ->
            discard_transaction(Transaction),
            put({transaction, Transaction}, []),
            ok(State)
    end.

extend_transaction(Transaction, Fun, Frame, State0) ->
    with_transaction(
      Transaction, State0,
      fun (Funs, State) ->
              case length(Funs) >= ?MAX_TRANSACTION_ACTIONS of
                  true ->
                      error("Transaction too large",
                            "Too many actions in transaction (limit ~B)",
                            [?MAX_TRANSACTION_ACTIONS], State);
                  false ->
                      Total = transaction_bytes() + frame_body_size(Frame),
                      case Total > ?MAX_TRANSACTION_BODY_BYTES of
                          true ->
                              Message = "Transaction too large",
                              Detail = rabbit_misc:format(
                                         "Too many message body bytes in transactions (limit ~B)",
                                         [?MAX_TRANSACTION_BODY_BYTES]),
                              log_error(Message, Detail, none),
                              {stop, error_close, send_error(Message, Detail, State)};
                          false ->
                              put(transaction_bytes, Total),
                              put({transaction, Transaction}, [{Frame, Fun} | Funs]),
                              ok(State)
                      end
              end
      end).

frame_body_size(#stomp_frame{body_iolist_rev = Body}) ->
    iolist_size(Body).

transaction_bytes() ->
    case get(transaction_bytes) of
        undefined -> 0;
        N         -> N
    end.

discard_transaction(Transaction) ->
    case erase({transaction, Transaction}) of
        undefined ->
            ok;
        Funs ->
            Size = lists:sum([frame_body_size(Frame) || {Frame, _} <- Funs]),
            put(transaction_bytes, transaction_bytes() - Size)
    end.

transaction_count() ->
    length([1 || {{transaction, _}, _} <- get()]).

commit_transaction(Transaction, State0) ->
    with_transaction(
      Transaction, State0,
      fun (Funs, State) ->
              %% A multi-ack settles several deliveries at once, which can make a later
              %% queued action redundant.
              %%
              %% Track settled tags for this commit only.
              %% This value is erased in the `after` clause below so it can't leak into another
              %% commit or a non-transactional ack operation.
              put(tx_settled_delivery_tags, sets:new([{version, 2}])),
              FinalState = try
                               lists:foldr(fun perform_transaction_action/2,
                                           {ok, State},
                                           Funs)
                           after
                               erase(tx_settled_delivery_tags)
                           end,
              discard_transaction(Transaction),
              FinalState
      end).

abort_transaction(Transaction, State0) ->
    with_transaction(
      Transaction, State0,
      fun (_Frames, State) ->
              discard_transaction(Transaction),
              ok(State)
      end).

perform_transaction_action(_, {stop, _, _} = Res) ->
    Res;
perform_transaction_action({_Frame, Fun}, {ok, State}) ->
    case process_request(Fun, State) of
        %% `process_request/2` reports a fatal error as `normal`, which
        %% would send a `RECEIPT` for the `COMMIT`.
        {stop, normal, State1} ->
            {stop, error_close, State1};
        Res ->
            Res
    end.

%%--------------------------------------------------------------------
%% Heartbeat Management
%%--------------------------------------------------------------------

parse_heartbeat(Value) ->
    try binary:split(Value, <<",">>) of
        [CX, CY] -> {ok, {rabbit_data_coercion:to_integer(CX),
                          rabbit_data_coercion:to_integer(CY)}};
        _        -> {error, invalid_heartbeat}
    catch
        error:badarg -> {error, invalid_heartbeat}
    end.

ensure_heartbeats({CX, CY}) ->
    {SendTimeout, ReceiveTimeout} =
        {millis_to_seconds(CY), millis_to_seconds(CX)},

    _ = rabbit_stomp_reader:start_heartbeats(self(), {SendTimeout, ReceiveTimeout}),
    {SendTimeout * 1000 , ReceiveTimeout * 1000}.

millis_to_seconds(M) when M =< 0   -> 0;
millis_to_seconds(M) when M < 1000 -> 1;
millis_to_seconds(M)               -> min(M, ?MAX_WAIT) div 1000.

%%----------------------------------------------------------------------------
%% Queue Setup
%%----------------------------------------------------------------------------

ensure_endpoint(_Direction, {queue, <<>>}, _Frame, _State) ->
    {error, {invalid_destination, "Destination cannot be blank"}};

ensure_endpoint(source, EndPoint, {_, _, Headers, _} = Frame, State) ->
    Params =
        [{subscription_queue_name_gen,
          fun () ->
                  Id = build_subscription_id(Frame),
                                                % Note: we discard the exchange here so there's no need to use
                                                % the default_topic_exchange configuration key
                  {_, Name} = parse_routing(EndPoint),
                  rabbit_stomp_util:subscription_queue_name(Name, Id, Frame)
          end
         }] ++ rabbit_stomp_util:build_params(EndPoint, Headers),
    Arguments = rabbit_stomp_util:build_arguments(Headers),
    util_ensure_endpoint(source, EndPoint, [Arguments | Params], State);

ensure_endpoint(Direction, EndPoint, {_, _, Headers, _}, State) ->
    Params = rabbit_stomp_util:build_params(EndPoint, Headers),
    Arguments = rabbit_stomp_util:build_arguments(Headers),
    util_ensure_endpoint(Direction, EndPoint, [Arguments | Params], State).

build_subscription_id(Frame) ->
    case rabbit_stomp_util:has_durable_header(Frame) of
        true ->
            {ok, Id} = rabbit_stomp_frame:header(Frame, ?HEADER_ID),
            Id;
        false ->
            rabbit_guid:gen_secure()
    end.

%%----------------------------------------------------------------------------
%% Success/error handling
%%----------------------------------------------------------------------------

ok(State) ->
    {ok, none, State}.

amqp_death(ErrorName, Explanation, State) when is_atom(ErrorName) ->
    ErrorDesc = rabbit_misc:format("~ts", [Explanation]),
    log_error(ErrorName, ErrorDesc, none),
    {stop, error_close, send_error(atom_to_list(ErrorName), ErrorDesc, State)};
amqp_death(ReplyCode, Explanation, State) ->
    ErrorName = rabbit_framing_amqp_0_9_1:amqp_exception(ReplyCode),
    ErrorDesc = rabbit_misc:format("~ts", [Explanation]),
    log_error(ErrorName, ErrorDesc, none),
    {stop, error_close, send_error(atom_to_list(ErrorName), ErrorDesc, State)}.

error(Message, Detail, State) ->
    priv_error(Message, Detail, none, State).

error(Message, Format, Args, State) ->
    priv_error(Message, Format, Args, none, State).

priv_error(Message, Detail, ServerPrivateDetail, State) ->
    log_error(Message, Detail, ServerPrivateDetail),
    {error, Message, Detail, State}.

priv_error(Message, Format, Args, ServerPrivateDetail, State) ->
    priv_error(Message, rabbit_misc:format(Format, Args), ServerPrivateDetail,
               State).

log_error(Message, Detail, ServerPrivateDetail) ->
    ?LOG_ERROR("STOMP error frame sent:~n"
                     "Message: ~tp~n"
                     "Detail: ~tp~n"
                     "Server private detail: ~tp",
                     [Message, Detail, ServerPrivateDetail]).

%%----------------------------------------------------------------------------
%% Frame sending utilities
%%----------------------------------------------------------------------------

send_frame(Command, Headers, BodyFragments, State) ->
    send_frame(#stomp_frame{command     = Command,
                            headers     = Headers,
                            body_iolist_rev = BodyFragments},
               State).

send_frame(Frame, State = #state{cfg = #cfg{send_fun = SendFun,
                                            trailing_lf = TrailingLF}}) ->
    SendFun(rabbit_stomp_frame:serialize(Frame, TrailingLF)),
    State.

send_error_frame(Message, ExtraHeaders, Format, Args, State) ->
    send_error_frame(Message, ExtraHeaders, rabbit_misc:format(Format, Args),
                     State).

send_error_frame(Message, ExtraHeaders, Detail, State) ->
    BaseHeaders = #{<<"message">> => iolist_to_binary(Message),
                    <<"content-type">> => <<"text/plain">>,
                    <<"version">> => iolist_to_binary(string:join(?SUPPORTED_VERSIONS, ","))},
    Headers = maps:merge(BaseHeaders, maps:from_list(ExtraHeaders)),
    send_frame('ERROR', Headers, error_text(Detail), State).

%% A text formatted with `~s` holds UTF-8 as bytes, one formatted with `~ts` holds code points.
error_text(Detail) ->
    try iolist_to_binary(Detail) of
        Bin ->
            case unicode:characters_to_binary(Bin) of
                Bin -> Bin;
                _   -> unicode:characters_to_binary(Detail)
            end
    catch error:badarg ->
            unicode:characters_to_binary(Detail)
    end.

send_error(Message, Detail, State) ->
    send_error_frame(Message, [], Detail, State).

send_error(Message, Format, Args, State) ->
    send_error(Message, rabbit_misc:format(Format, Args), State).

parse_routing(Destination, DefaultTopicExchange) ->
    {Exchange0, RoutingKey} = parse_routing(Destination),
    Exchange1 = maybe_apply_default_topic_exchange(Exchange0, DefaultTopicExchange),
    {Exchange1, RoutingKey}.

maybe_apply_default_topic_exchange(<<"amq.topic">>=Exchange, <<"amq.topic">>=_DefaultTopicExchange) ->
    %% This is the case where the destination is the same
    %% as the default of amq.topic
    Exchange;
maybe_apply_default_topic_exchange(<<"amq.topic">>=_Exchange, DefaultTopicExchange) ->
    %% This is the case where the destination would have been
    %% amq.topic but we have configured a different default
    DefaultTopicExchange;
maybe_apply_default_topic_exchange(Exchange, _DefaultTopicExchange) ->
    %% This is the case where the destination is different than
    %% amq.topic, so it must have been specified in the
    %% message headers
    Exchange.

create_queue(State) ->
    QNameBin = rabbit_guid:binary(rabbit_guid:gen_secure(), "amq.gen"),
    create_queue(new_amqqueue(QNameBin, queue, [{durable, false}], State), State).

ensure_binding(#resource{name = QueueBin}, {<<>>, QueueBin}, _State) ->
    %% i.e., we should only be asked to bind to the default exchange a
    %% queue with its own name
    ok;
ensure_binding(QName, {Exchange, RoutingKey},
               #state{user = User = #user{username = Username},
                      authz_ctx = AuthzCtx,
                      cfg = #cfg{vhost = VHost}}) ->
    ExchangeName = rabbit_misc:r(VHost, exchange, Exchange),
    ok = check_subscription_binding_access(QName, ExchangeName, RoutingKey,
                                           User, AuthzCtx),
    Binding = #binding{source = ExchangeName,
                       destination = QName,
                       key = RoutingKey},
    case rabbit_binding:add_if_absent(Binding, fun(_, _) -> ok end, Username) of
        {error, {resources_missing, [{not_found, Name} | _]}} ->
            rabbit_amqqueue:not_found(Name);
        {error, {resources_missing, [{absent, Q, Reason} | _]}} ->
            rabbit_amqqueue:absent(Q, Reason);
        {error, {binding_invalid, Fmt, Args}} ->
            rabbit_misc:protocol_error(precondition_failed, Fmt, Args);
        {error, #amqp_error{} = Error} ->
            rabbit_misc:protocol_error(Error);
        {added, _} = Added ->
            Added;
        {existing, _} ->
            ok
    end.

%% Binding creation requires the same authorisation as `queue.bind`.
-spec check_subscription_binding_access(rabbit_amqqueue:name(),
                                        rabbit_types:exchange_name(),
                                        rabbit_types:routing_key(),
                                        rabbit_types:user(),
                                        rabbit_types:authz_context()) -> ok.
check_subscription_binding_access(QName, ExchangeName, RoutingKey, User, AuthzCtx) ->
    ok = check_resource_access(User, QName, write, AuthzCtx),
    ok = check_resource_access(User, ExchangeName, read, AuthzCtx),
    case rabbit_exchange:lookup(ExchangeName) of
        {ok, Exchange} ->
            _ = check_topic_authorisation(Exchange, User, RoutingKey, AuthzCtx, read),
            ok;
        {error, not_found} ->
            ok
    end.

check_dead_letter_exchange_access(QName = #resource{virtual_host = VHost},
                                  Args, User, AuthzCtx) ->
    case rabbit_misc:r_arg(VHost, exchange, Args, ?HEADER_X_DEAD_LETTER_EXCHANGE) of
        undefined ->
            ok;
        {error, {invalid_type, Type}} ->
            rabbit_misc:protocol_error(
              precondition_failed,
              "invalid type '~ts' for arg '~ts'",
              [Type, ?HEADER_X_DEAD_LETTER_EXCHANGE]);
        DLX ->
            ok = check_resource_access(User, QName, read, AuthzCtx),
            ok = check_resource_access(User, DLX, write, AuthzCtx),
            RoutingKeys = case rabbit_misc:table_lookup(Args, ?HEADER_X_DEAD_LETTER_ROUTING_KEY) of
                              {longstr, RK} -> [RK];
                              _ -> ?ANY_ROUTING_KEY_PROBES
                          end,
            check_write_permitted_on_routing_keys(DLX, RoutingKeys, User, AuthzCtx)
    end.

check_write_permitted_on_routing_keys(XName, RoutingKeys, User, AuthzCtx) ->
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            lists:foreach(
              fun(RoutingKey) ->
                      check_topic_authorisation(X, User, RoutingKey, AuthzCtx, write)
              end, RoutingKeys);
        {error, not_found} ->
            ok
    end.

check_resource_access(User, Resource, Perm, Context) ->
    V = {Resource, Context, Perm},
    Cache = case get(permission_cache) of
                undefined -> [];
                Other     -> Other
            end,
    case lists:member(V, Cache) of
        true ->
            ok;
        false ->
            rabbit_access_control:check_resource_access(User, Resource, Perm, Context),
            CacheTail = lists:sublist(Cache, ?MAX_PERMISSION_CACHE_SIZE-1),
            put(permission_cache, [V | CacheTail]),
            ok
    end.

handle_down({{'DOWN', QName}, _MRef, process, QPid, Reason},
            State0 = #state{deleted_queues = Deleted}) ->
    case sets:is_element(QName, Deleted) of
        true ->
            {ok, State0#state{deleted_queues = sets:del_element(QName, Deleted)}};
        false ->
            handle_down0(QPid, QName, Reason, State0)
    end.

handle_down0(QPid, QName, Reason, State0 = #state{queue_states = QStates0}) ->
    case rabbit_queue_type:handle_down(QPid, QName, Reason, QStates0) of
        {ok, QStates1, Actions} ->
            State1 = State0#state{queue_states = QStates1},
            State2 = handle_queue_actions(Actions, State1),
            {ok, State2};
        {eol, QStates1, QRef} ->
            State1 = handle_consuming_queue_down_or_eol(QRef, State0#state{queue_states = QStates1}),
            {ConfirmMXs, UC1} =
                rabbit_confirms:remove_queue(QRef, State1#state.unconfirmed),
            State2 = record_confirms(ConfirmMXs,
                                     State1#state{unconfirmed = UC1}),
            _ = erase_queue_stats(QRef),
            {ok, State2#state{queue_states = rabbit_queue_type:remove(QRef, State2#state.queue_states)}}
    end.

handle_queue_event({queue_event, QRef, Evt}, #state{deleted_queues = Deleted} = State)
  when Evt =:= eol ->
    case sets:is_element(QRef, Deleted) of
        true ->
            {ok, State#state{deleted_queues = sets:del_element(QRef, Deleted)}};
        false ->
            handle_queue_event0(QRef, Evt, State)
    end;
handle_queue_event({queue_event, QRef, Evt}, State) ->
    handle_queue_event0(QRef, Evt, State).

handle_queue_event0(QRef, Evt, #state{queue_states  = QStates0} = State) ->
    case rabbit_queue_type:handle_event(QRef, Evt, QStates0) of
        {ok, QState1, Actions} ->
            State1 = State#state{queue_states = QState1},
            try handle_queue_actions(Actions, State1) of
                State2 ->
                    {ok, State2}
            catch throw:Reason when Reason =:= consumer_timeout ->
                    {error, Reason, State1}
            end;
        {eol, Actions} ->
            State1 = handle_queue_actions(Actions, State),
            State2 = handle_consuming_queue_down_or_eol(QRef, State1),
            {ConfirmMXs, UC1} =
                rabbit_confirms:remove_queue(QRef, State1#state.unconfirmed),
            %% Deleted queue is a special case.
            %% Do not nack the "rejected" messages.
            State3 = record_confirms(ConfirmMXs,
                                     State2#state{unconfirmed = UC1}),
            {ok, State3#state{queue_states = rabbit_queue_type:remove(QRef, QStates0)}};
        {protocol_error, Type, Reason, ReasonArgs} = Error ->
            log_error(Type, Reason, ReasonArgs),
            {error, Error, State}
    end.

handle_queue_actions(Actions, #state{} = State0) ->
    lists:foldl(
      fun ({deliver, ConsumerTag, Ack, Msgs}, S) ->
              deliver_to_client(ConsumerTag, Ack, Msgs, S);
          ({settled, QRef, MsgSeqNos}, S0) ->
              S = confirm(MsgSeqNos, QRef, S0),
              send_confirms_and_nacks(S);
          ({rejected, _QRef, MsgSeqNos}, S0) ->
              {U, Rej} =
                  lists:foldr(
                    fun(SeqNo, {U1, Acc}) ->
                            case rabbit_confirms:reject(SeqNo, U1) of
                                {ok, MX, U2} ->
                                    {U2, [MX | Acc]};
                                {error, not_found} ->
                                    {U1, Acc}
                            end
                    end, {S0#state.unconfirmed, []}, MsgSeqNos),
              S = S0#state{unconfirmed = U},
              record_rejects(Rej, S);
          ({queue_down, QRef}, S0) ->
              handle_consuming_queue_down_or_eol(QRef, S0);
          ({released, QName, _CTag, _MsgSeqNos, timeout}, _S) ->
              ?LOG_INFO("Terminating STOMP connection because consumer "
                        "on ~ts timed out", [rabbit_misc:rs(QName)]),
              throw(consumer_timeout);
          (_, S0) ->
              S0
      end, State0, Actions).



parse_endpoint(undefined) ->
    parse_endpoint(<<"/queue">>);
parse_endpoint(Destination) when is_binary(Destination) ->
    case binary:split(Destination, <<"/">>, [global]) of
        [Name] ->
            {ok, {queue, rabbit_stomp_util:strip_cr_lf(unescape(Name))}};
        [<<>>, <<"exchange">> | Rest] ->
            parse_endpoint0(exchange, Rest);
        [<<>>, <<"queue">> | Rest] ->
            parse_endpoint0(queue, Rest);
        [<<>>, <<"topic">> | Rest] ->
            parse_endpoint0(topic, Rest);
        [<<>>, <<"temp-queue">> | Rest] ->
            parse_endpoint0(temp_queue, Rest);
        [<<>>, <<"amq">>, <<"queue">> | Rest] ->
            parse_endpoint0(amqqueue, Rest);
        [<<>>, <<"reply-queue">> | [_|_]] ->
            %% Reply queue names can have slashes, so take everything
            %% after "/reply-queue/"
            PrefixLen = byte_size(<<"/reply-queue/">>),
            parse_endpoint0(reply_queue,
                            [binary:part(Destination, PrefixLen, byte_size(Destination) - PrefixLen)]);
        _ ->
            {error, {unknown_destination, Destination}}
    end.

parse_endpoint0(exchange, [<<>> | _] = Rest) ->
    {error, {invalid_destination, exchange, to_url(Rest)}};
parse_endpoint0(exchange, [Name]) ->
    {ok, {exchange, {unescape(Name), undefined}}};
parse_endpoint0(exchange, [Name, Pattern]) ->
    {ok, {exchange, {unescape(Name), unescape(Pattern)}}};
parse_endpoint0(queue,    []) ->
    {error, {invalid_destination, queue, []}};
parse_endpoint0(queue,    [Name]) when Name =/= <<>> ->
    {ok, {queue, rabbit_stomp_util:strip_cr_lf(unescape(Name))}};
parse_endpoint0(Type,     [Name]) when Name =/= <<>> ->
    {ok, {Type, unescape(Name)}};
parse_endpoint0(Type,     Rest) ->
    {error, {invalid_destination, Type, to_url(Rest)}}.

%% --------------------------------------------------------------------------

util_ensure_endpoint(source, {exchange, {Name, _}}, Params, State = #state{cfg = #cfg{vhost = VHost}}) ->
    ensure_exchange_exists(VHost, Name, Params),
    Amqqueue = new_amqqueue(undefined, exchange, Params, State),
    {Created, Queue} = create_queue(Amqqueue, State),
    {ok, amqqueue:get_name(Queue), State, Created};

util_ensure_endpoint(source, {topic, _}, Params, State) ->
    Amqqueue = new_amqqueue(undefined, topic, Params, State),
    {Created, Queue} = create_queue(Amqqueue, State),
    {ok, amqqueue:get_name(Queue), State, Created};

util_ensure_endpoint(_Dir, {queue, undefined}, _Params, State) ->
    {ok, undefined, State, none};

util_ensure_endpoint(_, {queue, Name}, Params, State=#state{route_state = RoutingState,
                                                            cfg = #cfg{vhost = VHost}}) ->
    Params1 = rabbit_misc:pmerge(durable, true, Params),
    QueueNameBin = check_queue_name(Name),
    {RState1, Created} =
        case sets:is_element(QueueNameBin, RoutingState) of
            true -> {RoutingState, existing};
            _    -> Amqqueue = new_amqqueue(QueueNameBin, queue, Params1, State),
                    {Created0, Queue} = create_queue(Amqqueue, State),
                    #resource{name = QNameBin} = amqqueue:get_name(Queue),
                    {sets:add_element(QNameBin, RoutingState), Created0}
        end,
    {ok,  rabbit_misc:r(VHost, queue, QueueNameBin), State#state{route_state = RState1}, Created};

util_ensure_endpoint(dest, {exchange, {Name, _}}, Params, State = #state{cfg = #cfg{vhost = VHost}}) ->
    ensure_exchange_exists(VHost, Name, Params),
    {ok, undefined, State, none};

util_ensure_endpoint(dest, {topic, _}, _Params, State) ->
    {ok, undefined, State, none};

util_ensure_endpoint(_, {amqqueue, Name}, _Params, State = #state{cfg = #cfg{vhost = VHost}}) ->
    {ok, rabbit_misc:r(VHost, queue, Name), State, none};

util_ensure_endpoint(_, {reply_queue, Name}, _Params, State = #state{cfg = #cfg{vhost = VHost}}) ->
    {ok, rabbit_misc:r(VHost, queue, Name), State, none};

util_ensure_endpoint(_Direction, _Endpoint, _Params, _State) ->
    {error, invalid_endpoint}.

check_queue_name(Name) ->
    case rabbit_stomp_util:strip_cr_lf(Name) of
        <<"amq.", _/binary>> = Stripped ->
            rabbit_misc:protocol_error(
              access_refused, "queue name '~ts' contains reserved prefix 'amq.*'", [Stripped]);
        Stripped ->
            Stripped
    end.


%% --------------------------------------------------------------------------

parse_routing({exchange, {Name, undefined}}) ->
    {Name, <<>>};
parse_routing({exchange, {Name, Pattern}}) ->
    {Name, Pattern};
parse_routing({topic, Name}) ->
    {<<"amq.topic">>, Name};
parse_routing({Type, Name})
  when Type =:= queue orelse Type =:= reply_queue orelse Type =:= amqqueue ->
    {<<>>, Name}.

dest_temp_queue({temp_queue, Name}) -> Name;
dest_temp_queue(_)                  -> none.

%% --------------------------------------------------------------------------

ensure_exchange_exists(VHost, Name, Params) ->
    ExchangeName = rabbit_misc:r(VHost, exchange, Name),
    check_exchange(ExchangeName, proplists:get_value(check_exchange, Params, false)).

check_exchange(_,            false) ->
    ok;
check_exchange(ExchangeName, true) ->
    _ = rabbit_exchange:lookup_or_die(ExchangeName),
    ok.

new_amqqueue(QNameBin0, Type, Params0, _State = #state{user = #user{username = Username},
                                                       cfg = #cfg{vhost = VHost}}) ->
    QNameBin = case  {Type, proplists:get_value(subscription_queue_name_gen, Params0)} of
                   {topic, SQNG} when is_function(SQNG) ->
                       check_queue_name(SQNG());
                   {exchange, SQNG} when is_function(SQNG) ->
                       check_queue_name(SQNG());
                   _ ->
                       QNameBin0
               end,
    QName = rabbit_misc:r(VHost, queue, QNameBin),
    %% Malformed `auto-delete` and `exclusive` values are ignored, as in `4.3.6`.
    Params1 = [P || P = {K, V} <- Params0,
                    V =/= undefined orelse
                    (K =/= auto_delete andalso K =/= exclusive)],
    case proplists:lookup(durable, Params1) of
        {durable, undefined} ->
            rabbit_misc:precondition_failed("invalid value for 'durable' for ~ts",
                                            [rabbit_misc:rs(QName)]);
        _ ->
            ok
    end,
    Params = case proplists:get_value(durable, Params1, false) of
                 false -> [{exclusive, true} | Params1] ++ [{auto_delete, true}];
                 true  -> Params1
             end,
    QArgs = proplists:get_value(arguments, Params, []),
    {Durable, Exclusive} =
        case rabbit_misc:table_lookup(QArgs, <<"x-queue-type">>) =/= undefined andalso
             lists:member(rabbit_amqqueue:get_queue_type(QArgs),
                          [rabbit_quorum_queue, rabbit_stream_queue]) of
            true ->
                {true, false};
            false ->
                Exclusive0 = proplists:get_value(exclusive, Params, false),
                {proplists:get_value(durable, Params, false) andalso not Exclusive0,
                 Exclusive0}
        end,
    AutoDelete = proplists:get_value(auto_delete, Params, false),
    Args = rabbit_amqqueue:augment_declare_args(
             VHost, Durable, Exclusive, AutoDelete, QArgs),

    amqqueue:new(QName,
                 none,
                 Durable,
                 AutoDelete,
                 case Exclusive of
                     false -> none;
                     true -> self()
                 end,
                 Args,
                 VHost,
                 #{user => Username},
                 rabbit_amqqueue:get_queue_type(Args)).


to_url([])  -> <<>>;
to_url(Lol) -> iolist_to_binary([$/ | lists:join($/, Lol)]).

unescape(Bin) -> unescape(Bin, []).

unescape(<<>>, Acc) -> list_to_binary(lists:reverse(Acc));
unescape(<<"%2F", Rest/binary>>, Acc) -> unescape(Rest, [$/ | Acc]);
unescape(<<C, Rest/binary>>, Acc) -> unescape(Rest, [C | Acc]).


consume_queue(QRes, #{no_ack := NoAck,
                      mode := {simple_prefetch, Prefetch},
                      consumer_tag := ConsumerTag,
                      exclusive_consume := ExclusiveConsume,
                      args := Args},
              State = #state{user = #user{username = Username} = User,
                             authz_ctx = AuthzCtx,
                             queue_states  = QStates0}) ->
    check_resource_access(User, QRes, read, AuthzCtx),
    rabbit_amqqueue:with_exclusive_access_or_die(
      QRes, self(),
      fun(Q1) ->
              case rabbit_amqqueue:basic_consume(Q1, NoAck, self(), none, false, Prefetch,
                                                 ConsumerTag, ExclusiveConsume, Args,
                                                 undefined, Username, QStates0) of
                  {ok, QStates} ->
                      rabbit_global_counters:consumer_created(
                        State#state.cfg#cfg.proto_ver),
                      State1 = State#state{queue_states = QStates},
                      {ok, State1};
                  {error, Type, Fmt, FmtArgs} ->
                      rabbit_misc:protocol_error(Type, Fmt, FmtArgs)
              end
      end).

create_queue(Amqqueue, _State = #state{authz_ctx = AuthzCtx,
                                       user = User}) ->
    QName = amqqueue:get_name(Amqqueue),

    %% configure access to queue required for queue.declare
    ok = check_resource_access(User, QName, configure, AuthzCtx),
    rabbit_core_metrics:queue_declared(QName),
    lookup_or_declare(Amqqueue, User, AuthzCtx).

lookup_or_declare(Amqqueue, User, AuthzCtx) ->
    QName = amqqueue:get_name(Amqqueue),
    case rabbit_amqqueue:with(
           QName,
           fun(Q) ->
                   ok = rabbit_amqqueue:assert_equivalence(
                          Q,
                          amqqueue:is_durable(Amqqueue),
                          amqqueue:is_auto_delete(Amqqueue),
                          amqqueue:get_arguments(Amqqueue),
                          amqqueue:get_exclusive_owner(Amqqueue)),
                   {ok, Q}
           end) of
        {ok, Q} ->
            {existing, Q};
        {error, not_found} ->
            ok = check_dead_letter_exchange_access(
                   QName, amqqueue:get_arguments(Amqqueue), User, AuthzCtx),
            declare_queue(Amqqueue, User, AuthzCtx);
        {error, {absent, Q, Reason}} ->
            rabbit_amqqueue:absent(Q, Reason)
    end.

declare_queue(Amqqueue, User = #user{username = Username}, AuthzCtx) ->
    QName = amqqueue:get_name(Amqqueue),
    case rabbit_amqqueue:declare(QName,
                                 amqqueue:is_durable(Amqqueue),
                                 amqqueue:is_auto_delete(Amqqueue),
                                 amqqueue:get_arguments(Amqqueue),
                                 amqqueue:get_exclusive_owner(Amqqueue),
                                 Username) of
        {new, Q} when ?is_amqqueue(Q) ->
            rabbit_core_metrics:queue_created(QName),
            {new, Q};
        {existing, _} ->
            %% Declared by another client after the lookup.
            lookup_or_declare(Amqqueue, User, AuthzCtx);
        {absent, Q, Reason} ->
            rabbit_amqqueue:absent(Q, Reason);
        {error, queue_limit_exceeded, Fmt, FmtArgs} ->
            rabbit_misc:precondition_failed(Fmt, FmtArgs);
        {protocol_error, ErrType, Fmt, FmtArgs} ->
            rabbit_misc:protocol_error(ErrType, Fmt, FmtArgs);
        Other ->
            rabbit_misc:protocol_error(internal_error, "failed to declare ~ts: ~tp",
                                       [rabbit_misc:rs(QName), Other])
    end.

routing_init_state() -> sets:new([{version, 2}]).

check_internal_exchange(#exchange{name = Name, internal = true}) ->
    rabbit_misc:protocol_error(access_refused,
                               "cannot publish to internal ~ts",
                               [rabbit_misc:rs(Name)]);
check_internal_exchange(_) ->
    ok.

%% Applies the same user_id property check that the AMQP 0-9-1 and AMQP 1.0
%% publish paths already apply.
check_user_id(Message, User) ->
    case rabbit_access_control:check_user_id(Message, User) of
        ok ->
            ok;
        {refused, Reason, Args} ->
            rabbit_misc:protocol_error(access_refused, Reason, Args)
    end.

check_expiration_header(Frame) ->
    case rabbit_stomp_frame:header(Frame, ?HEADER_EXPIRATION) of
        not_found ->
            ok;
        {ok, Expiration} ->
            case rabbit_basic:parse_expiration(Expiration) of
                {ok, _} ->
                    ok;
                {error, Reason} ->
                    rabbit_misc:precondition_failed(
                      "invalid expiration '~ts': ~tp", [Expiration, Reason])
            end
    end.

check_topic_authorisation(#exchange{name = Name = #resource{virtual_host = VHost}, type = topic},
                          User = #user{username = Username},
                          RoutingKey, AuthzContext, Permission) ->
    Resource = Name#resource{kind = topic},
    VariableMap = build_topic_variable_map(AuthzContext, VHost, Username),
    Context = #{routing_key  => RoutingKey,
                variable_map => VariableMap},
    Cache = case get(topic_permission_cache) of
                undefined -> [];
                Other     -> Other
            end,
    case lists:member({Resource, Context, Permission}, Cache) of
        true  -> ok;
        false -> ok = rabbit_access_control:check_topic_access(
                        User, Resource, Permission, Context),
                 CacheTail = lists:sublist(Cache, ?MAX_PERMISSION_CACHE_SIZE-1),
                 put(topic_permission_cache, [{Resource, Context, Permission} | CacheTail])
    end;
check_topic_authorisation(_, _, _, _, _) ->
    ok.


build_topic_variable_map(AuthzContext, VHost, Username) when is_map(AuthzContext) ->
    maps:merge(AuthzContext, #{<<"vhost">> => VHost, <<"username">> => Username}).

check_vhost_exists(VHost, Username, PeerIp) ->
    case rabbit_vhost:exists(VHost) of
        true ->
            ok;
        false ->
            rabbit_core_metrics:auth_attempt_failed(PeerIp, Username, stomp),
            ?LOG_ERROR("STOMP connection failed: virtual host '~ts' does not exist",
                       [VHost]),
            {error, not_allowed, Username, VHost}
    end.

check_vhost_access(VHost, User = #user{username = Username}, PeerIp) ->
    AuthzCtx = #{},
    try rabbit_access_control:check_vhost_access(
          User, VHost, {ip, PeerIp}, AuthzCtx) of
        ok ->
            {ok, AuthzCtx}
    catch exit:#amqp_error{name = not_allowed} ->
            rabbit_core_metrics:auth_attempt_failed(PeerIp, Username, stomp),
            ?LOG_ERROR("STOMP connection failed: access refused for user '~ts' to vhost '~ts'",
                       [Username, VHost]),
            {error, not_allowed, Username, VHost}
    end.

check_node_connection_limit() ->
    case application:get_env(?APP_NAME, max_connections, infinity) of
        infinity ->
            ok;
        Limit when is_integer(Limit) andalso Limit >= 0 ->
            PgScope = persistent_term:get(?PG_SCOPE),
            %% ETS table size equals the count of live local connections;
            %% see register_connection/0. Caller has not joined yet, so `>=`.
            case ets:info(PgScope, size) of
                N when is_integer(N) andalso N >= Limit ->
                    ?LOG_ERROR("STOMP connection failed: node connection limit ~b is reached",
                               [Limit]),
                    {error, node_connection_limit_exceeded};
                N when is_integer(N) ->
                    ok;
                Other ->
                    ?LOG_WARNING("STOMP pg scope ETS table '~ts' size is ~tp",
                                 [PgScope, Other]),
                    ok
            end;
        _ ->
            ok
    end.

register_connection() ->
    ok = pg:join(persistent_term:get(?PG_SCOPE), self(), self()).

check_vhost_connection_limit(VHost) ->
    case rabbit_vhost_limit:is_over_connection_limit(VHost) of
        false ->
            ok;
        {true, Limit} ->
            ?LOG_ERROR("STOMP connection failed: connection limit ~p is reached for vhost '~s'",
                       [Limit, VHost]),
            {error, quota_exceeded}
    end.

check_user_connection_limit(Username) ->
    case rabbit_auth_backend_internal:is_over_connection_limit(Username) of
        false ->
            ok;
        {true, Limit} ->
            ?LOG_ERROR("STOMP connection failed: connection limit ~p is reached for user '~ts'",
                       [Limit, Username]),
            {error, user_quota_exceeded}
    end.

check_user_loopback(Username, PeerIp) ->
    case rabbit_access_control:check_user_loopback(Username, PeerIp) of
        ok ->
            ok;
        not_allowed ->
            rabbit_core_metrics:auth_attempt_failed(PeerIp, Username, stomp),
            {error, not_loopback, Username}
    end.

erase_queue_stats(QName) ->
    rabbit_core_metrics:channel_queue_down({self(), QName}),
    erase({queue_stats, QName}),
    [begin
         rabbit_core_metrics:channel_queue_exchange_down({self(), QX}),
         erase({queue_exchange_stats, QX})
     end || {{queue_exchange_stats, QX = {QName0, _}}, _} <- get(),
            QName0 =:= QName].
