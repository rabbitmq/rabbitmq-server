%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_channel).

%% rabbit_channel processes represent an AMQP 0-9-1 channels.
%%
%% Connections parse protocol frames coming from clients and
%% dispatch them to channel processes.
%% Channels are responsible for implementing the logic behind
%% the various protocol methods, involving other processes as
%% needed:
%%
%%  * Routing messages (using functions in various exchange type
%%    modules) to queue processes.
%%  * Managing queues, exchanges, and bindings.
%%  * Keeping track of consumers
%%  * Keeping track of unacknowledged deliveries to consumers
%%  * Keeping track of publisher confirms
%%  * Transaction management
%%  * Authorisation (enforcing permissions)
%%  * Publishing trace events if tracing is enabled
%%
%% Every channel has a number of dependent processes:
%%
%%  * A writer which is responsible for sending frames to clients.
%%  * A limiter which controls how many messages can be delivered
%%    to consumers according to active QoS prefetch and internal
%%    flow control logic.
%%
%% Channels are also aware of their connection's queue collector.
%% When a queue is declared as exclusive on a channel, the channel
%% will notify queue collector of that queue.

-include_lib("kernel/include/logger.hrl").

-include_lib("rabbit_common/include/rabbit_framing.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbit_common/include/rabbit_misc.hrl").
-include_lib("rabbit_common/include/logging.hrl").
-include_lib("kernel/include/logger.hrl").

-include("amqqueue.hrl").

-behaviour(gen_server).

-export([start_link/10, start_link/11, flush/1, shutdown/1]).
-export([send_command/2, message_too_large/4]).
-export([list/0, info_keys/0, info/1, info/2, info_all/0, info_all/1,
         emit_info_all/4, info_local/1]).
-export([refresh_config_local/0]).
-export([refresh_interceptors/0]).
-export([force_event_refresh/1]).
-export([update_user_state/2]).

-export([init/1, terminate/2, code_change/3, handle_call/3, handle_cast/2,
         handle_info/2, format_status/1]).

%% Internal
-export([list_local/0, emit_info_local/3]).
-export([is_local/1]).

-ifdef(TEST).
-export([server_cancelled_consumers/1]).
-endif.
-export([get_vhost/1, get_user/1]).
%% For testing
-export([build_topic_variable_map/3]).
-export([list_queue_states/1]).

%% Mgmt HTTP API refactor
-export([handle_method/6,
         binding_action/4]).

-import(rabbit_misc, [maps_put_truthy/3]).

-record(conf, {
          %% starting | running | flow | closing
          state,
          %% channel number
          channel,
          %% reader process
          reader_pid,
          %% writer process
          writer_pid,
          %%
          conn_pid,
          %% same as reader's name, see #v1.name
          %% in rabbit_reader
          conn_name,
          %% same as #v1.user in the reader, used in
          %% authorisation checks
          user,
          virtual_host,
          %% when queue.bind's queue field is empty,
          %% this name will be used instead
          most_recently_declared_queue,
          %% when a queue is declared as exclusive, queue
          %% collector must be notified.
          %% see rabbit_queue_collector for more info.
          queue_collector_pid,

          %% same as capabilities in the reader
          capabilities,
          trace_state :: rabbit_trace:state(),
          consumer_prefetch,
          consumer_timeout,
          authz_context,
          max_consumers,  % taken from rabbit.consumer_max_per_channel
          max_tx_messages,  % taken from rabbit.channel_tx_message_max
          %% defines how ofter gc will be executed
          writer_gc_threshold,
          msg_interceptor_ctx :: rabbit_msg_interceptor:context()
         }).

-record(pending_ack, {
                      %% delivery identifier used by clients
                      %% to acknowledge and reject deliveries
                      delivery_tag,
                      %% consumer tag
                      tag,
                      delivered_at :: integer(),
                      %% queue name
                      queue,
                      %% message ID used by queue and message store implementations
                      msg_id
                    }).

-record(direct_reply, {
          consumer_tag :: rabbit_types:ctag(),
          queue :: rabbit_misc:resource_name()
         }).

-record(ch, {cfg :: #conf{},
             %% limiter state, see rabbit_limiter
             limiter,
             %% none | {Msgs, Acks} | committing | failed |
             tx,
             %% (consumer) delivery tag sequence
             next_tag,
             %% messages pending consumer acknowledgement
             unacked_message_q,
             %% a map of consumer tags to
             %% consumer details: #amqqueue record, acknowledgement mode,
             %% consumer exclusivity, etc
             consumer_mapping,
             %% a map of queue names to consumer tag lists
             queue_consumers,
             %% timer used to emit statistics
             stats_timer,
             %% are publisher confirms enabled for this channel?
             confirm_enabled,
             %% publisher confirm delivery tag sequence
             publish_seqno,
             %% an unconfirmed_messages data structure used to track unconfirmed
             %% (to publishers) messages
             unconfirmed,
             %% a list of tags for published messages that were
             %% delivered but are yet to be confirmed to the client
             confirmed,
             %% a list of tags for published messages that were
             %% rejected but are yet to be sent to the client
             rejected,
             direct_reply :: none | #direct_reply{},
             %% see rabbitmq-server#114
             delivery_flow :: flow | noflow,
             interceptor_state,
             queue_states,
             tick_timer,
             publishing_mode = false :: boolean(),
             %% consumers cancelled at the queue for a delivery timeout, kept until the
             %% client's `basic.cancel_ok` or the timer, for clients that never send one
             pending_consumer_cancels = #{} :: #{rabbit_types:ctag() => reference()},
             %% consumers the server cancelled while the queue still had deliveries
             %% checked out to them, by the message ids of those deliveries, so
             %% that one of them timing out does not close the channel
             server_cancelled_consumers = #{} :: #{{rabbit_amqqueue:name(), rabbit_types:ctag()} =>
                                                       sets:set(term())},
             %% delivery tags of deliveries the queue returned after a consumer
             %% timeout; listed so that a late settlement is not an unknown tag,
             %% but never settled with the queue, where the message id can name a
             %% newer delivery to a consumer resubscribed with the same tag
             released_deliveries = #{} :: #{non_neg_integer() => true},
             %% delivery timeouts for consumers whose `basic.consume_ok` the queue
             %% has not sent yet, handled once it is, so that a `basic.cancel`
             %% never precedes it
             awaiting_consume_ok = #{} :: #{rabbit_types:ctag() =>
                                                [{rabbit_amqqueue:name(), [term()]}]},
             pending_replies = {0, 0} :: {non_neg_integer(), non_neg_integer()} | untracked,
             coalescing_confirms = false :: boolean()
            }).

-define(QUEUE, lqueue).

-define(MAX_PERMISSION_CACHE_SIZE, 12).

%% A transaction's publishes are buffered in the channel process until
%% tx.commit, with none of the credit-flow backpressure that applies
%% outside a transaction; this bounds that buffer.
-define(MAX_CHANNEL_TX_MESSAGES, 10_000).

-define(MAX_PENDING_REPLIES, 4_000).
-define(MIN_MAX_PENDING_REPLY_BYTES, 33_554_432).

-define(REFRESH_TIMEOUT, 15000).

-define(CONSUMER_CANCEL_OK_TIMEOUT, 10_000).

-define(CLOSE_OK_TIMEOUT, 5_000).

-define(STATISTICS_KEYS,
        [reductions,
         pid,
         transactional,
         confirm,
         consumer_count,
         messages_unacknowledged,
         messages_unconfirmed,
         messages_uncommitted,
         acks_uncommitted,
         pending_raft_commands,
         cached_segments,
         prefetch_count,
         state,
         garbage_collection]).


-define(CREATION_EVENT_KEYS,
        [pid,
         name,
         connection,
         number,
         user,
         vhost,
         user_who_performed_action]).

-define(INFO_KEYS, ?CREATION_EVENT_KEYS ++ ?STATISTICS_KEYS -- [pid]).

-define(INCR_STATS(Type, Key, Inc, Measure, State),
        case rabbit_event:stats_level(State, #ch.stats_timer) of
            fine ->
                rabbit_core_metrics:channel_stats(Type, Measure, {self(), Key}, Inc),
                %% Keys in the process dictionary are used to clean up the core metrics
                put({Type, Key}, none);
            _ ->
                ok
        end).

-define(INCR_STATS(Type, Key, Inc, Measure),
        begin
            rabbit_core_metrics:channel_stats(Type, Measure, {self(), Key}, Inc),
            %% Keys in the process dictionary are used to clean up the core metrics
            put({Type, Key}, none)
        end).

-define(HIBERNATE_AFTER, 6_000).

%%----------------------------------------------------------------------------

-export_type([channel_number/0]).

-type channel_number() :: rabbit_types:channel_number().

-export_type([channel/0]).

-type channel() :: #ch{}.

%%----------------------------------------------------------------------------

-rabbit_deprecated_feature(
   {global_qos,
    #{deprecation_phase => denied_by_default,
      doc_url => "https://blog.rabbitmq.com/posts/2021/08/4.0-deprecation-announcements/#removal-of-global-qos"
     }}).

-spec start_link
        (channel_number(), pid(), pid(), pid(), string(),
         rabbit_types:user(), rabbit_types:vhost(), rabbit_framing:amqp_table(),
         pid(), pid()) ->
            rabbit_types:ok_pid_or_error().

start_link(Channel, ReaderPid, WriterPid, ConnPid, ConnName, User,
           VHost, Capabilities, CollectorPid, Limiter) ->
    start(Channel, ReaderPid, WriterPid, ConnPid, ConnName, User,
          VHost, Capabilities, CollectorPid, Limiter, undefined, {0, 0}).

-spec start_link
        (channel_number(), pid(), pid(), pid(), string(),
         rabbit_types:user(), rabbit_types:vhost(), rabbit_framing:amqp_table(),
         pid(), pid(), any()) ->
            rabbit_types:ok_pid_or_error().

start_link(Channel, ReaderPid, WriterPid, ConnPid, ConnName, User,
           VHost, Capabilities, CollectorPid, Limiter, AmqpParams) ->
    start(Channel, ReaderPid, WriterPid, ConnPid, ConnName, User,
          VHost, Capabilities, CollectorPid, Limiter, AmqpParams, untracked).

start(Channel, ReaderPid, WriterPid, ConnPid, ConnName, User,
      VHost, Capabilities, CollectorPid, Limiter, AmqpParams, PendingReplies) ->
    gen_server:start_link(
      ?MODULE, [Channel, ReaderPid, WriterPid, ConnPid, ConnName,
                User, VHost, Capabilities, CollectorPid, Limiter, AmqpParams,
                PendingReplies], []).

-spec flush(pid()) -> 'ok'.

flush(Pid) ->
    gen_server:call(Pid, flush, infinity).

-spec shutdown(pid()) -> 'ok'.

shutdown(Pid) ->
    gen_server:cast(Pid, terminate).

-spec send_command(pid(), rabbit_framing:amqp_method_record()) -> 'ok'.

send_command(Pid, Msg) ->
    gen_server:cast(Pid,  {command, Msg}).

-spec message_too_large(pid(), rabbit_framing:amqp_method_record(),
                        non_neg_integer(), pos_integer()) -> 'ok'.

message_too_large(Pid, Method, Size, MaxMessageSize) ->
    gen_server:cast(Pid, {message_too_large, Method, Size, MaxMessageSize}).

-spec list() -> [pid()].

list() ->
    Nodes = rabbit_nodes:list_running(),
    rabbit_misc:append_rpc_all_nodes(Nodes, rabbit_channel, list_local, [], ?RPC_TIMEOUT).

-spec list_local() -> [pid()].

list_local() ->
    try pg:which_groups(pg_scope())
    catch error:badarg -> []
    end.

-spec info_keys() -> rabbit_types:info_keys().

info_keys() -> ?INFO_KEYS.

-spec info(pid()) -> rabbit_types:infos().

info(Pid) ->
    {Timeout, Deadline} = get_operation_timeout_and_deadline(),
    try
        case gen_server:call(Pid, {info, Deadline}, Timeout) of
            {ok, Res}      -> Res;
            {error, Error} -> throw(Error)
        end
    catch
        exit:{timeout, _} ->
            ?LOG_ERROR("Timed out getting channel ~tp info", [Pid]),
            throw(timeout)
    end.

-spec info(pid(), rabbit_types:info_keys()) -> rabbit_types:infos().

info(Pid, Items) ->
    {Timeout, Deadline} = get_operation_timeout_and_deadline(),
    try
        case gen_server:call(Pid, {{info, Items}, Deadline}, Timeout) of
            {ok, Res}      -> Res;
            {error, Error} -> throw(Error)
        end
    catch
        exit:{timeout, _} ->
            ?LOG_ERROR("Timed out getting channel ~tp info", [Pid]),
            throw(timeout)
    end.

-spec info_all() -> [rabbit_types:infos()].

info_all() ->
    rabbit_misc:filter_exit_map(fun (C) -> info(C) end, list()).

-spec info_all(rabbit_types:info_keys()) -> [rabbit_types:infos()].

info_all(Items) ->
    rabbit_misc:filter_exit_map(fun (C) -> info(C, Items) end, list()).

info_local(Items) ->
    rabbit_misc:filter_exit_map(fun (C) -> info(C, Items) end, list_local()).

emit_info_all(Nodes, Items, Ref, AggregatorPid) ->
    Pids = [ spawn_link(Node, rabbit_channel, emit_info_local, [Items, Ref, AggregatorPid]) || Node <- Nodes ],
    rabbit_control_misc:await_emitters_termination(Pids).

emit_info_local(Items, Ref, AggregatorPid) ->
    emit_info(list_local(), Items, Ref, AggregatorPid).

emit_info(PidList, InfoItems, Ref, AggregatorPid) ->
    rabbit_control_misc:emitting_map_with_exit_handler(
      AggregatorPid, Ref, fun(C) -> info(C, InfoItems) end, PidList).

-spec refresh_config_local() -> 'ok'.

refresh_config_local() ->
    _ = rabbit_misc:upmap(
      fun (C) ->
        try
          gen_server:call(C, refresh_config, infinity)
        catch _:Reason ->
          ?LOG_ERROR("Failed to refresh channel config "
                     "for channel ~tp. Reason ~tp",
                     [C, Reason])
        end
      end,
      list_local()),
    ok.

refresh_interceptors() ->
    _ = rabbit_misc:upmap(
      fun (C) ->
        try
          gen_server:call(C, refresh_interceptors, ?REFRESH_TIMEOUT)
        catch _:Reason ->
          ?LOG_ERROR("Failed to refresh channel interceptors "
                     "for channel ~tp. Reason ~tp",
                     [C, Reason])
        end
      end,
      list_local()),
    ok.

-spec force_event_refresh(reference()) -> 'ok'.

% Note: https://www.pivotaltracker.com/story/show/166962656
% This event is necessary for the stats timer to be initialized with
% the correct values once the management agent has started
force_event_refresh(Ref) ->
    [gen_server:cast(C, {force_event_refresh, Ref}) || C <- list()],
    ok.

list_queue_states(Pid) ->
    gen_server:call(Pid, list_queue_states).

-spec update_user_state(pid(), rabbit_types:user()) -> 'ok' | {error, channel_terminated}.

update_user_state(Pid, UserState) when is_pid(Pid) ->
    case erlang:is_process_alive(Pid) of
        true  -> Pid ! {update_user_state, UserState},
                 ok;
        false -> {error, channel_terminated}
    end.

%%---------------------------------------------------------------------------

-spec is_local(pid()) -> boolean().
is_local(Pid) ->
    pg:get_local_members(pg_scope(), Pid) =/= [].

-spec pg_scope() -> atom().
pg_scope() ->
    rabbit:pg_scope_amqp091_channel().

init([Channel, ReaderPid, WriterPid, ConnPid, ConnName, User, VHost,
      Capabilities, CollectorPid, LimiterPid, AmqpParams, PendingReplies]) ->
    process_flag(trap_exit, true),
    rabbit_process_flag:adjust_for_message_handling_proc(),
    logger:set_process_metadata(#{domain => ?RMQLOG_DOMAIN_CHAN}),

    ?LG_PROCESS_TYPE(channel),
    ?store_proc_name({ConnName, Channel}),
    ok = pg:join(pg_scope(), self(), self()),
    Flow = case rabbit_misc:get_env(rabbit, classic_queue_flow_control, true) of
             true   -> flow;
             false  -> noflow
           end,
    {ok, {Global0, Prefetch}} = application:get_env(rabbit, default_consumer_prefetch),
    Limiter0 = rabbit_limiter:new(LimiterPid),
    Global = Global0 andalso is_global_qos_permitted(),
    Limiter = case {Global, Prefetch} of
                  {true, 0} ->
                      rabbit_limiter:unlimit_prefetch(Limiter0);
                  {true, _} ->
                      rabbit_limiter:limit_prefetch(Limiter0, Prefetch, 0);
                  _ ->
                      Limiter0
              end,
    %% Process dictionary is used here because permission cache already uses it. MK.
    put(permission_cache_can_expire, rabbit_access_control:permission_cache_can_expire(User)),
    ConsumerTimeout = get_consumer_timeout(),
    OptionalVariables = extract_variable_map_from_amqp_params(AmqpParams),
    {ok, GCThreshold} = application:get_env(rabbit, writer_gc_threshold),
    MaxConsumers = application:get_env(rabbit, consumer_max_per_channel, infinity),
    MaxTxMessages = application:get_env(rabbit, channel_tx_message_max,
                                         ?MAX_CHANNEL_TX_MESSAGES),
    MsgIcptCtx = #{protocol => amqp091,
                   vhost => VHost,
                   username => User#user.username,
                   connection_name => ConnName},
    State = #ch{cfg = #conf{state = starting,
                            channel = Channel,
                            reader_pid = ReaderPid,
                            writer_pid = WriterPid,
                            conn_pid = ConnPid,
                            conn_name = ConnName,
                            user = User,
                            virtual_host = VHost,
                            most_recently_declared_queue = <<>>,
                            queue_collector_pid = CollectorPid,
                            capabilities = Capabilities,
                            trace_state = rabbit_trace:init(VHost),
                            consumer_prefetch = Prefetch,
                            consumer_timeout = ConsumerTimeout,
                            authz_context = OptionalVariables,
                            max_consumers = MaxConsumers,
                            max_tx_messages = MaxTxMessages,
                            writer_gc_threshold = GCThreshold,
                            msg_interceptor_ctx = MsgIcptCtx},
                limiter = Limiter,
                tx                      = none,
                next_tag                = 1,
                unacked_message_q       = ?QUEUE:new(),
                consumer_mapping        = #{},
                queue_consumers         = #{},
                confirm_enabled         = false,
                publish_seqno           = 1,
                unconfirmed             = rabbit_confirms:init(),
                rejected                = [],
                confirmed               = [],
                direct_reply            = none,
                delivery_flow           = Flow,
                interceptor_state       = undefined,
                queue_states            = rabbit_queue_type:init(),
                pending_replies         = PendingReplies
               },
    State1 = State#ch{
               interceptor_state = rabbit_channel_interceptor:init(State)},
    State2 = rabbit_event:init_stats_timer(State1, #ch.stats_timer),
    Infos = infos(?CREATION_EVENT_KEYS, State2),
    rabbit_core_metrics:channel_created(self(), Infos),
    rabbit_event:notify(channel_created, Infos),
    rabbit_event:if_enabled(State2, #ch.stats_timer,
                            fun() -> emit_stats(State2) end),
    put_operation_timeout(),
    State3 = init_tick_timer(State2),
    {ok, State3, ?HIBERNATE_AFTER}.

handle_call(flush, _From, State) ->
    reply(ok, State);

handle_call({info, Deadline}, _From, State) ->
    try
        reply({ok, infos(?INFO_KEYS, Deadline, State)}, State)
    catch
        Error ->
            reply({error, Error}, State)
    end;

handle_call({{info, Items}, Deadline}, _From, State) ->
    try
        reply({ok, infos(Items, Deadline, State)}, State)
    catch
        Error ->
            reply({error, Error}, State)
    end;

handle_call({has_state, #resource{virtual_host = Vhost,
                                  name = Name}, rabbit_volatile_queue},
            _From,
            #ch{cfg = #conf{virtual_host = Vhost},
                direct_reply = #direct_reply{queue = Name}} = State) ->
    reply(true, State);
handle_call({has_state, _QName, _QType}, _From, State) ->
    reply(false, State);

handle_call(refresh_config, _From,
            State = #ch{cfg = #conf{virtual_host = VHost} = Cfg}) ->
    reply(ok, State#ch{cfg = Cfg#conf{trace_state = rabbit_trace:init(VHost)}});

handle_call(refresh_interceptors, _From, State) ->
    IState = rabbit_channel_interceptor:init(State),
    reply(ok, State#ch{interceptor_state = IState});

handle_call(list_queue_states, _From, State = #ch{queue_states = QueueStates}) ->
    %% For testing of cleanup only
    %% HACK
    reply(maps:keys(element(2, QueueStates)), State);

handle_call(_Request, _From, State) ->
    noreply(State).

handle_cast({method, Method, Content, Flow},
            State = #ch{cfg = #conf{reader_pid = Reader},
                        interceptor_state = IState}) ->
    case Flow of
        %% We are going to process a message from the rabbit_reader
        %% process, so here we ack it. In this case we are accessing
        %% the rabbit_channel process dictionary.
        flow   -> credit_flow:ack(Reader);
        noflow -> ok
    end,
    try
        ok = check_pending_replies(State),
        handle_method(rabbit_channel_interceptor:intercept_in(
                        expand_shortcuts(Method, State), Content, IState),
                      State)
    of
        {reply, Reply, NewState} ->
            noreply(send_reply(Reply, NewState));
        {noreply, NewState} ->
            noreply(NewState);
        stop ->
            {stop, normal, State}
    catch
        exit:Reason = #amqp_error{} ->
            MethodName = rabbit_misc:method_record_type(Method),
            handle_exception(Reason#amqp_error{method = MethodName}, State);
        _:Reason:Stacktrace ->
            {stop, {Reason, Stacktrace}, State}
    end;

handle_cast({message_too_large, _Method, _Size, _MaxMessageSize},
            State = #ch{cfg = #conf{state = closing}}) ->
    noreply(State);
handle_cast({message_too_large, Method, Size, MaxMessageSize}, State) ->
    rabbit_global_counters:messages_received(amqp091, 1),
    Error = message_too_large_error(Size, MaxMessageSize),
    MethodName = rabbit_misc:method_record_type(Method),
    handle_exception(Error#amqp_error{method = MethodName}, State);

handle_cast(ready_for_close,
            State = #ch{cfg = #conf{state = closing,
                                    writer_pid = WriterPid}}) ->
    try
        ok = rabbit_writer:send_command_sync_timeout(
               WriterPid, #'channel.close_ok'{}, ?CLOSE_OK_TIMEOUT)
    catch
        _Class:Reason ->
            ?LOG_DEBUG("Failed to send 'channel.close_ok' on a terminating connection, reason: ~tp", [Reason])
    end,
    {stop, normal, State};

handle_cast(terminate, State = #ch{cfg = #conf{writer_pid = WriterPid}}) ->
    try
       ok = rabbit_writer:flush(WriterPid)
    catch
        _Class:Reason ->
            ?LOG_DEBUG("Failed to flush pending writes on a terminating connection, reason: ~tp", [Reason])
    end,
    {stop, normal, State};

handle_cast({command, #'basic.consume_ok'{consumer_tag = CTag} = Msg},
            #ch{consumer_mapping = CMap} = State)
  when is_map_key(CTag, CMap) ->
    noreply(handle_held_timeouts(CTag, consumer_monitor(CTag, send_reply(Msg, State))));
handle_cast({command, #'basic.consume_ok'{consumer_tag = CTag}}, State) ->
    %% a consumer was not found so just ignore this
    noreply(handle_held_timeouts(CTag, State));
handle_cast({command, Msg}, State) ->
    noreply(send_reply(Msg, State));

handle_cast({deliver_reply, _, _}, State) ->
    noreply(State);

% Note: https://www.pivotaltracker.com/story/show/166962656
% This event is necessary for the stats timer to be initialized with
% the correct values once the management agent has started
handle_cast({force_event_refresh, Ref}, State) ->
    rabbit_event:notify(channel_created, infos(?CREATION_EVENT_KEYS, State),
                        Ref),
    noreply(rabbit_event:init_stats_timer(State, #ch.stats_timer));

handle_cast({queue_event, QName, Evt},
            #ch{queue_states = QueueStates0} = State0) ->
    case rabbit_queue_type:handle_event(QName, Evt, QueueStates0) of
        {ok, QState1, Actions} ->
            State1 = State0#ch{queue_states = QState1},
            State = handle_queue_actions(Actions, State1),
            noreply_coalesce(State);
        {eol, Actions} ->
            State = handle_queue_actions(Actions, State0),
            handle_eol(QName, State);
        {protocol_error, Type, Reason, ReasonArgs} ->
            rabbit_misc:protocol_error(Type, Reason, ReasonArgs)
    end.

handle_info({writer_acks, WriterPid, Count, Bytes},
            State = #ch{cfg = #conf{writer_pid = WriterPid},
                        pending_replies = {PendingCount, PendingBytes}}) ->
    noreply(State#ch{pending_replies = {PendingCount - Count,
                                        PendingBytes - Bytes}});
handle_info({bump_credit, Msg}, State) ->
    %% A rabbit_amqqueue_process is granting credit to our channel. If
    %% our channel was being blocked by this process, and no other
    %% process is blocking our channel, then this channel will be
    %% unblocked. This means that any credit that was deferred will be
    %% sent to rabbit_reader processs that might be blocked by this
    %% particular channel.
    credit_flow:handle_bump_msg(Msg),
    noreply(State);

%% Both `noreply_coalesce/1` and the idle timeout use the
%% legacy `gen_server` time-out, which is delivered as `timeout`.
handle_info(timeout, #ch{coalescing_confirms = true} = State) ->
    noreply(State);
handle_info(timeout, State) ->
    hibernate(State);

handle_info(emit_stats, State) ->
    emit_stats(State),
    State1 = rabbit_event:reset_stats_timer(State, #ch.stats_timer),
    %% NB: don't call noreply/1 since we don't want to kick off the
    %% stats timer.
    {noreply, send_confirms_and_nacks(not_coalescing(State1)), ?HIBERNATE_AFTER};

handle_info({{'DOWN', QName}, _MRef, process, QPid, Reason},
            #ch{queue_states = QStates0} = State0) ->
    credit_flow:peer_down(QPid),
    case rabbit_queue_type:handle_down(QPid, QName, Reason, QStates0) of
        {ok, QState1, Actions} ->
            State1 = State0#ch{queue_states = QState1},
            State = handle_queue_actions(Actions, State1),
            noreply_coalesce(State);
        {eol, QState1, QRef} ->
            State = State0#ch{queue_states = QState1},
            handle_eol(QRef, State)
    end;

handle_info({'DOWN', _MRef, process, Pid, normal}, State) ->
    ?LOG_DEBUG("Process ~0p monitored by channel ~0p exited", [Pid, self()]),
    noreply(State);

%% `erpc` encodes a successful return as `{Ref, return, Value}` and the spawned
%% helper exits with that reason; ignore it rather than crashing the channel.
handle_info({'EXIT', _Pid, {Ref, return, _}}, State) when is_reference(Ref) ->
    noreply(State);
handle_info({'EXIT', _Pid, Reason}, State) ->
    {stop, Reason, State};

handle_info({{Ref, Node}, LateAnswer},
            State = #ch{cfg = #conf{channel = Channel}})
  when is_reference(Ref) ->
    ?LOG_WARNING("Channel ~tp ignoring late answer ~tp from ~tp",
                 [Channel, LateAnswer, Node]),
    noreply(State);

handle_info({timeout, TRef, {consumer_cancel_ok_timeout, CTag}},
            #ch{pending_consumer_cancels = Pending} = State) ->
    case Pending of
        #{CTag := TRef} ->
            {noreply, State1} = cancel_consumer(CTag, true, undefined, State),
            noreply(State1);
        _ ->
            noreply(State)
    end;
handle_info(tick, #ch{} = State0) ->
    case get(permission_cache_can_expire) of
      true  ->
            ok = clear_permission_cache();
      _ ->
            ok
    end,
    noreply(reset_tick_timer(State0));
handle_info({update_user_state, User}, State = #ch{cfg = Cfg}) ->
    ok = clear_permission_cache(),
    State1 = State#ch{cfg = Cfg#conf{user = User}},
    noreply(recheck_consumers(State1)).

hibernate(State0) ->
    ok = clear_permission_cache(),
    State = cancel_tick_timer(State0),
    rabbit_event:if_enabled(
      State, #ch.stats_timer,
      fun () -> emit_stats(State,
                           [{idle_since,
                             os:system_time(millisecond)}])
      end),
    {noreply, rabbit_event:stop_stats_timer(State, #ch.stats_timer), hibernate}.

terminate(_Reason,
          State = #ch{cfg = #conf{user = #user{username = Username}},
                      consumer_mapping = CM,
                      queue_states = QueueCtxs}) ->
    try
        rabbit_queue_type:close(QueueCtxs),
        {_Res, _State1} = notify_queues(State),
        rabbit_event:if_enabled(State, #ch.stats_timer,
                                fun() -> emit_stats(State) end),
        [delete_stats(Tag) || {Tag, _} <- get()],
        maybe_decrease_global_publishers(State),
        maps:foreach(
          fun (_, _) ->
                  rabbit_global_counters:consumer_deleted(amqp091)
          end, CM),
        rabbit_core_metrics:channel_closed(self()),
        rabbit_event:notify(channel_closed, [{pid, self()},
                                             {user_who_performed_action, Username},
                                             {consumer_count, maps:size(CM)}]),
        case rabbit_confirms:size(State#ch.unconfirmed) of
            0 -> ok;
            NumConfirms ->
                ?LOG_WARNING("Channel is stopping with ~b pending publisher confirms",
                                   [NumConfirms])
        end
    catch
        _Class:Reason ->
            ?LOG_WARNING("Channel ~tp termination cleanup failed with reason: ~tp",
                         [self(), Reason])
    end.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

format_status(#{state := #ch{unacked_message_q = UAMQ} = State} = Status) ->
    case application:get_env(rabbit, summarize_process_state_when_logged, false) of
        true ->
            Msg = io_lib:format("unacked_message_q (~b elements) (truncated)",
                                [?QUEUE:len(UAMQ)]),
            Status#{state := State#ch{unacked_message_q =
                                          rabbit_data_coercion:to_utf8_binary(Msg)}};
        false ->
            Status
    end.

get_consumer_timeout() ->
    case application:get_env(rabbit, consumer_timeout) of
        {ok, MS} when is_integer(MS) ->
            MS;
        _ ->
            undefined
    end.

%%---------------------------------------------------------------------------

reply(Reply, NewState) -> {reply, Reply, next_state(NewState), ?HIBERNATE_AFTER}.

noreply(NewState) -> {noreply, next_state(NewState), ?HIBERNATE_AFTER}.

next_state(State) ->
    ensure_timers(send_confirms_and_nacks(not_coalescing(State))).

noreply_coalesce(#ch{confirmed = [], rejected = []} = State) ->
    {noreply, ensure_timers(not_coalescing(State)), ?HIBERNATE_AFTER};
noreply_coalesce(#ch{} = State) ->
    % Immediately process 'timeout' info message
    {noreply, ensure_timers(State#ch{coalescing_confirms = true}), 0}.

not_coalescing(#ch{coalescing_confirms = false} = State) ->
    State;
not_coalescing(State) ->
    State#ch{coalescing_confirms = false}.

ensure_timers(State) ->
    init_tick_timer(ensure_stats_timer(State)).

ensure_stats_timer(State) ->
    rabbit_event:ensure_stats_timer(State, #ch.stats_timer, emit_stats).

return_ok(State, true, _Msg)  -> {noreply, State};
return_ok(State, false, Msg)  -> {reply, Msg, State}.

ok_msg(true, _Msg) -> undefined;
ok_msg(false, Msg) -> Msg.

send(_Command, #ch{cfg = #conf{state = closing}}) ->
    ok;
send(Command, #ch{cfg = #conf{writer_pid = WriterPid}}) ->
    ok = rabbit_writer:send_command(WriterPid, Command).

send_reply(Reply, State = #ch{pending_replies = untracked}) ->
    ok = send(Reply, State),
    State;
send_reply(_Reply, State = #ch{cfg = #conf{state = closing}}) ->
    State;
send_reply(Reply, State = #ch{cfg = #conf{writer_pid = WriterPid},
                              pending_replies = {Count, Bytes}}) ->
    ok = rabbit_writer:send_command_and_ack(WriterPid, Reply),
    State#ch{pending_replies = {Count + 1, Bytes}}.

send_reply(Reply, Content, State = #ch{cfg = #conf{writer_pid = WriterPid},
                                       pending_replies = untracked}) ->
    ok = rabbit_writer:send_command(WriterPid, Reply, Content),
    State;
send_reply(Reply, Content, State = #ch{cfg = #conf{writer_pid = WriterPid},
                                       pending_replies = {Count, Bytes}}) ->
    ok = rabbit_writer:send_command_and_ack(WriterPid, Reply, Content),
    State#ch{pending_replies = {Count + 1,
                                Bytes + rabbit_writer:content_size(Content)}}.

check_pending_replies(#ch{pending_replies = {Count, Bytes}})
  when Count >= ?MAX_PENDING_REPLIES ->
    pending_replies_error(Count, Bytes);
check_pending_replies(#ch{pending_replies = {Count, Bytes}})
  when Bytes >= ?MIN_MAX_PENDING_REPLY_BYTES ->
    MaxBytes = max(?MIN_MAX_PENDING_REPLY_BYTES,
                   2 * persistent_term:get(max_message_size)),
    case Bytes >= MaxBytes of
        true -> pending_replies_error(Count, Bytes);
        false -> ok
    end;
check_pending_replies(_State) ->
    ok.

-spec pending_replies_error(non_neg_integer(), non_neg_integer()) -> no_return().
pending_replies_error(Count, Bytes) ->
    rabbit_misc:protocol_error(
      resource_error,
      "~B replies (~B bytes) are pending delivery to the client",
      [Count, Bytes]).

format_soft_error(#amqp_error{name = N, explanation = E, method = M}) ->
    io_lib:format("operation ~ts caused a channel exception ~ts: ~ts", [M, N, E]).

handle_exception(Reason, State = #ch{cfg = #conf{channel = Channel,
                                                 writer_pid = WriterPid,
                                                 reader_pid = ReaderPid,
                                                 conn_pid = ConnPid,
                                                 conn_name = ConnName,
                                                 virtual_host = VHost,
                                                 user = User
                                                } = _Cfg}) ->
    %% something bad's happened: notify_queues may not be 'ok'
    {_Result, State1} = notify_queues(State),
    case rabbit_binary_generator:map_exception(Channel, Reason) of
        {Channel, CloseMethod} ->
            ?LOG_ERROR(
                "Channel error on connection ~tp (~ts, vhost: '~ts',"
                " user: '~ts'), channel ~tp:~n~ts",
                [ConnPid, ConnName, VHost, User#user.username,
                 Channel, format_soft_error(Reason)]),
            ok = rabbit_writer:send_command(WriterPid, CloseMethod),
            % {noreply, State1#ch{cfg = Cfg#conf{state = closing}}};
            {noreply, State1};
        {0, _} ->
            ReaderPid ! {channel_exit, Channel, Reason},
            {stop, normal, State1}
    end.

return_queue_declare_ok(#resource{name = ActualName},
                        NoWait, MessageCount, ConsumerCount,
                        #ch{cfg = Cfg} = State) ->
    return_ok(State#ch{cfg = Cfg#conf{most_recently_declared_queue = ActualName}},
              NoWait, #'queue.declare_ok'{queue          = ActualName,
                                          message_count  = MessageCount,
                                          consumer_count = ConsumerCount}).

check_resource_access(User, Resource, Perm, Context) ->
    V = {Resource, Context, Perm},

    Cache = case get(permission_cache) of
                undefined -> [];
                Other     -> Other
            end,
    case lists:member(V, Cache) of
        true  -> ok;
        false -> ok = rabbit_access_control:check_resource_access(
                        User, Resource, Perm, Context),
                 CacheTail = lists:sublist(Cache, ?MAX_PERMISSION_CACHE_SIZE-1),
                 put(permission_cache, [V | CacheTail])
    end.

clear_permission_cache() -> erase(permission_cache),
                            erase(topic_permission_cache),
                            ok.

check_configure_permitted(Resource, User, Context) ->
    check_resource_access(User, Resource, configure, Context).

check_write_permitted(Resource, User, Context) ->
    check_resource_access(User, Resource, write, Context).

check_read_permitted(Resource, User, Context) ->
    check_resource_access(User, Resource, read, Context).

%% Used by passive declare operations.
%%
%% For security reviews:
%% unlike regular declarations, passive declares require *any* permission on the
%% target resource (e.g. a queue) by design.
%% See rabbitmq/rabbitmq-server#16085 for context.
check_any_resource_access_permitted(Resource, User, Context) ->
    Cache = case get(permission_cache) of
                undefined -> [];
                C -> C
            end,
    HasCachedHit = lists:any(fun({Res, Ctx, _Permission})
                                   when Res =:= Resource andalso
                                        Ctx =:= Context ->
                                     true;
                                (_) ->
                                     false
                             end, Cache),
    case HasCachedHit of
        true ->
            ok;
        false ->
            %% 'configure' is intentionally tried last so that the error reported
            %% in the negative/refusal case matches that of a regular declare.
            Perms = [read, write, configure],
            check_any_resource_access(User, Resource, Perms, Context)
    end.

check_any_resource_access(User, Resource, [Perm], Context) ->
    check_resource_access(User, Resource, Perm, Context);
check_any_resource_access(User, Resource, [Perm | Rest], Context) ->
    try
        check_resource_access(User, Resource, Perm, Context)
    catch exit:#amqp_error{name = access_refused} ->
              check_any_resource_access(User, Resource, Rest, Context)
    end.

check_write_permitted_on_topics(#exchange{type = topic} = Resource, User, Mc, AuthzContext) ->
    lists:foreach(
      fun(RoutingKey) ->
              check_topic_authorisation(Resource, User, RoutingKey, AuthzContext, write)
      end, mc:routing_keys(Mc));
check_write_permitted_on_topics(_, _, _, _) ->
    ok.

check_dead_letter_routing_key(DLX, Args, User, AuthzContext) ->
    RoutingKeys = case rabbit_misc:table_lookup(Args, <<"x-dead-letter-routing-key">>) of
                      {longstr, RK} -> [RK];
                      _ -> ?ANY_ROUTING_KEY_PROBES
                  end,
    check_write_permitted_on_routing_keys(DLX, RoutingKeys, User, AuthzContext).

check_write_permitted_on_any_routing_key(XName, User, AuthzContext) ->
    check_write_permitted_on_routing_keys(XName, ?ANY_ROUTING_KEY_PROBES, User, AuthzContext).

check_write_permitted_on_routing_keys(#resource{} = XName, RoutingKeys, User, AuthzContext) ->
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            check_write_permitted_on_routing_keys(X, RoutingKeys, User, AuthzContext);
        {error, not_found} ->
            ok
    end;
check_write_permitted_on_routing_keys(#exchange{} = X, RoutingKeys, User, AuthzContext) ->
    lists:foreach(
      fun(RoutingKey) ->
              check_topic_authorisation(X, User, RoutingKey, AuthzContext, write)
      end, RoutingKeys).

check_write_permitted_on_new_exchange_binding(
  add, #binding{destination = #resource{kind = exchange} = XName} = Binding,
  User, AuthzContext) ->
    case rabbit_exchange:lookup(XName) of
        {ok, #exchange{type = topic} = X} ->
            case rabbit_binding:exists(Binding) of
                true -> ok;
                _ -> check_write_permitted_on_any_routing_key(X, User, AuthzContext)
            end;
        _ ->
            ok
    end;
check_write_permitted_on_new_exchange_binding(_, _, _, _) ->
    ok.

check_read_permitted_on_topic(Resource, User, RoutingKey, AuthzContext) ->
    check_topic_authorisation(Resource, User, RoutingKey, AuthzContext, read).

check_user_id_header(Msg, User) ->
    case rabbit_access_control:check_user_id(Msg, User) of
        ok ->
            ok;
        {refused, Reason, Args} ->
            rabbit_misc:precondition_failed(Reason, Args)
    end.

check_expiration_header(Props) ->
    case rabbit_basic:parse_expiration(Props) of
        {ok, _}    -> ok;
        {error, E} -> rabbit_misc:precondition_failed("invalid expiration '~ts': ~tp",
                                                      [Props#'P_basic'.expiration, E])
    end.

check_routing_headers(#'P_basic'{headers = Headers}) ->
    lists:foreach(
      fun(Key) ->
              case rabbit_basic:header(Key, Headers) of
                  {_, array, Routes} when length(Routes) > ?MAX_ROUTING_HEADER_ENTRIES ->
                      rabbit_misc:precondition_failed(
                        "header '~ts' has ~b entries, the limit is ~b",
                        [Key, length(Routes), ?MAX_ROUTING_HEADER_ENTRIES]);
                  _ ->
                      ok
              end
      end, ?ROUTING_HEADERS).

check_internal_exchange(#exchange{name = Name, internal = true}) ->
    rabbit_misc:protocol_error(access_refused,
                               "cannot publish to internal ~ts",
                               [rabbit_misc:rs(Name)]);
check_internal_exchange(_) ->
    ok.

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
    maps:merge(AuthzContext, #{<<"vhost">> => VHost, <<"username">> => Username});
build_topic_variable_map(AuthzContext, VHost, Username) ->
    maps:merge(extract_variable_map_from_amqp_params(AuthzContext), #{<<"vhost">> => VHost, <<"username">> => Username}).

%% Use tuple representation of amqp_params to avoid a dependency on amqp_client.
%% Extracts variable map only from amqp_params_direct, not amqp_params_network.
%% amqp_params_direct records are usually used by plugins (e.g. STOMP)
extract_variable_map_from_amqp_params({amqp_params, {amqp_params_direct, _, _, _, _,
                                                        {amqp_adapter_info, _,_,_,_,_,_,AdditionalInfo}, _}}) ->
    proplists:get_value(variable_map, AdditionalInfo, #{});
extract_variable_map_from_amqp_params({amqp_params_direct, _, _, _, _,
                                             {amqp_adapter_info, _,_,_,_,_,_,AdditionalInfo}, _}) ->
    proplists:get_value(variable_map, AdditionalInfo, #{});
extract_variable_map_from_amqp_params([Value]) ->
    extract_variable_map_from_amqp_params(Value);
extract_variable_map_from_amqp_params(_) ->
    #{}.

check_tx_size({Msgs, _Acks}, MaxTxMessages) ->
    case ?QUEUE:len(Msgs) >= MaxTxMessages of
        true ->
            rabbit_misc:precondition_failed(
              "transaction has reached the maximum of ~B uncommitted publishes",
              [MaxTxMessages]);
        false ->
            ok
    end;
check_tx_size(_Tx, _MaxTxMessages) ->
    ok.

check_msg_size(Content, GCThreshold) ->
    MaxMessageSize = persistent_term:get(max_message_size),
    Size = rabbit_basic:maybe_gc_large_msg(Content, GCThreshold),
    case Size =< MaxMessageSize of
        true ->
            rabbit_msg_size_metrics:observe(amqp091, Size);
        false ->
            rabbit_misc:protocol_error(
              message_too_large_error(Size, MaxMessageSize))
    end.

message_too_large_error(Size, MaxMessageSize) ->
    Fmt = case MaxMessageSize of
              ?MAX_MSG_SIZE ->
                  "message size ~B is larger than max size ~B";
              _ ->
                  "message size ~B is larger than configured max size ~B"
          end,
    rabbit_misc:amqp_error(precondition_failed, Fmt, [Size, MaxMessageSize], none).

qbin_to_resource(QueueNameBin, VHostPath) ->
    name_to_resource(queue, QueueNameBin, VHostPath).

name_to_resource(Type, NameBin, VHostPath) ->
    rabbit_misc:r(VHostPath, Type, NameBin).

expand_queue_name_shortcut(<<>>, #ch{cfg = #conf{most_recently_declared_queue = <<>>}}) ->
    rabbit_misc:protocol_error(not_found, "no previously declared queue", []);
expand_queue_name_shortcut(<<>>, #ch{cfg = #conf{most_recently_declared_queue = MRDQ}}) ->
    MRDQ;
expand_queue_name_shortcut(QueueNameBin, _) ->
    QueueNameBin.

expand_routing_key_shortcut(<<>>, <<>>,
                            #ch{cfg = #conf{most_recently_declared_queue = <<>>}}) ->
    rabbit_misc:protocol_error(not_found, "no previously declared queue", []);
expand_routing_key_shortcut(<<>>, <<>>,
                            #ch{cfg = #conf{most_recently_declared_queue = MRDQ}}) ->
    MRDQ;
expand_routing_key_shortcut(_QueueNameBin, RoutingKey, _State) ->
    RoutingKey.

expand_shortcuts(#'basic.get'    {queue = Q} = M, State) ->
    M#'basic.get'    {queue = expand_queue_name_shortcut(Q, State)};
expand_shortcuts(#'basic.consume'{queue = Q} = M, State) ->
    M#'basic.consume'{queue = expand_queue_name_shortcut(Q, State)};
expand_shortcuts(#'queue.delete' {queue = Q} = M, State) ->
    M#'queue.delete' {queue = expand_queue_name_shortcut(Q, State)};
expand_shortcuts(#'queue.purge'  {queue = Q} = M, State) ->
    M#'queue.purge'  {queue = expand_queue_name_shortcut(Q, State)};
expand_shortcuts(#'queue.bind'   {queue = Q, routing_key = K} = M, State) ->
    M#'queue.bind'   {queue       = expand_queue_name_shortcut(Q, State),
                      routing_key = expand_routing_key_shortcut(Q, K, State)};
expand_shortcuts(#'queue.unbind' {queue = Q, routing_key = K} = M, State) ->
    M#'queue.unbind' {queue       = expand_queue_name_shortcut(Q, State),
                      routing_key = expand_routing_key_shortcut(Q, K, State)};
expand_shortcuts(M, _State) ->
    M.

check_not_default_exchange(#resource{kind = exchange, name = <<"">>}) ->
    rabbit_misc:protocol_error(
      access_refused, "operation not permitted on the default exchange", []);
check_not_default_exchange(_) ->
    ok.

check_exchange_deletion(XName = #resource{name = <<"amq.", _/binary>>,
                                          kind = exchange}) ->
    rabbit_misc:protocol_error(
      access_refused, "deletion of system ~ts not allowed",
      [rabbit_misc:rs(XName)]);
check_exchange_deletion(_) ->
    ok.

reject_volatile_queue_as_binding_target(queue, DestinationNameBin) ->
    case rabbit_volatile_queue:is(DestinationNameBin) of
        true ->
            rabbit_misc:protocol_error(
              access_refused,
              "cannot bind or unbind to a volatile (direct reply-to) queue", []);
        false ->
            ok
    end;
reject_volatile_queue_as_binding_target(_, _) ->
    ok.

%% check that an exchange/queue name does not contain the reserved
%% "amq."  prefix.
%%
%% As per the AMQP 0-9-1 spec, the exclusion of "amq." prefixed names
%% only applies on actual creation, and not in the cases where the
%% entity already exists or passive=true.
%%
%% NB: We deliberately do not enforce the other constraints on names
%% required by the spec.
check_name(Kind, NameBin = <<"amq.", _/binary>>) ->
    rabbit_misc:protocol_error(
      access_refused,
      "~ts name '~ts' contains reserved prefix 'amq.*'",[Kind, NameBin]);
check_name(_Kind, NameBin) ->
    NameBin.

strip_cr_lf(NameBin) ->
  binary:replace(NameBin, [<<"\n">>, <<"\r">>], <<"">>, [global]).


override_reply_to(
  C0 = #content{properties = P = #'P_basic'{reply_to = <<"amq.rabbitmq.reply-to">>}},
  #ch{direct_reply = Reply}) ->
    case Reply of
        #direct_reply{queue = QNameBin} ->
            C = C0#content{properties = P#'P_basic'{reply_to = QNameBin}},
            rabbit_binary_generator:clear_encoded_content(C);
        none ->
            rabbit_misc:protocol_error(precondition_failed,
                                       "fast reply consumer does not exist", [])
    end;
override_reply_to(Content, _) ->
    Content.

record_rejects([], State) ->
    State;
record_rejects(MXs, State = #ch{rejected = R, tx = Tx}) ->
    Tx1 = case Tx of
        none -> none;
        _    -> failed
    end,
    State#ch{rejected = [MXs | R], tx = Tx1}.

record_confirms([], State) ->
    State;
record_confirms(MXs, State = #ch{confirmed = C}) ->
    State#ch{confirmed = [MXs | C]}.

handle_method({Method, Content}, State) ->
    handle_method(Method, Content, State).

handle_method(#'channel.open'{}, _,
              State = #ch{cfg = #conf{state = starting} = Cfg}) ->
    %% Don't leave "starting" as the state for 5s. TODO is this TRTTD?
    State1 = State#ch{cfg = Cfg#conf{state = running}},
    rabbit_event:if_enabled(State1, #ch.stats_timer,
                            fun() -> emit_stats(State1) end),
    {reply, #'channel.open_ok'{}, State1};

handle_method(#'channel.open'{}, _, _State) ->
    rabbit_misc:protocol_error(
      channel_error, "second 'channel.open' seen", []);

handle_method(_Method, _, #ch{cfg = #conf{state = starting}}) ->
    rabbit_misc:protocol_error(channel_error, "expected 'channel.open'", []);

handle_method(#'channel.close_ok'{}, _, #ch{cfg = #conf{state = closing}}) ->
    stop;

handle_method(#'channel.close'{}, _,
              State = #ch{cfg = #conf{state = closing,
                                      writer_pid = WriterPid}}) ->
    ok = rabbit_writer:send_command(WriterPid, #'channel.close_ok'{}),
    {noreply, State};

handle_method(_Method, _, State = #ch{cfg = #conf{state = closing}}) ->
    {noreply, State};

handle_method(#'channel.close'{}, _,
              State = #ch{cfg = #conf{reader_pid = ReaderPid}}) ->
    {_Result, State1} = notify_queues(State),
    %% We issue the channel.close_ok response after a handshake with
    %% the reader, the other half of which is ready_for_close. That
    %% way the reader forgets about the channel before we send the
    %% response (and this channel process terminates). If we didn't do
    %% that, a channel.open for the same channel number, which a
    %% client is entitled to send as soon as it has received the
    %% close_ok, might be received by the reader before it has seen
    %% the termination and hence be sent to the old, now dead/dying
    %% channel process, instead of a new process, and thus lost.
    ReaderPid ! {channel_closing, self()},
    {noreply, State1};

%% Even though the spec prohibits the client from sending commands
%% while waiting for the reply to a synchronous command, we generally
%% do allow this...except in the case of a pending tx.commit, where
%% it could wreak havoc.
handle_method(_Method, _, #ch{tx = Tx})
  when Tx =:= committing orelse Tx =:= failed ->
    rabbit_misc:protocol_error(
      channel_error, "unexpected command while processing 'tx.commit'", []);

handle_method(#'access.request'{},_, State) ->
    {reply, #'access.request_ok'{ticket = 1}, State};

handle_method(#'basic.publish'{immediate = true}, _Content, _State) ->
    rabbit_misc:protocol_error(not_implemented, "immediate=true", []);

handle_method(#'basic.publish'{exchange    = ExchangeNameBin,
                               routing_key = RoutingKey,
                               mandatory   = Mandatory},
              Content, State0 = #ch{cfg = #conf{channel = ChannelNum,
                                                conn_name = ConnName,
                                                virtual_host = VHostPath,
                                                user = #user{username = Username} = User,
                                                trace_state = TraceState,
                                                authz_context = AuthzContext,
                                                writer_gc_threshold = GCThreshold,
                                                max_tx_messages = MaxTxMessages,
                                                msg_interceptor_ctx = MsgIcptCtx
                                               },
                                   tx               = Tx,
                                   confirm_enabled  = ConfirmEnabled,
                                   delivery_flow    = Flow
                                   }) ->
    check_tx_size(Tx, MaxTxMessages),
    State1 = maybe_increase_global_publishers(State0),
    rabbit_global_counters:messages_received(amqp091, 1),
    check_msg_size(Content, GCThreshold),
    ExchangeName = rabbit_misc:r(VHostPath, exchange, ExchangeNameBin),
    check_write_permitted(ExchangeName, User, AuthzContext),
    Exchange = rabbit_exchange:lookup_or_die(ExchangeName),
    check_internal_exchange(Exchange),
    %% We decode the content's properties here because we're almost
    %% certain to want to look at delivery-mode and priority.
    DecContent0 = rabbit_binary_parser:ensure_content_decoded(Content),
    DecContent = #content{properties = Props} = override_reply_to(DecContent0, State1),
    check_expiration_header(Props),
    check_routing_headers(Props),
    DoConfirm = Tx =/= none orelse ConfirmEnabled,
    {DeliveryOptions, State} =
        case DoConfirm of
            false ->
                {maps_put_truthy(flow, Flow, #{mandatory => Mandatory}), State1};
            true  ->
                rabbit_global_counters:messages_received_confirm(amqp091, 1),
                SeqNo = State1#ch.publish_seqno,
                Opts = maps_put_truthy(flow, Flow, #{correlation => SeqNo,
                                                     mandatory => Mandatory}),
                {Opts, State1#ch{publish_seqno = SeqNo + 1}}
        end,

    case mc_amqpl:message(ExchangeName,
                          RoutingKey,
                          DecContent) of
        {error, Reason}  ->
            rabbit_misc:precondition_failed("invalid message: ~tp", [Reason]);
        {ok, Message0} ->
            check_write_permitted_on_topics(Exchange, User, Message0, AuthzContext),
            check_user_id_header(Message0, User),
            Message = rabbit_msg_interceptor:intercept_incoming(Message0, MsgIcptCtx),
            QNames = rabbit_exchange:route(Exchange, Message, #{return_binding_keys => true}),
            Queues = rabbit_db_queue:get_targets(QNames),
            rabbit_trace:tap_in(Message, QNames, ConnName, ChannelNum,
                                Username, TraceState),
            %% TODO: call delivery_to_queues with plain args
            Delivery = {Message, DeliveryOptions, Queues},
            {noreply, case Tx of
                          none ->
                              deliver_to_queues(ExchangeName, Delivery, State);
                          {Msgs, Acks} ->
                              Msgs1 = ?QUEUE:in(Delivery, Msgs),
                              State#ch{tx = {Msgs1, Acks}}
                      end}
    end;

handle_method(#'basic.nack'{delivery_tag = DeliveryTag,
                            multiple     = Multiple,
                            requeue      = Requeue}, _, State) ->
    Op = case Requeue of
             true ->
                 requeue;
             false ->
                 settle(false, true)
         end,
    reject(DeliveryTag, Op, Multiple, State);

handle_method(#'basic.ack'{delivery_tag = DeliveryTag,
                           multiple     = Multiple},
              _, State = #ch{unacked_message_q = UAMQ, tx = Tx}) ->
    {Acked, Remaining} = collect_acks(UAMQ, DeliveryTag, Multiple),
    State1 = case Tx of
                 none -> forget_settled_deliveries(Acked, State#ch{unacked_message_q = Remaining});
                 _ -> State#ch{unacked_message_q = Remaining}
             end,
    {noreply, case Tx of
                  none         -> {State2, Actions} = settle_acks(Acked, State1),
                                  handle_queue_actions(Actions, State2);
                  {Msgs, Acks} -> Acks1 = ack_cons(ack, Acked, Acks),
                                  State1#ch{tx = {Msgs, Acks1}}
              end};

handle_method(#'basic.get'{queue = QueueNameBin, no_ack = NoAck},
              _, State = #ch{cfg = #conf{conn_pid = ConnPid,
                                         user = User,
                                         virtual_host = VHostPath,
                                         authz_context = AuthzContext
                                        },
                             limiter = Limiter,
                             next_tag   = DeliveryTag,
                             queue_states = QueueStates0}) ->
    QueueName = qbin_to_resource(QueueNameBin, VHostPath),
    check_read_permitted(QueueName, User, AuthzContext),
    case rabbit_amqqueue:with_exclusive_access_or_die(
           QueueName, ConnPid,
           %% Use the delivery tag as consumer tag for quorum queues
           fun (Q) ->
                   rabbit_queue_type:dequeue(
                     Q, NoAck, rabbit_limiter:pid(Limiter),
                     DeliveryTag, QueueStates0)
           end) of
        {ok, MessageCount, Msg, QueueStates} ->
            {ok, QueueType} = rabbit_queue_type:module(QueueName, QueueStates),
            handle_basic_get(DeliveryTag, NoAck, MessageCount, Msg,
                             QueueType, State#ch{queue_states = QueueStates});
        {empty, QueueStates} ->
            {ok, QueueType} = rabbit_queue_type:module(QueueName, QueueStates),
            rabbit_global_counters:messages_get_empty(amqp091, QueueType, 1),
            ?INCR_STATS(queue_stats, QueueName, 1, get_empty, State),
            {reply, #'basic.get_empty'{}, State#ch{queue_states = QueueStates}};
        {error, {unsupported, single_active_consumer}} ->
             rabbit_amqqueue:with_or_die(QueueName, fun unsupported_single_active_consumer_error/1);
        {error, Reason} ->
            %% TODO add queue type to error message
            rabbit_misc:protocol_error(internal_error,
                                       "Cannot get a message from queue '~ts': ~tp",
                                       [rabbit_misc:rs(QueueName), Reason]);
        {protocol_error, Type, Reason, ReasonArgs} ->
            rabbit_misc:protocol_error(Type, Reason, ReasonArgs)
    end;

handle_method(#'basic.consume'{queue        = <<"amq.rabbitmq.reply-to">>,
                               consumer_tag = CTag0,
                               no_ack       = NoAck,
                               nowait       = NoWait,
                               arguments    = Args},
              _, State = #ch{direct_reply = DirectReply0,
                             cfg = #conf{virtual_host = Vhost,
                                         user = #user{username = Username},
                                         max_consumers = MaxConsumers},
                             queue_states = QStates0,
                             consumer_mapping = ConsumerMapping}) ->
    CurrentConsumers = maps:size(ConsumerMapping),
    case maps:find(CTag0, ConsumerMapping) of
        error when CurrentConsumers >= MaxConsumers ->  % false when MaxConsumers is 'infinity'
            rabbit_misc:protocol_error(
              not_allowed,
              "reached maximum (~B) of consumers per channel", [MaxConsumers]);
        error ->
            case {DirectReply0, NoAck} of
                {none, true} ->
                    CTag = case CTag0 of
                               <<>> ->
                                   rabbit_guid:binary(rabbit_guid:gen_secure(), "amq.ctag");
                               Other ->
                                   Other
                           end,
                    QNameBin = rabbit_volatile_queue:new_name(),
                    QName = rabbit_misc:queue_resource(Vhost, QNameBin),
                    Q = rabbit_volatile_queue:new(QName),
                    Spec = #{no_ack => true,
                             channel_pid => self(),
                             mode => {simple_prefetch, 0},
                             consumer_tag => CTag,
                             ok_msg => undefined,
                             acting_user => Username,
                             args => Args},
                    {ok, QStates} = rabbit_queue_type:consume(Q, Spec, QStates0),
                    State1 = State#ch{direct_reply = #direct_reply{consumer_tag = CTag,
                                                                   queue = QNameBin},
                                      queue_states = QStates},
                    case NoWait of
                        true ->
                            {noreply, State1};
                        false ->
                            Rep = #'basic.consume_ok'{consumer_tag = CTag},
                            {reply, Rep, State1}
                    end;
                {_, false} ->
                    rabbit_misc:protocol_error(
                      precondition_failed,
                      "reply consumer cannot acknowledge", []);
                _ ->
                    rabbit_misc:protocol_error(
                      precondition_failed, "reply consumer already set", [])
            end;
        {ok, _} ->
            %% Attempted reuse of consumer tag.
            rabbit_misc:protocol_error(
              not_allowed, "attempt to reuse consumer tag '~ts'", [CTag0])
    end;

handle_method(#'basic.cancel'{consumer_tag = ConsumerTag, nowait = NoWait},
              _, State = #ch{cfg = #conf{virtual_host = Vhost},
                             direct_reply = #direct_reply{consumer_tag = ConsumerTag,
                                                          queue = QNameBin},
                             queue_states = QStates}) ->
    QName = rabbit_misc:queue_resource(Vhost, QNameBin),
    QStates1 = rabbit_queue_type:remove(QName, QStates),
    State1 = State#ch{direct_reply = none,
                      queue_states = QStates1},
    case NoWait of
        true  ->
            {noreply, State1};
        false ->
            Rep = #'basic.cancel_ok'{consumer_tag = ConsumerTag},
            {reply, Rep, State1}
    end;

handle_method(#'basic.consume'{queue        = QueueNameBin,
                               consumer_tag = ConsumerTag,
                               no_local     = _Unsupported,
                               no_ack       = NoAck,
                               exclusive    = ExclusiveConsume,
                               nowait       = NoWait,
                               arguments    = Args},
              _, State = #ch{cfg = #conf{consumer_prefetch = ConsumerPrefetch,
                                         max_consumers = MaxConsumers,
                                         user = User,
                                         virtual_host = VHostPath,
                                         authz_context = AuthzContext},
                             consumer_mapping  = ConsumerMapping
                            }) ->
    CurrentConsumers = maps:size(ConsumerMapping),
    case maps:find(ConsumerTag, ConsumerMapping) of
        error when CurrentConsumers >= MaxConsumers ->  % false when MaxConsumers is 'infinity'
            rabbit_misc:protocol_error(not_allowed,
                                       "reached maximum (~B) of consumers per channel",
                                       [MaxConsumers]);
        error ->
            QueueName = qbin_to_resource(QueueNameBin, VHostPath),
            check_read_permitted(QueueName, User, AuthzContext),
            ActualTag = case ConsumerTag of
                            <<>> ->
                                rabbit_guid:binary(
                                  rabbit_guid:gen_secure(), "amq.ctag");
                            _ ->
                                ConsumerTag
                        end,
            basic_consume(QueueName, NoAck, ConsumerPrefetch, ActualTag,
                          ExclusiveConsume, Args, NoWait, State);
        {ok, _} ->
            %% Attempted reuse of consumer tag.
            rabbit_misc:protocol_error(not_allowed,
                                       "attempt to reuse consumer tag '~ts'",
                                       [ConsumerTag])
    end;

handle_method(#'basic.cancel'{consumer_tag = ConsumerTag, nowait = NoWait},
              _, State) ->
    OkMsg = #'basic.cancel_ok'{consumer_tag = ConsumerTag},
    cancel_consumer(ConsumerTag, NoWait, OkMsg, State);

handle_method(#'basic.cancel_ok'{consumer_tag = ConsumerTag}, _,
              State = #ch{pending_consumer_cancels = Pending})
  when is_map_key(ConsumerTag, Pending) ->
    cancel_consumer(ConsumerTag, true, undefined, State);
handle_method(#'basic.cancel_ok'{}, _, State) ->
    {noreply, State};
handle_method(#'basic.qos'{prefetch_size = Size}, _, _State) when Size /= 0 ->
    rabbit_misc:protocol_error(not_implemented,
                               "prefetch_size!=0 (~w)", [Size]);

handle_method(#'basic.qos'{global         = false,
                           prefetch_count = PrefetchCount},
              _, State = #ch{cfg = Cfg,
                             limiter = Limiter}) ->
    %% Ensures that if default was set, it's overridden
    Limiter1 = rabbit_limiter:unlimit_prefetch(Limiter),
    case rabbit_limiter:is_active(Limiter) of
        true  -> rabbit_amqqueue:deactivate_limit_all(
                   classic_consumer_queue_pids(State#ch.consumer_mapping), self());
        false -> ok
    end,
    {reply, #'basic.qos_ok'{}, State#ch{cfg = Cfg#conf{consumer_prefetch = PrefetchCount},
                                        limiter = Limiter1}};

handle_method(#'basic.qos'{global         = true,
                           prefetch_count = 0} = Method,
              Content,
              State = #ch{limiter = Limiter}) ->
    case is_global_qos_permitted() of
        true ->
            Limiter1 = rabbit_limiter:unlimit_prefetch(Limiter),
            case rabbit_limiter:is_active(Limiter) of
                true  -> rabbit_amqqueue:deactivate_limit_all(
                           classic_consumer_queue_pids(State#ch.consumer_mapping), self());
                false -> ok
            end,
            {reply, #'basic.qos_ok'{}, State#ch{limiter = Limiter1}};
        false ->
            Method1 = Method#'basic.qos'{global = false},
            handle_method(Method1, Content, State)
    end;

handle_method(#'basic.qos'{global         = true,
                           prefetch_count = PrefetchCount} = Method,
              Content,
              State = #ch{limiter = Limiter, unacked_message_q = UAMQ}) ->
    case is_global_qos_permitted() of
        true ->
            %% TODO ?QUEUE:len(UAMQ) is not strictly right since that counts
            %% unacked messages from basic.get too. Pretty obscure though.
            Limiter1 = rabbit_limiter:limit_prefetch(Limiter,
                                                     PrefetchCount, ?QUEUE:len(UAMQ)),
            case ((not rabbit_limiter:is_active(Limiter)) andalso
                  rabbit_limiter:is_active(Limiter1)) of
                true  -> rabbit_amqqueue:activate_limit_all(
                           classic_consumer_queue_pids(State#ch.consumer_mapping), self());
                false -> ok
            end,
            {reply, #'basic.qos_ok'{}, State#ch{limiter = Limiter1}};
        false ->
            Method1 = Method#'basic.qos'{global = false},
            handle_method(Method1, Content, State)
    end;

handle_method(#'basic.recover_async'{requeue = true},
              _, State = #ch{unacked_message_q = UAMQ,
                             limiter = Limiter,
                             queue_states = QueueStates0}) ->
    OkFun = fun () -> ok end,
    UAMQL = ?QUEUE:to_list(UAMQ),
    {LiveUAMQL, State0} = without_released(UAMQL, forget_settled_deliveries(UAMQL, State)),

    {QueueStates, Actions} =
        foreach_per_queue(
          fun ({QRef, CTag}, MsgIds, {Acc0, Actions0}) ->
                  rabbit_misc:with_exit_handler(
                    OkFun,
                    fun () ->
                            {ok, Acc, Act} = rabbit_queue_type:settle(
                                               QRef, requeue, CTag, MsgIds, Acc0),
                            {Acc, Act ++ Actions0}
                    end)
          end, lists:reverse(LiveUAMQL), {QueueStates0, []}),
    ok = notify_limiter(Limiter, UAMQL),
    State1 = handle_queue_actions(Actions, State0#ch{unacked_message_q = ?QUEUE:new(),
                                                     queue_states = QueueStates}),
    %% No answer required - basic.recover is the newer, synchronous
    %% variant of this method
    {noreply, State1};

handle_method(#'basic.recover_async'{requeue = false}, _, _State) ->
    rabbit_misc:protocol_error(not_implemented, "requeue=false", []);

handle_method(#'basic.recover'{requeue = Requeue}, Content, State) ->
    {noreply, State1} = handle_method(#'basic.recover_async'{requeue = Requeue},
                                      Content, State),
    {reply, #'basic.recover_ok'{}, State1};

handle_method(#'basic.reject'{delivery_tag = DeliveryTag, requeue = Requeue},
              _, State) ->
    Op = case Requeue of
             true ->
                 settle(true, false);
             false ->
                 discard
         end,
    reject(DeliveryTag, Op, false, State);

handle_method(#'exchange.declare'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{virtual_host = VHostPath,
                                         user = User,
                                         queue_collector_pid = CollectorPid,
                                         conn_pid = ConnPid,
                                         authz_context = AuthzContext}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait, #'exchange.declare_ok'{});

handle_method(#'exchange.delete'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{conn_pid = ConnPid,
                                         authz_context = AuthzContext,
                                         virtual_host = VHostPath,
                                         queue_collector_pid = CollectorPid,
                                         user = User}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait,  #'exchange.delete_ok'{});

handle_method(#'exchange.bind'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{virtual_host = VHostPath,
                                         conn_pid = ConnPid,
                                         authz_context = AuthzContext,
                                         queue_collector_pid = CollectorPid,
                                         user = User}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait, #'exchange.bind_ok'{});

handle_method(#'exchange.unbind'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{virtual_host = VHostPath,
                                         conn_pid = ConnPid,
                                         authz_context = AuthzContext,
                                         queue_collector_pid = CollectorPid,
                                         user = User}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait, #'exchange.unbind_ok'{});

handle_method(#'queue.declare'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{virtual_host = VHostPath,
                                         conn_pid = ConnPid,
                                         authz_context = AuthzContext,
                                         queue_collector_pid = CollectorPid,
                                         user = User}}) ->
    {ok, QueueName, MessageCount, ConsumerCount} =
        handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_queue_declare_ok(QueueName, NoWait, MessageCount,
                            ConsumerCount, State);

handle_method(#'queue.delete'{nowait = NoWait} = Method, _,
              State = #ch{cfg = #conf{conn_pid = ConnPid,
                                      authz_context = AuthzContext,
                                      virtual_host = VHostPath,
                                      queue_collector_pid = CollectorPid,
                                      user = User}}) ->
    {ok, PurgedMessageCount} =
        handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait,
              #'queue.delete_ok'{message_count = PurgedMessageCount});

handle_method(#'queue.bind'{nowait = NoWait} = Method, _,
              State = #ch{cfg = #conf{conn_pid = ConnPid,
                                      authz_context = AuthzContext,
                                      user = User,
                                      queue_collector_pid = CollectorPid,
                                      virtual_host = VHostPath}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, NoWait, #'queue.bind_ok'{});

handle_method(#'queue.unbind'{} = Method, _,
              State = #ch{cfg = #conf{conn_pid = ConnPid,
                                      authz_context = AuthzContext,
                                      user = User,
                                      queue_collector_pid = CollectorPid,
                                      virtual_host = VHostPath}}) ->
    handle_method(Method, ConnPid, AuthzContext, CollectorPid, VHostPath, User),
    return_ok(State, false, #'queue.unbind_ok'{});

handle_method(#'queue.purge'{nowait = NoWait} = Method,
              _, State = #ch{cfg = #conf{conn_pid = ConnPid,
                                         authz_context = AuthzContext,
                                         user = User,
                                         queue_collector_pid = CollectorPid,
                                         virtual_host = VHostPath}}) ->
    case handle_method(Method, ConnPid, AuthzContext, CollectorPid,
                       VHostPath, User) of
        {ok, PurgedMessageCount} ->
            return_ok(State, NoWait,
                      #'queue.purge_ok'{message_count = PurgedMessageCount})
    end;

handle_method(#'tx.select'{}, _, #ch{confirm_enabled = true}) ->
    rabbit_misc:precondition_failed("cannot switch from confirm to tx mode");

handle_method(#'tx.select'{}, _, State = #ch{tx = none}) ->
    {reply, #'tx.select_ok'{}, State#ch{tx = new_tx()}};

handle_method(#'tx.select'{}, _, State) ->
    {reply, #'tx.select_ok'{}, State};

handle_method(#'tx.commit'{}, _, #ch{tx = none}) ->
    rabbit_misc:precondition_failed("channel is not transactional");

handle_method(#'tx.commit'{}, _, State = #ch{tx      = {Deliveries, Acks},
                                             limiter = Limiter}) ->
    State1 = forget_settled_deliveries(
               lists:append([L || {_, L} <- Acks]),
               ?QUEUE:fold(fun deliver_to_queues/2, State, Deliveries)),
    Rev = fun (X) -> lists:reverse(lists:sort(X)) end,
    {State2, Actions2} =
        lists:foldl(fun ({ack, A}, {Acc, Actions}) ->
                            {Acc0, Actions0} = settle_acks(Rev(A), Acc),
                            {Acc0, Actions ++ Actions0};
                        ({Op, A}, {Acc, Actions}) ->
                            {Acc0, Actions0} = internal_reject(Op, Rev(A), Limiter, Acc),
                            {Acc0, Actions ++ Actions0}
                    end, {State1, []}, lists:reverse(Acks)),
    State3 = handle_queue_actions(Actions2, State2),
    {noreply, maybe_complete_tx(State3#ch{tx = committing})};

handle_method(#'tx.rollback'{}, _, #ch{tx = none}) ->
    rabbit_misc:precondition_failed("channel is not transactional");

handle_method(#'tx.rollback'{}, _, State = #ch{unacked_message_q = UAMQ,
                                               tx = {_Msgs, Acks}}) ->
    AcksL = lists:append(lists:reverse([lists:reverse(L) || {_, L} <- Acks])),
    UAMQ1 = ?QUEUE:from_list(lists:usort(AcksL ++ ?QUEUE:to_list(UAMQ))),
    {reply, #'tx.rollback_ok'{}, State#ch{unacked_message_q = UAMQ1,
                                          tx                = new_tx()}};

handle_method(#'confirm.select'{}, _, #ch{tx = {_, _}}) ->
    rabbit_misc:precondition_failed("cannot switch from tx to confirm mode");

handle_method(#'confirm.select'{nowait = NoWait}, _, State) ->
    return_ok(State#ch{confirm_enabled = true},
              NoWait, #'confirm.select_ok'{});

handle_method(#'channel.flow'{active = true}, _, State) ->
    {reply, #'channel.flow_ok'{active = true}, State};

handle_method(#'channel.flow'{active = false}, _, _State) ->
    rabbit_misc:protocol_error(not_implemented, "active=false", []);

handle_method(_MethodRecord, _Content, _State) ->
    rabbit_misc:protocol_error(
      command_invalid, "unimplemented method", []).

%%----------------------------------------------------------------------------

%% We get the queue process to send the consume_ok on our behalf. This
%% is for symmetry with basic.cancel - see the comment in that method
%% for why.
basic_consume(QueueName, NoAck, ConsumerPrefetch, ActualConsumerTag,
              ExclusiveConsume, Args, NoWait,
              State0 = #ch{cfg = #conf{conn_pid = ConnPid,
                                       user = #user{username = Username}},
                           limiter = Limiter,
                           consumer_mapping = ConsumerMapping,
                           queue_states = QueueStates0}) ->
    case rabbit_amqqueue:with_exclusive_access_or_die(
           QueueName, ConnPid,
           fun (Q) ->
                   {rabbit_amqqueue:basic_consume(
                      Q, NoAck, self(),
                      rabbit_limiter:pid(Limiter),
                      rabbit_limiter:is_active(Limiter),
                      ConsumerPrefetch, ActualConsumerTag,
                      ExclusiveConsume, Args,
                      ok_msg(NoWait, #'basic.consume_ok'{
                                        consumer_tag = ActualConsumerTag}),
                      Username, QueueStates0),
                    Q}
           end) of
        {{ok, QueueStates}, Q} when ?is_amqqueue(Q) ->
            rabbit_global_counters:consumer_created(amqp091),
            CM1 = maps:put(
                    ActualConsumerTag,
                    {Q, {NoAck, ConsumerPrefetch, ExclusiveConsume, Args}},
                    ConsumerMapping),
            %% The queue merges a consumer resubscribing with the same tag into
            %% the one it timed out, deliveries included, so its timeouts are
            %% the new consumer's again.
            Cancelled = maps:remove({amqqueue:get_name(Q), ActualConsumerTag},
                                    State0#ch.server_cancelled_consumers),
            State1 = State0#ch{consumer_mapping = CM1,
                               queue_states = QueueStates,
                               server_cancelled_consumers = Cancelled},
            State = case NoWait of
                        true ->
                            consumer_monitor(ActualConsumerTag, State1);
                        false ->
                            Awaiting = State1#ch.awaiting_consume_ok,
                            State1#ch{awaiting_consume_ok =
                                          Awaiting#{ActualConsumerTag => []}}
                    end,
            {noreply, State};
        {{error, Type, Reason, ReasonArgs}, _Q} ->
            rabbit_misc:protocol_error(Type, Reason, ReasonArgs)
    end.

maybe_stat(false, Q) -> rabbit_amqqueue:stat(Q);
maybe_stat(true, _Q) -> {ok, 0, 0}.

consumer_monitor(ConsumerTag,
                 State = #ch{consumer_mapping = ConsumerMapping,
                             queue_consumers  = QCons}) ->
    {Q, _} = maps:get(ConsumerTag, ConsumerMapping),
    QRef = amqqueue:get_name(Q),
    CTags1 = case maps:find(QRef, QCons) of
                 {ok, CTags} -> gb_sets:insert(ConsumerTag, CTags);
                 error -> gb_sets:singleton(ConsumerTag)
             end,
    QCons1 = maps:put(QRef, CTags1, QCons),
    State#ch{queue_consumers = QCons1}.

handle_consuming_queue_down_or_eol(QName,
                                   State = #ch{queue_consumers = QCons}) ->
    ConsumerTags = case maps:find(QName, QCons) of
                       error       -> gb_sets:new();
                       {ok, CTags} -> CTags
                   end,
    gb_sets:fold(
      fun (CTag, StateN = #ch{}) ->
              cancel_consumer(CTag, QName, StateN)
      end, State#ch{queue_consumers = maps:remove(QName, QCons)}, ConsumerTags).

%% [0] There is a slight danger here that if a queue is deleted and
%% then recreated again the reconsume will succeed even though it was
%% not an HA failover. But the likelihood is not great and most users
%% are unlikely to care.

cancel_consumer(CTag, QName, #ch{cfg = #conf{},
                                 consumer_mapping = CMap} = State) ->
    case client_supports_consumer_cancel_notify(State) of
        true ->
            ok = send(#'basic.cancel'{consumer_tag = CTag,
                                      nowait = true}, State);
        false -> ok
    end,
    rabbit_global_counters:consumer_deleted(amqp091),
    rabbit_event:notify(consumer_deleted, [{consumer_tag, CTag},
                                           {channel, self()},
                                           {queue, QName}]),
    %% The queue is gone, and the deliveries it returned with it.
    clear_pending_consumer_cancel(
      CTag, State#ch{consumer_mapping = maps:remove(CTag, CMap),
                     awaiting_consume_ok = maps:remove(CTag, State#ch.awaiting_consume_ok)}).

client_supports_consumer_cancel_notify(#ch{cfg = #conf{capabilities = Capabilities}}) ->
    {bool, true} == rabbit_misc:table_lookup(Capabilities,
                                             <<"consumer_cancel_notify">>).

%% After a credential update, re-checks read access for all existing consumers.
%% Consumers that fail the authorization check are cancelled.
recheck_consumers(State = #ch{cfg = #conf{user = User,
                                          authz_context = AuthzContext},
                              consumer_mapping = CMap}) ->
    maps:fold(
      fun(CTag, {Q, _CParams}, StateAcc) when ?is_amqqueue(Q) ->
              QName = amqqueue:get_name(Q),
              try
                  check_resource_access(User, QName, read, AuthzContext),
                  StateAcc
              catch
                  exit:#amqp_error{name = access_refused} ->
                      ?LOG_WARNING(
                        "Cancelling consumer ~tp on ~ts: "
                        "read access refused after credential update",
                        [CTag, rabbit_misc:rs(QName)]),
                      cancel_consumer_recheck(CTag, Q, StateAcc)
              end
      end, State, CMap).

cancel_consumer_recheck(CTag, Q,
                        #ch{cfg = #conf{user = #user{username = Username}},
                            consumer_mapping = CMap,
                            queue_consumers = QCons,
                            queue_states = QStates0} = State) ->
    QName = amqqueue:get_name(Q),
    case client_supports_consumer_cancel_notify(State) of
        true ->
            ok = send(#'basic.cancel'{consumer_tag = CTag,
                                      nowait = true}, State);
        false ->
            ok
    end,
    %% Use delete_any because the consumer might not be in queue_consumers yet
    %% (a `basic.consume-ok` wasn't yet received).
    QCons1 = case maps:find(QName, QCons) of
                 error ->
                     QCons;
                 {ok, CTags} ->
                     CTags1 = gb_sets:delete_any(CTag, CTags),
                     case gb_sets:is_empty(CTags1) of
                         true -> maps:remove(QName, QCons);
                         false -> maps:put(QName, CTags1, QCons)
                     end
             end,
    Spec = #{consumer_tag => CTag,
             ok_msg => undefined,
             user => Username},
    QStates1 = case rabbit_misc:with_exit_handler(
                      fun() -> {error, not_found} end,
                      fun() ->
                              rabbit_queue_type:cancel(Q, Spec, QStates0)
                      end) of
                   {ok, QS} -> QS;
                   {error, not_found} -> QStates0
               end,
    rabbit_global_counters:consumer_deleted(amqp091),
    rabbit_event:notify(consumer_deleted, [{consumer_tag, CTag},
                                           {channel, self()},
                                           {queue, QName}]),
    handle_held_timeouts(
      CTag, clear_pending_consumer_cancel(
              CTag, remember_server_cancelled_consumer(
                      QName, CTag, [], State#ch{consumer_mapping = maps:remove(CTag, CMap),
                                                queue_consumers = QCons1,
                                                queue_states = QStates1}))).

binding_action_with_checks(
  Action, SourceNameBin0, DestinationType, DestinationNameBin0,
  RoutingKey, Arguments, VHostPath, ConnPid, AuthzContext,
  #user{username = Username} = User) ->
    ExchangeNameBin = strip_cr_lf(SourceNameBin0),
    DestinationNameBin = strip_cr_lf(DestinationNameBin0),
    reject_volatile_queue_as_binding_target(DestinationType, DestinationNameBin),
    DestinationName = name_to_resource(DestinationType, DestinationNameBin, VHostPath),
    check_write_permitted(DestinationName, User, AuthzContext),
    ExchangeName = rabbit_misc:r(VHostPath, exchange, ExchangeNameBin),
    [check_not_default_exchange(N) || N <- [DestinationName, ExchangeName]],
    check_read_permitted(ExchangeName, User, AuthzContext),
    case rabbit_exchange:lookup(ExchangeName) of
        {error, not_found} ->
            ok;
        {ok, Exchange}     ->
            check_read_permitted_on_topic(Exchange, User, RoutingKey, AuthzContext)
    end,
    Binding = #binding{source = ExchangeName,
                       destination = DestinationName,
                       key = RoutingKey,
                       args = Arguments},
    check_write_permitted_on_new_exchange_binding(Action, Binding, User, AuthzContext),
    binding_action(Action, Binding, Username, ConnPid).

-spec binding_action(add | remove,
                     rabbit_types:binding(),
                     rabbit_types:username(),
                     pid()) -> ok.
binding_action(Action, Binding, Username, ConnPid) ->
    case rabbit_binding:Action(
           Binding,
           fun (_X, Q) when ?is_amqqueue(Q) ->
                   try rabbit_amqqueue:check_exclusive_access(Q, ConnPid)
                   catch exit:Reason -> {error, Reason}
                   end;
               (_X, #exchange{}) ->
                   ok
           end,
           Username) of
        {error, {resources_missing, [{not_found, Name} | _]}} ->
            rabbit_amqqueue:not_found(Name);
        {error, {resources_missing, [{absent, Q, Reason} | _]}} ->
            rabbit_amqqueue:absent(Q, Reason);
        {error, {binding_invalid, Fmt, Args}} ->
            rabbit_misc:protocol_error(precondition_failed, Fmt, Args);
        {error, #amqp_error{} = Error} ->
            rabbit_misc:protocol_error(Error);
        {error, timeout} ->
            rabbit_misc:protocol_error(
              internal_error, "Could not ~s binding due to timeout", [Action]);
        ok ->
            ok
    end.

basic_return(Content, RoutingKey, XNameBin,
             #ch{cfg = #conf{writer_pid = WriterPid}},
             Reason) ->
    {_Close, ReplyCode, ReplyText} = rabbit_framing_amqp_0_9_1:lookup_amqp_exception(Reason),
    ok = rabbit_writer:send_command(WriterPid,
                                    #'basic.return'{reply_code = ReplyCode,
                                                    reply_text = ReplyText,
                                                    exchange = XNameBin,
                                                    routing_key = RoutingKey},
                                    Content).

reject(DeliveryTag, Op, Multiple,
       State = #ch{unacked_message_q = UAMQ, tx = Tx}) ->
    {Acked, Remaining} = collect_acks(UAMQ, DeliveryTag, Multiple),
    State1 = case Tx of
                 none -> forget_settled_deliveries(Acked, State#ch{unacked_message_q = Remaining});
                 _ -> State#ch{unacked_message_q = Remaining}
             end,
    {noreply, case Tx of
                  none ->
                      {State2, Actions} = internal_reject(Op, Acked, State1#ch.limiter, State1),
                      handle_queue_actions(Actions, State2);
                  {Msgs, Acks} ->
                      Acks1 = ack_cons(Op, Acked, Acks),
                      State1#ch{tx = {Msgs, Acks1}}
              end}.

%% NB: Acked is in youngest-first order
internal_reject(Op, Acked, Limiter, State0) ->
    {Live, State = #ch{queue_states = QueueStates0}} = without_released(Acked, State0),
    {QueueStates, Actions} =
        foreach_per_queue(
          fun({QRef, CTag}, MsgIds, {Acc0, Actions0}) ->
                  case rabbit_queue_type:settle(QRef, Op, CTag, MsgIds, Acc0) of
                      {ok, Acc, Actions} ->
                          {Acc, Actions0 ++ Actions};
                      {protocol_error, ErrorType, Reason, ReasonArgs} ->
                          rabbit_misc:protocol_error(ErrorType, Reason, ReasonArgs)
                  end
          end, Live, {QueueStates0, []}),
    ok = notify_limiter(Limiter, Acked),
    {State#ch{queue_states = QueueStates}, Actions}.

record_sent(Type, QueueType, Tag, AckRequired,
            Msg = {QName, _QPid, MsgId, Redelivered, _Message},
            State = #ch{cfg = #conf{channel = ChannelNum,
                                    trace_state = TraceState,
                                    user = #user{username = Username},
                                    conn_name = ConnName
                                   },
                        unacked_message_q = UAMQ,
                        next_tag          = DeliveryTag
                       }) ->
    rabbit_global_counters:messages_delivered(amqp091, QueueType, 1),
    Measure = case {Type, AckRequired} of
                  {get, true} ->
                      rabbit_global_counters:messages_delivered_get_manual_ack(
                        amqp091, QueueType, 1),
                      get;
                  {get, false} ->
                      rabbit_global_counters:messages_delivered_get_auto_ack(
                        amqp091, QueueType, 1),
                      get_no_ack;
                  {deliver, true} ->
                      rabbit_global_counters:messages_delivered_consume_manual_ack(
                        amqp091, QueueType, 1),
                      deliver;
                  {deliver, false} ->
                      rabbit_global_counters:messages_delivered_consume_auto_ack(
                        amqp091, QueueType, 1),
                      deliver_no_ack
              end,
    case rabbit_volatile_queue:is(QName#resource.name) of
        true ->
            ok;
        false ->
            ?INCR_STATS(queue_stats, QName, 1, Measure, State)
    end,
    case Redelivered of
        true ->
            rabbit_global_counters:messages_redelivered(amqp091, QueueType, 1),
            ?INCR_STATS(queue_stats, QName, 1, redeliver, State);
        false ->
            ok
    end,
    rabbit_trace:tap_out(Msg, ConnName, ChannelNum, Username, TraceState),
    UAMQ1 = case AckRequired of
                true ->
                    DeliveredAt = erlang:monotonic_time(millisecond),
                    ?QUEUE:in(#pending_ack{delivery_tag = DeliveryTag,
                                           tag = Tag,
                                           delivered_at = DeliveredAt,
                                           queue = QName,
                                           msg_id = MsgId}, UAMQ);
                false ->
                    UAMQ
            end,
    State#ch{unacked_message_q = UAMQ1, next_tag = DeliveryTag + 1}.

%% Records a client-sent acknowledgement. Handles both single delivery acks
%% and multi-acks.
%%
%% Returns a tuple of acknowledged pending acks and remaining pending acks.
%% Sorts each group in the youngest-first order (descending by delivery tag).
%% The special case for 0 comes from the AMQP 0-9-1 spec: if the multiple field is set to 1 (true),
%% and the delivery tag is 0, this indicates acknowledgement of all outstanding messages (by a client).
collect_acks(UAMQ, 0, true) ->
    {lists:reverse(?QUEUE:to_list(UAMQ)), ?QUEUE:new()};
collect_acks(UAMQ, DeliveryTag, Multiple) ->
    collect_acks([], [], UAMQ, DeliveryTag, Multiple).

collect_acks(AcknowledgedAcc, RemainingAcc, UAMQ, DeliveryTag, Multiple) ->
    case ?QUEUE:out(UAMQ) of
        {{value, UnackedMsg = #pending_ack{delivery_tag = CurrentDT}},
         UAMQTail} ->
            if CurrentDT == DeliveryTag ->
                   {[UnackedMsg | AcknowledgedAcc],
                    case RemainingAcc of
                        [] -> UAMQTail;
                        _  -> ?QUEUE:join(
                                 ?QUEUE:from_list(lists:reverse(RemainingAcc)),
                                 UAMQTail)
                    end};
               Multiple ->
                    collect_acks([UnackedMsg | AcknowledgedAcc], RemainingAcc,
                                 UAMQTail, DeliveryTag, Multiple);
               true ->
                    collect_acks(AcknowledgedAcc, [UnackedMsg | RemainingAcc],
                                 UAMQTail, DeliveryTag, Multiple)
            end;
        {empty, _} ->
            rabbit_misc:precondition_failed("unknown delivery tag ~w", [DeliveryTag])
    end.

%% Settles (acknowledges) messages at the queue replica process level.
%% This happens in the oldest-first order (ascending by delivery tag).
settle_acks(Acks, State0) ->
    {Live, State = #ch{queue_states = QueueStates0}} = without_released(Acks, State0),
    {QueueStates, Actions} =
        foreach_per_queue(
          fun ({QRef, CTag}, MsgIds, {Acc0, ActionsAcc0}) ->
                  case rabbit_queue_type:settle(QRef, complete, CTag,
                                                MsgIds, Acc0) of
                      {ok, Acc, ActionsAcc} ->
                          incr_queue_stats(QRef, MsgIds, State),
                          {Acc, ActionsAcc0 ++ ActionsAcc};
                      {protocol_error, ErrorType, Reason, ReasonArgs} ->
                          rabbit_misc:protocol_error(ErrorType, Reason, ReasonArgs)
                  end
          end, Live, {QueueStates0, []}),
    ok = notify_limiter(State#ch.limiter, Acks),
    {State#ch{queue_states = QueueStates}, Actions}.

incr_queue_stats(QName, MsgIds, State = #ch{queue_states = QueueStates}) ->
    Count = length(MsgIds),
    case rabbit_queue_type:module(QName, QueueStates) of
        {ok, QueueType} ->
            rabbit_global_counters:messages_acknowledged(amqp091, QueueType, Count);
        _ ->
            noop
    end,
    ?INCR_STATS(queue_stats, QName, Count, ack, State).

%% {Msgs, Acks}
%%
%% Msgs is a queue.
%%
%% Acks looks s.t. like this:
%% [{false,[5,4]},{true,[3]},{ack,[2,1]}, ...]
%%
%% Each element is a pair consisting of a tag and a list of
%% ack'ed/reject'ed msg ids. The tag is one of 'ack' (to ack), 'true'
%% (reject w requeue), 'false' (reject w/o requeue). The msg ids, as
%% well as the list overall, are in "most-recent (generally youngest)
%% ack first" order.
new_tx() -> {?QUEUE:new(), []}.

notify_queues(State = #ch{cfg = #conf{state = closing}}) ->
    {ok, State};
notify_queues(State = #ch{consumer_mapping  = Consumers,
                          cfg = Cfg}) ->
    QPids = classic_consumer_queue_pids(Consumers),
    Timeout = get_operation_timeout(),
    {rabbit_amqqueue:notify_down_all(QPids, self(), Timeout),
     State#ch{cfg = Cfg#conf{state = closing}}}.

foreach_per_queue(_F, [], Acc) ->
    Acc;
foreach_per_queue(F, [#pending_ack{tag = CTag,
                                   queue = QName,
                                   msg_id = MsgId}], Acc) ->
    %% TODO: fix this abstraction leak
    %% quorum queue, needs the consumer tag
    F({QName, CTag}, [MsgId], Acc);
foreach_per_queue(F, UAL, Acc) ->
    T = lists:foldl(fun (#pending_ack{tag = CTag,
                                      queue = QName,
                                      msg_id = MsgId}, T) ->
                            rabbit_misc:gb_trees_cons({QName, CTag}, MsgId, T)
                    end, gb_trees:empty(), UAL),
    rabbit_misc:gb_trees_fold(fun (Key, Val, Acc0) -> F(Key, Val, Acc0) end, Acc, T).

%% hack to patch up missing queue type behaviour for classic queue
classic_consumer_queue_pids(Consumers) ->
    lists:usort([amqqueue:get_pid(Q)
                 || {Q, _CParams} <- maps:values(Consumers),
                    amqqueue:get_type(Q) == rabbit_classic_queue]).

%% tell the limiter about the number of acks that have been received
%% for messages delivered to subscribed consumers, but not acks for
%% messages sent in a response to a basic.get (identified by their
%% consumer tag as an integer (the same as the delivery tag, required
%% quorum queues))
notify_limiter(Limiter, Acked) ->
    %% optimisation: avoid the potentially expensive 'foldl' in the
    %% common case.
     case rabbit_limiter:is_active(Limiter) of
        false -> ok;
        true  -> case lists:foldl(fun (#pending_ack{tag = CTag}, Acc) when is_integer(CTag) ->
                                          %% TODO: fix absctraction leak
                                          %% Quorum queues use integer CTags
                                          %% classic queues use binaries
                                          %% Quorum queues do not interact
                                          %% with limiters
                                          Acc;
                                      (_, Acc) -> Acc + 1
                                  end, 0, Acked) of
                     0     -> ok;
                     Count -> rabbit_limiter:ack(Limiter, Count)
                 end
    end.

deliver_to_queues({Message, _Options, _RoutedToQueues} = Delivery,
                  #ch{cfg = #conf{virtual_host = VHost}} = State) ->
    XName = rabbit_misc:r(VHost, exchange, mc:exchange(Message)),
    deliver_to_queues(XName, Delivery, State).

deliver_to_queues(XName,
                  {_Message, #{mandatory := false} = Options, _RoutedToQueues = []},
                  State)
  when not is_map_key(correlation, Options) -> %% optimisation when there are no queues
    ?INCR_STATS(exchange_stats, XName, 1, publish, State),
    rabbit_global_counters:messages_unroutable_dropped(amqp091, 1),
    ?INCR_STATS(exchange_stats, XName, 1, drop_unroutable, State),
    State;
deliver_to_queues(XName,
                  {Message, Options0, RoutedToQueues},
                  State0 = #ch{queue_states = QueueStates0}) ->
    {Mandatory, Options} = maps:take(mandatory, Options0),
    Qs = rabbit_amqqueue:prepend_extra_bcc(RoutedToQueues),
    case rabbit_queue_type:deliver(Qs, Message, Options, QueueStates0) of
        {ok, QueueStates, Actions} ->
            rabbit_global_counters:messages_routed(amqp091, length(Qs)),
            QueueNames = rabbit_amqqueue:queue_names(Qs),
            %% NB: the order here is important since basic.returns must be
            %% sent before confirms.
            ok = process_routing_mandatory(Mandatory, RoutedToQueues, Message, XName, State0),
            MsgSeqNo = maps:get(correlation, Options, undefined),
            State1 = process_routing_confirm(MsgSeqNo, QueueNames, XName, State0),
            %% Actions must be processed after registering confirms as actions may
            %% contain rejections of publishes
            State = handle_queue_actions(Actions, State1#ch{queue_states = QueueStates}),
            case rabbit_event:stats_level(State, #ch.stats_timer) of
                fine ->
                    ?INCR_STATS(exchange_stats, XName, 1, publish),
                    lists:foreach(
                      fun({Q, RouteInfos}) when is_map(RouteInfos) ->
                              incr_queue_exchange_stats(Q, XName);
                         (Q) ->
                              incr_queue_exchange_stats(Q, XName)
                      end, Qs);
                _ ->
                    ok
            end,
            State;
        {error, {stream_not_found, Resource}} ->
            rabbit_misc:protocol_error(
              resource_error,
              "Stream not found for ~ts",
              [rabbit_misc:rs(Resource)]);
        {error, {coordinator_unavailable, Resource}} ->
            rabbit_misc:protocol_error(
              resource_error,
              "Stream coordinator unavailable for ~ts",
              [rabbit_misc:rs(Resource)]);
        {error, Reason} ->
            rabbit_misc:protocol_error(
              resource_error,
              "failed to deliver message: ~tp",
              [Reason])
    end.

%% Volatile queues and destinations with route data are not stored in the
%% database.
incr_queue_exchange_stats(Q, XName) ->
    #resource{name = QNameBin} = QName = amqqueue:get_name(Q),
    case rabbit_volatile_queue:is(QNameBin) orelse
         amqqueue:get_route_data(Q) =/= undefined of
        true ->
            ok;
        false ->
            ?INCR_STATS(queue_exchange_stats, {QName, XName}, 1, publish)
    end.

process_routing_mandatory(_Mandatory = true,
                          _RoutedToQs = [],
                          Msg,
                          XName,
                          State) ->
    rabbit_global_counters:messages_unroutable_returned(amqp091, 1),
    ?INCR_STATS(exchange_stats, XName, 1, return_unroutable, State),
    Content = writer_content(mc:protocol_state(Msg), State),
    [RoutingKey | _] = mc:routing_keys(Msg),
    ok = basic_return(Content, RoutingKey, XName#resource.name, State, no_route);
process_routing_mandatory(_Mandatory = false,
                          _RoutedToQs = [],
                          _Msg,
                          XName,
                          State) ->
    rabbit_global_counters:messages_unroutable_dropped(amqp091, 1),
    ?INCR_STATS(exchange_stats, XName, 1, drop_unroutable, State),
    ok;
process_routing_mandatory(_, _, _, _, _) ->
    ok.

process_routing_confirm(undefined, _, _, State) ->
    State;
process_routing_confirm(MsgSeqNo, [], XName, State)
  when is_integer(MsgSeqNo) ->
    record_confirms([{MsgSeqNo, XName}], State);
process_routing_confirm(MsgSeqNo, QRefs, XName, State)
  when is_integer(MsgSeqNo) ->
    State#ch{unconfirmed =
             rabbit_confirms:insert(MsgSeqNo, QRefs, XName, State#ch.unconfirmed)}.

confirm(MsgSeqNos, QRef, State = #ch{unconfirmed = UC}) ->
    %% NOTE: if queue name does not exist here it's likely that the ref also
    %% does not exist in unconfirmed messages.
    %% Neither does the 'ignore' atom, so it's a reasonable fallback.
    {ConfirmMXs, UC1} = rabbit_confirms:confirm(MsgSeqNos, QRef, UC),
    %% NB: don't call noreply/1 since we don't want to send confirms.
    record_confirms(ConfirmMXs, State#ch{unconfirmed = UC1}).

send_confirms_and_nacks(State = #ch{tx = none, confirmed = [], rejected = []}) ->
    State;
send_confirms_and_nacks(State = #ch{tx = none, confirmed = C, rejected = R}) ->
    Confirms = lists:append(C),
    rabbit_global_counters:messages_confirmed(amqp091, length(Confirms)),
    Rejects = lists:append(R),
    ConfirmMsgSeqNos =
        lists:foldl(
            fun ({MsgSeqNo, XName}, MSNs) ->
                ?INCR_STATS(exchange_stats, XName, 1, confirm, State),
                [MsgSeqNo | MSNs]
            end, [], Confirms),
    RejectMsgSeqNos = [MsgSeqNo || {MsgSeqNo, _} <- Rejects],

    State1 = send_confirms(ConfirmMsgSeqNos,
                           RejectMsgSeqNos,
                           State#ch{confirmed = []}),
    %% TODO: msg seq nos, same as for confirms. Need to implement
    %% nack rates first.
    send_nacks(RejectMsgSeqNos,
               ConfirmMsgSeqNos,
               State1#ch{rejected = []});
send_confirms_and_nacks(State) ->
    maybe_complete_tx(State).

send_nacks([], _, State) ->
    State;
send_nacks(_Rs, _, State = #ch{cfg = #conf{state = closing}}) -> %% optimisation
    State;
send_nacks(Rs, Cs, State) ->
    coalesce_and_send(Rs, Cs,
                      fun(MsgSeqNo, Multiple) ->
                              #'basic.nack'{delivery_tag = MsgSeqNo,
                                            multiple     = Multiple}
                      end, State).

send_confirms([], _, State) ->
    State;
send_confirms(_Cs, _, State = #ch{cfg = #conf{state = closing}}) -> %% optimisation
    State;
send_confirms([MsgSeqNo], _, State) ->
    ok = send(#'basic.ack'{delivery_tag = MsgSeqNo}, State),
    State;
send_confirms(Cs, Rs, State) ->
    coalesce_and_send(Cs, Rs,
                      fun(MsgSeqNo, Multiple) ->
                                  #'basic.ack'{delivery_tag = MsgSeqNo,
                                               multiple     = Multiple}
                      end, State).

coalesce_and_send(MsgSeqNos, NegativeMsgSeqNos, MkMsgFun, State = #ch{unconfirmed = UC}) ->
    SMsgSeqNos = lists:usort(MsgSeqNos),
    UnconfirmedCutoff = case rabbit_confirms:is_empty(UC) of
                 true  -> lists:last(SMsgSeqNos) + 1;
                 false -> rabbit_confirms:smallest(UC)
             end,
    Cutoff = lists:min([UnconfirmedCutoff | NegativeMsgSeqNos]),
    {Ms, Ss} = lists:splitwith(fun(X) -> X < Cutoff end, SMsgSeqNos),
    case Ms of
        [] -> ok;
        _  -> ok = send(MkMsgFun(lists:last(Ms), true), State)
    end,
    [ok = send(MkMsgFun(SeqNo, false), State) || SeqNo <- Ss],
    State.

ack_cons(Tag, Acked, [{Tag, Acks} | L]) -> [{Tag, Acked ++ Acks} | L];
ack_cons(Tag, Acked, Acks)              -> [{Tag, Acked} | Acks].

ack_len(Acks) -> lists:sum([length(L) || {ack, L} <- Acks]).

maybe_complete_tx(State = #ch{tx = {_, _}}) ->
    State;
maybe_complete_tx(State = #ch{unconfirmed = UC}) ->
    case rabbit_confirms:is_empty(UC) of
        false -> State;
        true  -> complete_tx(State#ch{confirmed = []})
    end.

complete_tx(State = #ch{tx = committing}) ->
    State1 = send_reply(#'tx.commit_ok'{}, State),
    State1#ch{tx = new_tx()};
complete_tx(State = #ch{tx = failed}) ->
    {noreply, State1} = handle_exception(
                          rabbit_misc:amqp_error(
                            precondition_failed, "partial tx completion", [],
                            'tx.commit'),
                          State),
    State1#ch{tx = new_tx()}.

-spec settle(boolean(), boolean()) ->
    rabbit_queue_type:settle_op().
settle(DeliveryFailed, UndeliverableHere) ->
    {modify, DeliveryFailed, UndeliverableHere, _Annotations = #{}}.

infos(Items, State) -> [{Item, i(Item, State)} || Item <- Items].

infos(Items, Deadline, State) ->
    [begin
         Now = now_millis(),
         if
             Now > Deadline ->
                 throw(timeout);
             true ->
                {Item, i(Item, State)}
         end
     end || Item <- Items].

i(pid,            _)                               -> self();
i(connection,     #ch{cfg = #conf{conn_pid = ConnPid}}) -> ConnPid;
i(number,         #ch{cfg =  #conf{channel = Channel}}) -> Channel;
i(user,           #ch{cfg = #conf{user = User}}) -> User#user.username;
i(user_who_performed_action, Ch) -> i(user, Ch);
i(vhost,          #ch{cfg = #conf{virtual_host = VHost}}) -> VHost;
i(transactional,  #ch{tx               = Tx})      -> Tx =/= none;
i(confirm,        #ch{confirm_enabled  = CE})      -> CE;
i(name,           State)                           -> name(State);
i(consumer_count,          #ch{consumer_mapping = CM})    -> maps:size(CM);
i(messages_unconfirmed,    #ch{unconfirmed = UC})         -> rabbit_confirms:size(UC);
i(messages_unacknowledged, #ch{unacked_message_q = UAMQ}) -> ?QUEUE:len(UAMQ);
i(messages_uncommitted,    #ch{tx = {Msgs, _Acks}})       -> ?QUEUE:len(Msgs);
i(messages_uncommitted,    #ch{})                         -> 0;
i(acks_uncommitted,        #ch{tx = {_Msgs, Acks}})       -> ack_len(Acks);
i(acks_uncommitted,        #ch{})                         -> 0;
i(pending_raft_commands,   #ch{queue_states = QS}) ->
    pending_raft_commands(QS);
i(cached_segments,   #ch{queue_states = QS}) ->
    cached_segments(QS);
i(state,                   #ch{cfg = #conf{state = running}}) -> credit_flow:state();
i(state,                   #ch{cfg = #conf{state = State}}) -> State;
i(prefetch_count,          #ch{cfg = #conf{consumer_prefetch = C}})    -> C;
i(interceptors, #ch{interceptor_state = IState}) ->
    IState;
i(garbage_collection, _State) ->
    rabbit_misc:get_gc_info(self());
i(reductions, _State) ->
    {reductions, Reductions} = erlang:process_info(self(), reductions),
    Reductions;
i(Item, _) ->
    throw({bad_argument, Item}).

pending_raft_commands(QStates) ->
    Fun = fun(_, V, Acc) ->
                  case rabbit_queue_type:state_info(V) of
                      #{pending_raft_commands := P} ->
                          Acc + P;
                      _ ->
                          Acc
                  end
          end,
    rabbit_queue_type:fold_state(Fun, 0, QStates).

cached_segments(QStates) ->
    Fun = fun(_, V, Acc) ->
                  case rabbit_queue_type:state_info(V) of
                      #{cached_segments := P} ->
                          Acc + P;
                      _ ->
                          Acc
                  end
          end,
    rabbit_queue_type:fold_state(Fun, 0, QStates).

name(#ch{cfg = #conf{conn_name = ConnName, channel = Channel}}) ->
    list_to_binary(rabbit_misc:format("~ts (~tp)", [ConnName, Channel])).

emit_stats(State) -> emit_stats(State, []).

emit_stats(State, Extra) ->
    [{reductions, Red} | Coarse0] = infos(?STATISTICS_KEYS, State),
    %% First metric must be `idle_since` (if available), as expected by
    %% `rabbit_mgmt_format:format_channel_stats`. This is a performance
    %% optimisation that avoids traversing the whole list when only
    %% one element has to be formatted.
    rabbit_core_metrics:channel_stats(self(), Extra ++ Coarse0),
    rabbit_core_metrics:channel_stats(reductions, self(), Red).

erase_queue_stats(QName) ->
    rabbit_core_metrics:channel_queue_down({self(), QName}),
    erase({queue_stats, QName}),
    [begin
	 rabbit_core_metrics:channel_queue_exchange_down({self(), QX}),
	 erase({queue_exchange_stats, QX})
     end || {{queue_exchange_stats, QX = {QName0, _}}, _} <- get(),
	    QName0 =:= QName].

get_vhost(#ch{cfg = #conf{virtual_host = VHost}}) -> VHost.

get_user(#ch{cfg = #conf{user = User}}) -> User.

delete_stats({queue_stats, QName}) ->
    rabbit_core_metrics:channel_queue_down({self(), QName});
delete_stats({exchange_stats, XName}) ->
    rabbit_core_metrics:channel_exchange_down({self(), XName});
delete_stats({queue_exchange_stats, QX}) ->
    rabbit_core_metrics:channel_queue_exchange_down({self(), QX});
delete_stats(_) ->
    ok.

put_operation_timeout() ->
    put(channel_operation_timeout, ?CHANNEL_OPERATION_TIMEOUT).

get_operation_timeout() ->
    get(channel_operation_timeout).

%% Refactored and exported to allow direct calls from the HTTP API,
%% avoiding the usage of AMQP 0-9-1 from the management.

handle_method(#'exchange.bind'{destination = DestinationNameBin,
                               source      = SourceNameBin,
                               routing_key = RoutingKey,
                               arguments   = Arguments},
              ConnPid, AuthzContext, _CollectorId, VHostPath, User) ->
    binding_action_with_checks(
      add, SourceNameBin, exchange, DestinationNameBin,
      RoutingKey, Arguments, VHostPath, ConnPid, AuthzContext, User);
handle_method(#'exchange.unbind'{destination = DestinationNameBin,
                                 source      = SourceNameBin,
                                 routing_key = RoutingKey,
                                 arguments   = Arguments},
              ConnPid, AuthzContext, _CollectorId, VHostPath, User) ->
    binding_action_with_checks(
      remove, SourceNameBin, exchange, DestinationNameBin,
      RoutingKey, Arguments, VHostPath, ConnPid, AuthzContext, User);
handle_method(#'queue.unbind'{queue       = QueueNameBin,
                              exchange    = ExchangeNameBin,
                              routing_key = RoutingKey,
                              arguments   = Arguments},
              ConnPid, AuthzContext, _CollectorId, VHostPath, User) ->
    binding_action_with_checks(
      remove, ExchangeNameBin, queue, QueueNameBin,
      RoutingKey, Arguments, VHostPath, ConnPid, AuthzContext, User);
handle_method(#'queue.bind'{queue       = QueueNameBin,
                            exchange    = ExchangeNameBin,
                            routing_key = RoutingKey,
                            arguments   = Arguments},
              ConnPid, AuthzContext, _CollectorId, VHostPath, User) ->
    binding_action_with_checks(
      add, ExchangeNameBin, queue, QueueNameBin,
      RoutingKey, Arguments, VHostPath, ConnPid, AuthzContext, User);
%% Note that all declares to these are effectively passive. If it
%% exists it by definition has one consumer.
handle_method(#'queue.declare'{queue = <<"amq.rabbitmq.reply-to",
                                         _/binary>> = QueueNameBin0},
              _ConnPid, _AuthzContext, _CollectorPid, VHost, _User) ->
    QueueNameBin = strip_cr_lf(QueueNameBin0),
    QueueName = rabbit_misc:queue_resource(VHost, QueueNameBin),
    Q = rabbit_volatile_queue:new(QueueName),
    case rabbit_queue_type:declare(Q, node()) of
        {existing, _} ->
            {ok, QueueName, 0, 1};
        {absent, _, _} ->
            rabbit_amqqueue:not_found(QueueName)
    end;
handle_method(#'queue.declare'{queue       = QueueNameBin,
                               passive     = false,
                               durable     = DurableDeclare,
                               exclusive   = ExclusiveDeclare,
                               auto_delete = AutoDelete,
                               nowait      = NoWait,
                               arguments   = Args0} = Declare,
              ConnPid, AuthzContext, CollectorPid, VHostPath,
              #user{username = Username} = User) ->
    Owner = case ExclusiveDeclare of
                true  -> ConnPid;
                false -> none
            end,
    Args0Stripped = lists:keydelete(<<"x-name-prefix">>, 1, Args0),
    Args = rabbit_amqqueue:augment_declare_args(VHostPath,
                                                DurableDeclare,
                                                ExclusiveDeclare,
                                                AutoDelete,
                                                Args0Stripped),
    StrippedQueueNameBin = strip_cr_lf(QueueNameBin),
    Durable = DurableDeclare andalso not ExclusiveDeclare,
    Kind = queue,
    ActualNameBin = case StrippedQueueNameBin of
                        <<>> ->
                            case rabbit_amqqueue:is_server_named_allowed(Args) of
                                true ->
                                    NamePrefix =
                                        case rabbit_amqqueue:server_named_queue_prefix(Args0) of
                                            {ok, P} ->
                                                strip_cr_lf(P);
                                            {error, {prefix_too_long, P}} ->
                                                rabbit_misc:protocol_error(
                                                  precondition_failed,
                                                  "Queue name prefix '~ts' exceeds the 64-byte limit",
                                                  [strip_cr_lf(P)])
                                        end,
                                    rabbit_guid:binary(rabbit_guid:gen_secure(), NamePrefix);
                                false ->
                                    rabbit_misc:protocol_error(
                                      precondition_failed,
                                      "Cannot declare a server-named queue for type ~tp",
                                      [rabbit_amqqueue:get_queue_type(Args)])
                            end;
                        Other -> check_name(Kind, Other)
                    end,
    QueueName = rabbit_misc:r(VHostPath, Kind, ActualNameBin),
    check_configure_permitted(QueueName, User, AuthzContext),
    rabbit_core_metrics:queue_declared(QueueName),
    case rabbit_amqqueue:with(
           QueueName,
           fun (Q) -> ok = rabbit_amqqueue:assert_equivalence(
                             Q, Durable, AutoDelete, Args, Owner),
                      maybe_stat(NoWait, Q)
           end,
           %% The declare takes over a delete whose owner died.
           fun ({absent, _, deleting}) -> {error, not_found};
               (Reason) -> {error, Reason}
           end) of
        {ok, MessageCount, ConsumerCount} ->
            {ok, QueueName, MessageCount, ConsumerCount};
        {error, not_found} ->
            %% enforce the limit for newly declared queues only
            DlxKey = <<"x-dead-letter-exchange">>,
            case rabbit_misc:r_arg(VHostPath, exchange, Args, DlxKey) of
               undefined ->
                   ok;
               {error, {invalid_type, Type}} ->
                    rabbit_misc:precondition_failed(
                      "invalid type '~ts' for arg '~ts' in ~ts",
                      [Type, DlxKey, rabbit_misc:rs(QueueName)]);
               DLX ->
                   check_read_permitted(QueueName, User, AuthzContext),
                   check_write_permitted(DLX, User, AuthzContext),
                   check_dead_letter_routing_key(DLX, Args, User, AuthzContext)
            end,
            case rabbit_amqqueue:declare(QueueName, Durable, AutoDelete,
                                         Args, Owner, Username) of
                {new, Q} when ?is_amqqueue(Q) ->
                    %% We need to notify the reader within the channel
                    %% process so that we can be sure there are no
                    %% outstanding exclusive queues being declared as
                    %% the connection shuts down.
                    QPid = amqqueue:get_pid(Q),
                    ok = case {Owner, CollectorPid} of
                             {none, _} -> ok;
                             {_, none} -> ok; %% Supports call from mgmt API
                             _    -> rabbit_queue_collector:register(
                                       CollectorPid, QPid)
                         end,
                    rabbit_core_metrics:queue_created(QueueName),
                    {ok, QueueName, 0, 0};
                {existing, Q} when ?amqqueue_state_is(Q, deleting) ->
                    %% A declare of another queue type does not take over
                    %% the delete, so looping would not end.
                    rabbit_misc:protocol_error(
                      resource_locked, "~ts is being deleted",
                      [rabbit_misc:rs(QueueName)]);
                {existing, _Q} ->
                    %% must have been created between the stat and the
                    %% declare. Loop around again.
                    handle_method(Declare, ConnPid, AuthzContext, CollectorPid, VHostPath,
                                  User);
                {absent, Q, Reason} ->
                    rabbit_amqqueue:absent(Q, Reason);
                {owner_died, _Q} ->
                    %% Presumably our own days are numbered since the
                    %% connection has died. Pretend the queue exists though,
                    %% just so nothing fails.
                    {ok, QueueName, 0, 0};
                {error, queue_limit_exceeded, Reason, ReasonArgs} ->
                    rabbit_misc:precondition_failed(Reason, ReasonArgs);
                {protocol_error, ErrorType, Reason, ReasonArgs} ->
                    rabbit_misc:protocol_error(ErrorType, Reason, ReasonArgs)
            end;
        {error, {absent, Q, Reason}} ->
            rabbit_amqqueue:absent(Q, Reason)
    end;
handle_method(#'queue.declare'{queue   = QueueNameBin,
                               nowait  = NoWait,
                               passive = true},
              ConnPid, AuthzContext, _CollectorPid, VHostPath, User) ->
    StrippedQueueNameBin = strip_cr_lf(QueueNameBin),
    QueueName = rabbit_misc:queue_resource(VHostPath, StrippedQueueNameBin),
    %% For security reviews:
    %% unlike regular declarations, passive declares require *any* permission by design.
    %% See rabbitmq/rabbitmq-server#16085 for context.
    check_any_resource_access_permitted(QueueName, User, AuthzContext),
    Fun = fun (Q0) ->
              QStat = maybe_stat(NoWait, Q0),
              {QStat, Q0}
          end,
    %% Note: no need to check if Q is an #amqqueue, with_or_die does it
    {{ok, MessageCount, ConsumerCount}, Q} = rabbit_amqqueue:with_or_die(QueueName, Fun),
    ok = rabbit_amqqueue:check_exclusive_access(Q, ConnPid),
    {ok, QueueName, MessageCount, ConsumerCount};
handle_method(#'queue.delete'{queue     = QueueNameBin,
                              if_unused = IfUnused,
                              if_empty  = IfEmpty},
              ConnPid, AuthzContext, _CollectorPid, VHostPath,
              User = #user{username = Username}) ->
    StrippedQueueNameBin = strip_cr_lf(QueueNameBin),
    QueueName = qbin_to_resource(StrippedQueueNameBin, VHostPath),

    check_configure_permitted(QueueName, User, AuthzContext),
    rabbit_amqqueue:delete_with(QueueName, ConnPid, IfUnused, IfEmpty, Username, true);
handle_method(#'exchange.delete'{exchange  = ExchangeNameBin,
                                 if_unused = IfUnused},
              _ConnPid, AuthzContext, _CollectorPid, VHostPath,
              User = #user{username = Username}) ->
    StrippedExchangeNameBin = strip_cr_lf(ExchangeNameBin),
    ExchangeName = rabbit_misc:r(VHostPath, exchange, StrippedExchangeNameBin),
    check_not_default_exchange(ExchangeName),
    check_exchange_deletion(ExchangeName),
    check_configure_permitted(ExchangeName, User, AuthzContext),
    case rabbit_exchange:ensure_deleted(ExchangeName, IfUnused, Username) of
        ok ->
            ok;
        {error, in_use} ->
            rabbit_misc:precondition_failed("~ts in use", [rabbit_misc:rs(ExchangeName)]);
        {error, timeout} ->
            rabbit_misc:protocol_error(
              internal_error,
              "failed to delete ~ts due to a timeout",
              [rabbit_misc:rs(ExchangeName)])
    end;
handle_method(#'queue.purge'{queue = QueueNameBin},
              ConnPid, AuthzContext, _CollectorPid, VHostPath, User) ->
    QueueName = qbin_to_resource(QueueNameBin, VHostPath),
    check_read_permitted(QueueName, User, AuthzContext),
    rabbit_amqqueue:with_exclusive_access_or_die(
      QueueName, ConnPid,
      fun (Q) ->
              case rabbit_queue_type:purge(Q) of
                  {ok, _} = Res ->
                      Res;
                  {error, not_supported} ->
                      rabbit_misc:protocol_error(
                        not_implemented,
                        "queue.purge not supported by stream queues ~ts",
                        [rabbit_misc:rs(amqqueue:get_name(Q))])
              end
      end);
handle_method(#'exchange.declare'{exchange    = XNameBin,
                                  type        = TypeNameBin,
                                  passive     = false,
                                  durable     = Durable,
                                  auto_delete = AutoDelete,
                                  internal    = Internal,
                                  arguments   = Args},
              _ConnPid, AuthzContext, _CollectorPid, VHostPath,
              #user{username = Username} = User) ->
    CheckedType = rabbit_exchange:check_type(TypeNameBin),
    XNameBinStripped = strip_cr_lf(XNameBin),
    ExchangeName = rabbit_misc:r(VHostPath, exchange, XNameBinStripped),
    check_not_default_exchange(ExchangeName),
    check_configure_permitted(ExchangeName, User, AuthzContext),
    X = case rabbit_exchange:lookup(ExchangeName) of
            {ok, FoundX} -> FoundX;
            {error, not_found} ->
                _ = check_name('exchange', XNameBinStripped),
                AeKey = <<"alternate-exchange">>,
                case rabbit_misc:r_arg(VHostPath, exchange, Args, AeKey) of
                    undefined -> ok;
                    {error, {invalid_type, Type}} ->
                        rabbit_misc:precondition_failed(
                          "invalid type '~ts' for arg '~ts' in ~ts",
                          [Type, AeKey, rabbit_misc:rs(ExchangeName)]);
                    AName     -> check_read_permitted(ExchangeName, User, AuthzContext),
                                 check_write_permitted(AName, User, AuthzContext),
                                 check_write_permitted_on_any_routing_key(AName, User, AuthzContext)
                end,
                case rabbit_exchange:declare(ExchangeName,
                                             CheckedType,
                                             Durable,
                                             AutoDelete,
                                             Internal,
                                             Args,
                                             Username) of
                    {ok, DeclaredX} ->
                        DeclaredX;
                    {error, timeout} ->
                        rabbit_misc:protocol_error(
                          internal_error,
                          "failed to declare ~ts because the operation "
                          "timed out",
                          [rabbit_misc:rs(ExchangeName)])
                end
        end,
    ok = rabbit_exchange:assert_equivalence(X, CheckedType, Durable,
                                            AutoDelete, Internal, Args);
handle_method(#'exchange.declare'{exchange    = ExchangeNameBin,
                                  passive     = true},
              _ConnPid, AuthzContext, _CollectorPid, VHostPath, User) ->
    ExchangeName = rabbit_misc:r(VHostPath, exchange, strip_cr_lf(ExchangeNameBin)),
    check_not_default_exchange(ExchangeName),
    %% For security reviews:
    %% unlike regular declarations, passive declares require *any* permission by design.
    %% See rabbitmq/rabbitmq-server#16085 for context.
    check_any_resource_access_permitted(ExchangeName, User, AuthzContext),
    _ = rabbit_exchange:lookup_or_die(ExchangeName).

handle_deliver(CTag, Ack, Msgs, State) ->
    lists:foldl(fun(Msg, S) ->
                        handle_deliver0(CTag, Ack, Msg, S)
                end, State, Msgs).

handle_deliver0(ConsumerTag, AckRequired,
                {QName, QPid, _MsgId, Redelivered, Mc} = Msg,
               State = #ch{cfg = #conf{writer_pid = WriterPid,
                                       writer_gc_threshold = GCThreshold},
                           next_tag   = DeliveryTag,
                           queue_states = Qs}) ->
    Exchange = mc:exchange(Mc),
    [RoutingKey | _] = mc:routing_keys(Mc),
    Content = outgoing_content(Mc, State),
    Deliver = #'basic.deliver'{consumer_tag = ConsumerTag,
                               delivery_tag = DeliveryTag,
                               redelivered  = Redelivered,
                               exchange     = Exchange,
                               routing_key  = RoutingKey},
    {ok, QueueType} = rabbit_queue_type:module(QName, Qs),
    case QueueType of
        rabbit_classic_queue ->
            ok = rabbit_writer:send_command_and_notify(
                   WriterPid, QPid, self(), Deliver, Content);
        _ ->
            ok = rabbit_writer:send_command(WriterPid, Deliver, Content)
    end,
    _ = case GCThreshold of
        undefined -> ok;
        _         -> rabbit_basic:maybe_gc_large_msg(Content, GCThreshold)
    end,
    record_sent(deliver, QueueType, ConsumerTag, AckRequired, Msg, State).

handle_basic_get(DeliveryTag, NoAck, MessageCount,
                 Msg0 = {_QName, _QPid, _MsgId, Redelivered, Mc},
                 QueueType, State) ->
    Exchange = mc:exchange(Mc),
    [RoutingKey | _] = mc:routing_keys(Mc),
    Content = outgoing_content(Mc, State),
    State1 = send_reply(#'basic.get_ok'{delivery_tag  = DeliveryTag,
                                        redelivered   = Redelivered,
                                        exchange      = Exchange,
                                        routing_key   = RoutingKey,
                                        message_count = MessageCount},
                        Content, State),
    {noreply, record_sent(get, QueueType, DeliveryTag, not(NoAck), Msg0, State1)}.

outgoing_content(Mc, State = #ch{cfg = #conf{msg_interceptor_ctx = MsgIcptCtx}}) ->
    Mc1 = rabbit_msg_interceptor:intercept_outgoing(Mc, MsgIcptCtx),
    Mc2 = mc:convert(mc_amqpl, Mc1),
    writer_content(mc:protocol_state(Mc2), State).

writer_content(Content, #ch{pending_replies = untracked}) ->
    Content;
writer_content(Content, _State) ->
    mc_amqpl:prepare(store, Content).

init_tick_timer(State = #ch{tick_timer = undefined}) ->
    {ok, Interval} = application:get_env(rabbit, channel_tick_interval),
    State#ch{tick_timer = erlang:send_after(Interval, self(), tick)};
init_tick_timer(State) ->
    State.

reset_tick_timer(State) ->
    State#ch{tick_timer = undefined}.

cancel_tick_timer(#ch{tick_timer = undefined} = State) ->
    State;
cancel_tick_timer(#ch{tick_timer = TRef} = State) ->
    _ = erlang:cancel_timer(TRef, [{async, true}, {info, false}]),
    State#ch{tick_timer = undefined}.

now_millis() ->
    erlang:monotonic_time(millisecond).

get_operation_timeout_and_deadline() ->
    % NB: can't use get_operation_timeout because
    % this code may not be running via the channel Pid
    Timeout = ?CHANNEL_OPERATION_TIMEOUT,
    Deadline =  now_millis() + Timeout,
    {Timeout, Deadline}.

consumer_timeout_response() ->
    application:get_env(rabbit, consumer_timeout_response, notify_consumer).

handle_consumer_delivery_timeout(CTag, MsgIds, QName, State) ->
    Notify = consumer_timeout_response() =:= notify_consumer andalso
             client_supports_consumer_cancel_notify(State),
    Key = {QName, CTag},
    case Notify andalso consumer_on_queue(CTag, QName, State) of
        true ->
            notify_consumer_of_cancelation_after_delivery_timeout(CTag, QName, MsgIds, State);
        false when Notify andalso
                   is_map_key(Key, State#ch.server_cancelled_consumers) ->
            %% The channel already sent this consumer a `basic.cancel`, and the
            %% queue has returned these deliveries, so there is nothing to close
            %% the channel for.
            ?LOG_DEBUG("Consumer '~ts' on channel ~w and ~ts, already cancelled "
                       "by the server, had another delivery with message id ~b "
                       "time out; it was returned to the queue",
                       [CTag, State#ch.cfg#conf.channel, rabbit_misc:rs(QName),
                        hd(MsgIds)]),
            forget_held_deliveries(Key, MsgIds, State);
        false ->
            case still_unacked(QName, CTag, MsgIds, State) of
                true ->
                    %% The node is configured to use the pre-4.3 behavior, this
                    %% client does not advertise support for
                    %% `consumer_cancel_notify`, or the delivery came from
                    %% `basic.get` or from a consumer the client cancelled itself,
                    %% which never received a `basic.cancel`.
                    {_, State1} = handle_consumer_timed_out(CTag, hd(MsgIds), QName, State),
                    State1;
                false ->
                    %% The client's acknowledgement crossed the timeout.
                    ?LOG_DEBUG("Consumer '~ts' on channel ~w and ~ts had a delivery "
                               "with message id ~b time out after the client had "
                               "settled it",
                               [CTag, State#ch.cfg#conf.channel, rabbit_misc:rs(QName),
                                hd(MsgIds)]),
                    State
            end
    end.

%% Whether the channel still lists one of these deliveries as unacknowledged;
%% an acknowledgement in an uncommitted transaction has not settled it yet.
still_unacked(QName, CTag, MsgIds, #ch{unacked_message_q = UAMQ, tx = Tx}) ->
    InTx = case Tx of
               none -> [];
               {_, Acks} -> lists:append([L || {_, L} <- Acks])
           end,
    lists:any(fun (#pending_ack{queue = Q, tag = T, msg_id = MsgId}) ->
                      Q =:= QName andalso is_same_ctag(T, CTag) andalso
                          lists:member(MsgId, MsgIds)
              end, InTx ++ ?QUEUE:to_list(UAMQ)).

%% The channel lists a `basic.get' delivery under its integer delivery tag; a
%% quorum queue reports it under that tag as a binary, a classic queue as `none'.
is_same_ctag(CTag, CTag) -> true;
is_same_ctag(Int, Bin) when is_integer(Int), is_binary(Bin) -> integer_to_binary(Int) =:= Bin;
is_same_ctag(Int, none) when is_integer(Int) -> true;
is_same_ctag(_, _) -> false.

%% A tag in the consumer mapping can belong to a different queue than the
%% delivery that timed out, when it was reused after its consumer was removed.
consumer_on_queue(CTag, QName, #ch{consumer_mapping = CMap}) ->
    case maps:find(CTag, CMap) of
        {ok, {Q, _}} -> amqqueue:get_name(Q) =:= QName;
        error -> false
    end.

notify_consumer_of_cancelation_after_delivery_timeout(
  CTag, QName, MsgIds, #ch{pending_consumer_cancels = Pending} = State)
  when is_map_key(CTag, Pending) ->
    forget_held_deliveries({QName, CTag}, MsgIds, State);
notify_consumer_of_cancelation_after_delivery_timeout(
  CTag, QName, MsgIds, #ch{pending_consumer_cancels = Pending,
                           consumer_mapping = CMap} = State0) ->
    ok = send(#'basic.cancel'{consumer_tag = CTag, nowait = true}, State0),
    %% Cancelled at the queue now: settling its timed-out deliveries would
    %% otherwise make the queue deliver to it again.
    {Q, _} = maps:get(CTag, CMap),
    State = cancel_at_queue(CTag, Q, State0),
    TRef = erlang:start_timer(consumer_cancel_ok_timeout(), self(),
                              {consumer_cancel_ok_timeout, CTag}),
    remember_server_cancelled_consumer(
      QName, CTag, MsgIds, State#ch{pending_consumer_cancels = Pending#{CTag => TRef}}).

cancel_at_queue(CTag, Q, #ch{cfg = #conf{user = #user{username = Username}},
                             queue_states = QueueStates0} = State) ->
    Spec = #{consumer_tag => CTag,
             ok_msg => undefined,
             user => Username},
    case rabbit_misc:with_exit_handler(
           fun () -> {error, not_found} end,
           fun () -> rabbit_queue_type:cancel(Q, Spec, QueueStates0) end) of
        {ok, QueueStates} -> State#ch{queue_states = QueueStates};
        {error, not_found} -> State
    end.

-ifdef(TEST).
server_cancelled_consumers(Pid) ->
    %% `gen_server2` can wrap the callback module's state in its own record.
    #ch{server_cancelled_consumers = Cancelled} = case sys:get_state(Pid) of
                                                      #ch{} = Ch -> Ch;
                                                      Wrapped -> element(4, Wrapped)
                                                  end,
    Cancelled.
-endif.

handle_held_timeouts(CTag, #ch{awaiting_consume_ok = Awaiting0} = State) ->
    case maps:take(CTag, Awaiting0) of
        {Held, Awaiting} ->
            lists:foldl(fun ({QName, MsgIds}, S) ->
                                handle_consumer_delivery_timeout(CTag, MsgIds, QName, S)
                        end, State#ch{awaiting_consume_ok = Awaiting}, lists:reverse(Held));
        error ->
            State
    end.

consumer_cancel_ok_timeout() ->
    application:get_env(rabbit, consumer_cancel_ok_timeout,
                        ?CONSUMER_CANCEL_OK_TIMEOUT).

%% Records the deliveries the queue still has checked out to a consumer the
%% server just cancelled, leaving out `Released`, which it has returned.
remember_server_cancelled_consumer(QName, CTag, Released,
                                   #ch{unacked_message_q = UAMQ,
                                       tx = Tx,
                                       released_deliveries = Returned,
                                       server_cancelled_consumers = Cancelled} = State) ->
    InTx = case Tx of
               none -> [];
               {_, Acks} -> lists:append([L || {_, L} <- Acks])
           end,
    Held0 = sets:from_list(
              [MsgId || #pending_ack{queue = Q, tag = T, msg_id = MsgId, delivery_tag = DTag}
                            <- InTx ++ ?QUEUE:to_list(UAMQ),
                        Q =:= QName, T =:= CTag, not is_map_key(DTag, Returned)],
              [{version, 2}]),
    Held = sets:subtract(Held0, sets:from_list(Released, [{version, 2}])),
    Key = {QName, CTag},
    State#ch{server_cancelled_consumers =
                 case sets:is_empty(Held) of
                     true -> maps:remove(Key, Cancelled);
                     false -> Cancelled#{Key => Held}
                 end}.

forget_held_deliveries(Key, MsgIds, #ch{server_cancelled_consumers = Cancelled} = State) ->
    case Cancelled of
        #{Key := Held0} ->
            Held = lists:foldl(fun sets:del_element/2, Held0, MsgIds),
            State#ch{server_cancelled_consumers =
                         case sets:is_empty(Held) of
                             true -> maps:remove(Key, Cancelled);
                             false -> Cancelled#{Key := Held}
                         end};
        _ ->
            State
    end.

%% Called when deliveries are settled with the queue, which inside a
%% transaction is at commit rather than at the acknowledgement.
forget_settled_deliveries(_Settled, #ch{server_cancelled_consumers = Cancelled} = State)
  when map_size(Cancelled) =:= 0 ->
    State;
forget_settled_deliveries(Settled, #ch{released_deliveries = Returned} = State) ->
    lists:foldl(fun (#pending_ack{delivery_tag = DTag}, S) when is_map_key(DTag, Returned) ->
                        S;
                    (#pending_ack{queue = QName, tag = CTag, msg_id = MsgId}, S) ->
                        forget_held_deliveries({QName, CTag}, [MsgId], S)
                end, State, Settled).

%% Marks the entries for the deliveries the queue returned. An entry already
%% marked can share its message id, so the newest unmarked one is the match.
mark_released(QName, CTag, MsgIds, #ch{unacked_message_q = UAMQ, tx = Tx,
                                       released_deliveries = Returned0} = State) ->
    InTx = case Tx of
               none -> [];
               {_, Acks} -> lists:append([L || {_, L} <- Acks])
           end,
    Wanted = sets:from_list(MsgIds, [{version, 2}]),
    ByMsgId = lists:foldl(
                fun (#pending_ack{queue = Q, tag = T, msg_id = MsgId, delivery_tag = DTag}, Acc)
                      when Q =:= QName ->
                        case is_same_ctag(T, CTag) andalso
                             sets:is_element(MsgId, Wanted) andalso
                             not is_map_key(DTag, Returned0) of
                            true -> Acc#{MsgId => DTag};
                            false -> Acc
                        end;
                    (_, Acc) ->
                        Acc
                end, #{},
                lists:keysort(#pending_ack.delivery_tag, InTx ++ ?QUEUE:to_list(UAMQ))),
    Returned = maps:fold(fun (_, DTag, Acc) -> Acc#{DTag => true} end, Returned0, ByMsgId),
    State#ch{released_deliveries = Returned}.

%% Splits off the entries the queue already returned, which are settled here
%% only, and forgets them.
without_released(Acks, #ch{released_deliveries = Returned} = State)
  when map_size(Returned) =:= 0 ->
    {Acks, State};
without_released(Acks, #ch{released_deliveries = Returned0} = State) ->
    {Released, Live} = lists:partition(
                         fun (#pending_ack{delivery_tag = DTag}) ->
                                 is_map_key(DTag, Returned0)
                         end, Acks),
    Returned = maps:without([DTag || #pending_ack{delivery_tag = DTag} <- Released],
                            Returned0),
    {Live, State#ch{released_deliveries = Returned}}.

clear_pending_consumer_cancel(CTag, #ch{pending_consumer_cancels = Pending} = State) ->
    case maps:take(CTag, Pending) of
        {TRef, Pending1} ->
            _ = erlang:cancel_timer(TRef, [{async, true}, {info, false}]),
            State#ch{pending_consumer_cancels = Pending1};
        error ->
            State
    end.

handle_consumer_timed_out(ConsumerTag, MsgId, QName,
                          #ch{cfg = #conf{channel = Channel}} = State) ->
    ?LOG_WARNING("Consumer '~ts' on channel ~w and ~ts has timed out "
                 "waiting for a consumer acknowledgement of a delivery with
                 message id of ~b. "
                 "This timeout value can be configured, see consumers doc guide to learn more",
                 [ConsumerTag,
                  Channel,
                  rabbit_misc:rs(QName),
                  MsgId]),
    Ex = rabbit_misc:amqp_error(precondition_failed,
                                "delivery acknowledgement on channel ~w timed out. "
                                "This timeout value can be configured, see consumers doc guide to learn more",
                                [Channel], none),
    handle_exception(Ex, State).

handle_queue_actions(Actions, State) ->
    lists:foldl(
      fun({settled, QRef, MsgSeqNos}, S0) ->
              confirm(MsgSeqNos, QRef, S0);
         ({rejected, _QRef, _Reason, MsgSeqNos}, S0) ->
              {U, Rej} =
              lists:foldr(
                fun(SeqNo, {U1, Acc}) ->
                        case rabbit_confirms:reject(SeqNo, U1) of
                            {ok, MX, U2} ->
                                {U2, [MX | Acc]};
                            {error, not_found} ->
                                {U1, Acc}
                        end
                end, {S0#ch.unconfirmed, []}, MsgSeqNos),
              S = S0#ch{unconfirmed = U},
              record_rejects(Rej, S);
         ({released, QRef, CTag, MsgSeqNos, timeout}, S0) ->
              S1 = mark_released(QRef, CTag, MsgSeqNos, S0),
              case S1#ch.awaiting_consume_ok of
                  #{CTag := Held} = Awaiting ->
                      S1#ch{awaiting_consume_ok =
                                Awaiting#{CTag := [{QRef, MsgSeqNos} | Held]}};
                  _ ->
                      handle_consumer_delivery_timeout(CTag, MsgSeqNos, QRef, S1)
              end;
         ({deliver, CTag, AckRequired, Msgs}, S0) ->
              handle_deliver(CTag, AckRequired, Msgs, S0);
         ({queue_down, QRef}, S0) ->
              handle_consuming_queue_down_or_eol(QRef, S0);
         ({block, QRef}, S0) ->
              credit_flow:block(QRef),
              S0;
         ({unblock, QName}, S0) ->
              credit_flow:unblock(QName),
              S0;
         (_Action, S0) ->
              S0
      end, State, Actions).

handle_eol(QName, State0) ->
    State1 = handle_consuming_queue_down_or_eol(QName, State0),
    {ConfirmMXs, Unconfirmed} = rabbit_confirms:remove_queue(QName, State1#ch.unconfirmed),
    State2 = State1#ch{unconfirmed = Unconfirmed},
    %% Deleted queue is a special case.
    %% Do not nack the "rejected" messages.
    State3 = record_confirms(ConfirmMXs, State2),
    _ = erase_queue_stats(QName),
    QStates = rabbit_queue_type:remove(QName, State3#ch.queue_states),
    State = State3#ch{queue_states = QStates},
    noreply_coalesce(State).

maybe_increase_global_publishers(#ch{publishing_mode = true} = State0) ->
    State0;
maybe_increase_global_publishers(State0) ->
    rabbit_global_counters:publisher_created(amqp091),
    State0#ch{publishing_mode = true}.

maybe_decrease_global_publishers(#ch{publishing_mode = false}) ->
    ok;
maybe_decrease_global_publishers(#ch{publishing_mode = true}) ->
    rabbit_global_counters:publisher_deleted(amqp091).

is_global_qos_permitted() ->
    rabbit_deprecated_features:is_permitted(global_qos).

-spec unsupported_single_active_consumer_error(amqqueue:amqqueue()) -> no_return().
unsupported_single_active_consumer_error(Q) ->
    rabbit_misc:protocol_error(
      resource_locked,
      "cannot obtain access to locked ~ts. basic.get operations "
      "are not supported by ~p queues with single active consumer",
      [rabbit_misc:rs(amqqueue:get_name(Q)),
       rabbit_queue_type:short_alias_of(amqqueue:get_type(Q))]).

cancel_consumer(ConsumerTag, NoWait, OkMsg, State0) ->
    case cancel_consumer0(ConsumerTag, NoWait, OkMsg, State0) of
        {noreply, State} ->
            {noreply, handle_held_timeouts(ConsumerTag, State)};
        {reply, Reply, State} ->
            {reply, Reply, handle_held_timeouts(ConsumerTag, State)}
    end.

remove_queue_consumer(QName, CTag, QCons) ->
    case maps:find(QName, QCons) of
        error ->
            QCons;
        {ok, CTags} ->
            CTags1 = gb_sets:delete_any(CTag, CTags),
            case gb_sets:is_empty(CTags1) of
                true -> maps:remove(QName, QCons);
                false -> maps:put(QName, CTags1, QCons)
            end
    end.

cancel_consumer0(ConsumerTag, NoWait, OkMsg, State0) ->
    %% A consumer awaiting its `basic.cancel_ok` was cancelled at the queue
    %% already, and a second cancel there would count it out twice.
    CancelledAtQueue = is_map_key(ConsumerTag, State0#ch.pending_consumer_cancels),
    #ch{cfg = #conf{user = #user{username = Username}},
        consumer_mapping = ConsumerMapping,
        queue_consumers = QCons,
        queue_states = QueueStates0} = State =
        clear_pending_consumer_cancel(ConsumerTag, State0),
    case maps:find(ConsumerTag, ConsumerMapping) of
        error ->
            %% Spec requires we ignore this situation.
            return_ok(State, NoWait, OkMsg);
        {ok, {Q, _CParams}} when CancelledAtQueue ->
            rabbit_global_counters:consumer_deleted(amqp091),
            return_ok(State#ch{consumer_mapping = maps:remove(ConsumerTag, ConsumerMapping),
                               queue_consumers = remove_queue_consumer(
                                                   amqqueue:get_name(Q), ConsumerTag, QCons)},
                      NoWait, OkMsg);
        {ok, {Q, _CParams}} when ?is_amqqueue(Q) ->
            QName = amqqueue:get_name(Q),
            ConsumerMapping1 = maps:remove(ConsumerTag, ConsumerMapping),
            QCons1 = case maps:find(QName, QCons) of
                         error ->
                             QCons;
                         {ok, CTags} ->
                             CTags1 = gb_sets:delete(ConsumerTag, CTags),
                             case gb_sets:is_empty(CTags1) of
                                 true ->
                                     maps:remove(QName, QCons);
                                 false ->
                                     maps:put(QName, CTags1, QCons)
                             end
                     end,
            NewState = State#ch{consumer_mapping = ConsumerMapping1,
                                queue_consumers  = QCons1},
            %% In order to ensure that no more messages are sent to
            %% the consumer after the cancel_ok has been sent, we get
            %% the queue process to send the cancel_ok on our
            %% behalf. If we were sending the cancel_ok ourselves it
            %% might overtake a message sent previously by the queue.
            Spec = #{consumer_tag => ConsumerTag,
                     ok_msg => ok_msg(NoWait, OkMsg),
                     user => Username},
            case rabbit_misc:with_exit_handler(
                   fun () -> {error, not_found} end,
                   fun () ->
                           rabbit_queue_type:cancel(Q, Spec, QueueStates0)
                   end) of
                {ok, QueueStates} ->
                    rabbit_global_counters:consumer_deleted(amqp091),
                    {noreply, NewState#ch{queue_states = QueueStates}};
                {error, not_found} ->
                    %% Spec requires we ignore this situation.
                    return_ok(NewState, NoWait, OkMsg)
            end
    end.
