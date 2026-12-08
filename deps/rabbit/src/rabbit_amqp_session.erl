%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.  All rights reserved.
%%

-module(rabbit_amqp_session).

-compile({inline, [maps_update_with/4]}).

-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("amqp10_common/include/amqp10_filter.hrl").
-include("rabbit_amqp.hrl").
-include("rabbit_queue_type.hrl").
-include("rabbit_global_counters.hrl").
-include("mc.hrl").

-rabbit_deprecated_feature(
   {amqp_address_v1,
    #{deprecation_phase => removed,
      doc_url => "https://www.rabbitmq.com/docs/amqp#addresses",
      messages =>
      #{when_removed =>
        "RabbitMQ AMQP address version 1 has been removed. "
        "Clients must use RabbitMQ AMQP address version 2."
       }}
   }).

-rabbit_deprecated_feature(
   {amqp_filter_set_bug,
    #{deprecation_phase => removed,
      doc_url => "https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-filter-set"
     }}).

%% This is the link credit that we grant to sending clients.
%% We are free to choose whatever we want, sending clients must obey.
%% Default soft limits / credits in deps/rabbit/Makefile are:
%% 32 for quorum queues
%% 256 for streams
%% 400 for classic queues
%% Note however that rabbit_channel can easily overshoot quorum queues' soft limit by 300 due to
%% higher credit_flow_default_credit setting.
%% If link target is a queue (rather than an exchange), we could use one of these depending
%% on target queue type. For the time being just use a static value that's something in between.
%% In future, we could dynamically grow (or shrink) the link credit we grant depending on how fast
%% target queue(s) actually confirm messages: see paper "Credit-Based Flow Control for ATM Networks"
%% from 1995, section 4.2 "Static vs. adaptive credit control" for pros and cons.
%% We choose a default of 170 because 170 x 1.5 = 255 which is still below DEFAULT_MAX_QUEUE_CREDIT of 256.
%% We use "x 1.5" in this calculation because we grant 170 new credit half way through leading to maximum
%% 85 + 170 = 255 unconfirmed in-flight messages to the target queue.
%% By staying below DEFAULT_MAX_QUEUE_CREDIT, we avoid situations where a single client is able to enqueue
%% faster to a quorum queue than to consume from it. (Remember that a quorum queue fsyncs each credit top
%% up and batch of enqueues.)
-define(DEFAULT_MAX_LINK_CREDIT, 170).
%% Initial and maximum link credit that we grant to a sending queue.
%% Only when we sent sufficient messages to the writer proc, we will again grant
%% credits to the sending queue. We have this limit in place to ensure that our
%% session proc won't be flooded with messages by the sending queue, especially
%% if we are throttled sending messages to the client either by the writer proc
%% or by remote-incoming window (i.e. session flow control).
-define(DEFAULT_MAX_QUEUE_CREDIT, 256).
-define(DEFAULT_MAX_INCOMING_WINDOW, 400).
%% Max deferral tokens per `FLOW` frame, and combined across stashed frames.
-define(MAX_DEFERRAL_TOKENS, 256).
%% Maximum byte length of a single deferral token. Tokens are stored as Ra
%% command/queue-state map keys, so an unbounded client-chosen string would
%% inflate both.
-define(MAX_DEFERRAL_TOKEN_SIZE, 256).
-define(MAX_MANAGEMENT_LINK_CREDIT, 8).
-define(MAX_CONTROL_LINK_CREDIT, 8).
-define(DEFAULT_TXN_MAX_OPERATIONS, 10_000).
-define(DEFAULT_TXN_APPLY_TIMEOUT, 30_000).
-define(TXN_COMMIT_ATTEMPTS, 3).
-define(XA_CAPABILITY, {symbol, <<"rabbitmq:xa">>}).
-define(XA_XID, <<"rabbitmq:xid">>).
-define(XA_ANN_XIDS, {symbol, <<"x-opt-rabbitmq-xids">>}).
-define(XA_ANN_MORE, {symbol, <<"x-opt-rabbitmq-more">>}).
-define(XA_ERROR_DUPLICATE_ID, {symbol, <<"rabbitmq:xa:duplicate-id">>}).
-define(XA_ERROR_PROTOCOL_ERROR, {symbol, <<"rabbitmq:xa:protocol-error">>}).
-define(XA_ERROR_HEURISTIC_ROLLBACK, {symbol, <<"rabbitmq:xa:heuristic-rollback">>}).
-define(XA_ERROR_HEURISTIC_COMMIT, {symbol, <<"rabbitmq:xa:heuristic-commit">>}).
-define(XA_RECOVER_PAGE_SIZE, 100).
%% A key in the process dictionary, see commit_txn/1.
-define(TXN_COMMIT_ATTEMPTED, txn_commit_attempted).
-define(MANAGEMENT_NODE_ADDRESS, <<"/management">>).
-define(UINT_OUTGOING_WINDOW, {uint, ?UINT_MAX}).
%% "The next-outgoing-id MAY be initialized to an arbitrary value" [2.5.6]
-define(INITIAL_OUTGOING_TRANSFER_ID, 0).
%% "Note that, despite its name, the delivery-count is not a count but a
%% sequence number initialized at an arbitrary point by the sender." [2.6.7]
-define(INITIAL_DELIVERY_COUNT, 0).
-define(INITIAL_OUTGOING_DELIVERY_ID, 0).
-define(UINT(N), {uint, N}).
%% [3.4]
-define(OUTCOMES, [?V_1_0_SYMBOL_ACCEPTED,
                   ?V_1_0_SYMBOL_REJECTED,
                   ?V_1_0_SYMBOL_RELEASED,
                   ?V_1_0_SYMBOL_MODIFIED]).
%% The queue process monitors our session process. When our session process
%% terminates (abnormally) any messages checked out to our session process
%% will be requeued. That's why the we only support RELEASED as the default outcome.
-define(DEFAULT_OUTCOME, #'v1_0.released'{}).
-define(DEFAULT_EXCHANGE_NAME, <<>>).
-define(PROTOCOL, amqp10).
-define(MAX_PERMISSION_CACHE_SIZE, 12).
-define(HIBERNATE_AFTER, 6_000).
%% Management stats requests resolve one session at a time, so keep this short.
-define(CONNECTION_PID_TIMEOUT, 1_000).
-define(CAP_VOLATILE_QUEUE, <<"rabbitmq:volatile-queue">>).
-define(CAP_RESUMABLE_LINK, <<"rabbitmq:resumable-link">>).

%% The following capabilities are defined in amqp-bindmap-jms-v1.0-wd10 [5.2]
%% and sent by Qpid JMS client.
-define(CAP_TOPIC, <<"topic">>).
-define(CAP_TEMPORARY_TOPIC, <<"temporary-topic">>).
-define(CAP_TEMPORARY_QUEUE, <<"temporary-queue">>).

-export([start_link/10,
         process_frame/2,
         list_local/0,
         conserve_resources/3,
         check_resource_access/4,
         check_read_permitted_on_topic/4,
         check_write_permitted_on_topics/4,
         reset_authz/2,
         info/1,
         connection_pid/1,
         is_local/1,
         outcomes/1
        ]).

-export([init/1,
         terminate/2,
         handle_call/3,
         handle_cast/2,
         handle_info/2,
         format_status/1]).

-import(rabbit_amqp_util,
        [protocol_error/3]).
-import(serial_number,
        [add/2,
         compare/2,
         range_size/2]).
-import(rabbit_misc,
        [queue_resource/2,
         exchange_resource/2]).

-type permission_cache() :: [{rabbit_types:r(exchange | queue),
                              rabbit_types:permission_atom()}].
-type topic_permission_cache() :: [{rabbit_types:r(topic),
                                    rabbit_types:routing_key(),
                                    rabbit_types:permission_atom()}].

-type transfer_frame_body() :: [Performative :: #'v1_0.transfer'{} |
                                Payload :: iolist()].

-type outcome() :: #'v1_0.accepted'{} | #'v1_0.rejected'{} |
                   #'v1_0.released'{} | #'v1_0.modified'{}.

-export_type([permission_cache/0,
              topic_permission_cache/0]).

%% incoming multi transfer delivery [2.6.14]
-record(multi_transfer_msg, {
          payload_fragments_rev :: [binary(),...],
          payload_size :: non_neg_integer(),
          delivery_id :: delivery_number(),
          settled :: boolean(),
          txn_id :: undefined | rabbit_txn_log:txn_id()
         }).

%% For AMQP management operations, we require a link pair as described in
%% https://docs.oasis-open.org/amqp/linkpair/v1.0/cs01/linkpair-v1.0-cs01.html
-record(management_link_pair, {
          client_terminus_address,
          incoming_half :: unattached | link_handle(),
          outgoing_half :: unattached | link_handle(),
          %% Number of responses in `outgoing_pending`. Credit for further requests
          %% is granted only once this is 0, which bounds the buffered responses.
          pending_responses = 0 :: non_neg_integer(),
          %% The drain field of a FLOW owed on the outgoing half. It is sent once
          %% `pending_responses` is 0 so that it does not overtake responses.
          flow_reply = none :: none | boolean()
         }).

%% Incoming or outgoing half of the link pair.
-record(management_link, {
          name :: binary(),
          delivery_count :: sequence_no(),
          credit :: rabbit_queue_type:credit(),
          max_message_size :: unlimited | pos_integer()
         }).

-record(incoming_link, {
          name :: binary(),
          snd_settle_mode :: snd_settle_mode(),
          target_address :: null | binary(),
          %% The exchange is either defined in the ATTACH frame and static for
          %% the life time of the link or dynamically provided in each message's
          %% "to" field (address v2).
          exchange :: rabbit_types:exchange() | rabbit_exchange:name() | to,
          %% The routing key is either defined in the ATTACH frame and static for
          %% the life time of the link or dynamically provided in each message's
          %% "to" field.
          %% (A publisher can set additional routing keys via the x-cc message annotation.)
          routing_key :: rabbit_types:routing_key() | to,
          %% queue_name_bin is only set if the link target address refers to a queue.
          queue_name_bin :: undefined | rabbit_misc:resource_name(),
          dynamic :: boolean(),
          max_message_size :: pos_integer(),
          delivery_count :: sequence_no(),
          credit :: rabbit_queue_type:credit(),
          %% TRANSFER delivery IDs published to queues but not yet confirmed by queues
          incoming_unconfirmed_map = #{} :: #{delivery_number() =>
                                              {#{rabbit_amqqueue:name() := ok},
                                               IsTransferSettled :: boolean(),
                                               AtLeastOneQueueConfirmed :: boolean(),
                                               undefined | rabbit_txn_log:txn_id()}},
          multi_transfer_msg :: undefined | #multi_transfer_msg{}
         }).

%% A credit request from the client (receiver) as sent in the FLOW frame.
-record(credit_req, {
          delivery_count :: sequence_no(),
          credit :: rabbit_queue_type:credit(),
          drain :: boolean(),
          echo :: boolean(),
          tokens = [] :: [binary()]
         }).

%% Link flow control state for link between client (receiver) and us (sender).
-record(client_flow_ctl, {
          delivery_count :: sequence_no(),
          credit :: rabbit_queue_type:credit(),
          echo :: boolean(),
          properties :: link_state_properties()
         }).

%% Link flow control state for link between us (receiver) and queue (sender).
-record(queue_flow_ctl, {
          delivery_count :: sequence_no(),
          %% We cap the actual credit we grant to the sending queue.
          %% If client_flow_ctl.credit is larger than max_queue_credit,
          %% we will top up in batches to the sending queue.
          credit :: rabbit_queue_type:credit(),
          drain :: boolean()
         }).

-record(outgoing_link, {
          name :: binary(),
          source_address :: binary(),
          %% Although the source address of a link might be an exchange name and binding key
          %% or a topic filter, an outgoing link will always consume from a queue.
          queue_name :: rabbit_amqqueue:name(),
          queue_type :: rabbit_queue_type:queue_type(),
          dynamic :: boolean(),
          send_settled :: boolean(),
          max_message_size :: unlimited | pos_integer(),
          filter :: list(),

          %% We use a dual link approach for messages we send to the client.
          %% We hold link flow control state for the link to the receiving
          %% client and for the link to the sending queue.
          client_flow_ctl :: #client_flow_ctl{},
          queue_flow_ctl :: #queue_flow_ctl{},
          %% 'true' means:
          %% * we haven't processed a credit reply yet since we last sent
          %%   a credit request to the sending queue.
          %% * a credit request is certainly in flight
          %% * possibly multiple credit requests are in flight (e.g. rabbit_fifo_client
          %%   will re-send credit requests on our behalf on quorum queue leader changes)
          %% 'false' means:
          %% * we processed a credit reply since we last sent a credit request to the sending queue
          %% * probably no credit request is in flight, but there might be
          %%   (we aren't sure since we don't use correlations for credit requests)
          at_least_one_credit_req_in_flight :: boolean(),
          %% While at_least_one_credit_req_in_flight is true, we stash the
          %% latest credit request from the receiving client.
          stashed_credit_req :: none | #credit_req{},
          %% Consumer timeout log level
          timeout_log_level :: warning | debug,
          %% Whether this link got established to unsubscribe a JMS durable subscription.
          %% see amqp-bindmap-jms-v1.0-wd10 8.8
          is_jms_subscription_lookup = false :: boolean(),
          %% For a resumable link: the consumer key that delivery tags carry,
          %% and the deliveries that are sent again with `resume = true'.
          resume = none :: none | #{key := non_neg_integer(),
                                    resuming := #{rabbit_amqqueue:msg_id() => true}}
         }).

-record(outgoing_unsettled, {
          %% The queue sent us this consumer scoped sequence number.
          msg_id :: rabbit_amqqueue:msg_id(),
          consumer_tag :: rabbit_types:ctag(),
          queue_name :: rabbit_amqqueue:name()
         }).

-record(pending_delivery, {
          %% A large message can be split into multiple transfer frames.
          frames :: [transfer_frame_body(), ...],
          queue_ack_required :: boolean(),
          delivery_id :: delivery_number(),
          outgoing_unsettled :: #outgoing_unsettled{}
         }).

-record(pending_management_delivery, {
          link_name :: binary(),
          %% A large message can be split into multiple transfer frames.
          frames :: [transfer_frame_body(), ...]
         }).

%% Link from the transaction controller (client) to our coordinator [4.2].
-record(control_link, {
          handle :: link_handle(),
          name :: binary(),
          delivery_count :: sequence_no(),
          credit :: rabbit_queue_type:credit(),
          %% Whether errors can be sent with the rejected outcome.
          %% Otherwise, the control link must be detached [4.2].
          rejected_outcome :: boolean(),
          %% The delivery ID of a declare received after the previous
          %% transaction was discharged but before it had finished.
          held_declare :: undefined | {delivery_number(),
                                       undefined | rabbit_txn_log:xid()},
          xa = false :: boolean()
         }).

%% Completion of an XA branch by Xid, which can arrive on any session, or of a
%% transaction of this session that committed and outlived the apply timeout.
-record(xa_completion, {
          %% undefined once the reply has been sent.
          delivery_id :: undefined | delivery_number(),
          outcome :: commit | abort,
          discharging :: #{rabbit_amqqueue:name() => ok},
          %% false if a participant was not found. Our view of the metadata
          %% store can lag behind, so the sweep of the log decides instead.
          forget :: boolean(),
          timer :: reference()
         }).

-record(txn, {
          id :: rabbit_txn_log:txn_id(),
          %% A transaction is:
          %% * committing once it has been discharged with fail = false
          %% * committed once the commit record has been written
          %% * aborting while the participants apply the abort.
          %% An XA branch is `preparing` after `xa-prepare`, and
          %% `preparing_queues` while its participants prepare.
          status = open :: open | rollback_only | committing | committed | aborting |
                           preparing | preparing_queues,
          %% Set for an XA branch.
          xid :: undefined | rabbit_txn_log:xid(),
          rollback_reason :: undefined | #'v1_0.error'{},
          %% Queues that have been sent transactional work.
          participants = #{} :: #{rabbit_amqqueue:name() => ok},
          %% Transactional work that not all queues have confirmed yet. A
          %% settlement maps to its queue.
          unconfirmed = #{} :: #{{link_handle(), delivery_number()} => ok,
                                 {settle, rabbit_types:ctag(), integer()} =>
                                     rabbit_amqqueue:name()},
          %% Participants that have not applied the outcome yet.
          discharging = #{} :: #{rabbit_amqqueue:name() => ok},
          %% false if a participant went down after the commit record, so that
          %% the sweep of the log decides whether it has applied the commit.
          forget = true :: boolean(),
          num_ops = 0 :: non_neg_integer(),
          %% Deliveries retired in this transaction. They are removed from
          %% outgoing_unsettled_map until the outcome is decided.
          retired = #{} :: #{delivery_number() =>
                             {#outgoing_unsettled{},
                              ClientSettled :: boolean(),
                              outcome()}},
          discharged = false :: boolean(),
          %% Delivery ID of the discharge transfer on the control link
          %% until we have replied to the discharge.
          discharge_id :: undefined | delivery_number(),
          timer :: reference()
         }).

-record(cfg, {
          outgoing_max_frame_size :: unlimited | pos_integer(),
          container_id :: binary(),
          reader_pid :: rabbit_types:connection(),
          writer_pid :: pid(),
          user :: rabbit_types:user(),
          vhost :: rabbit_types:vhost(),
          %% We just use the incoming (AMQP 1.0) channel number.
          channel_num :: non_neg_integer(),
          %% We tolerate our incoming_window to be violated by up to this number of
          %% excess TRANSFERs. If the client sends us even more TRANSFERs, we will
          %% close the session with session error window-violation.
          %% Unless we decrease our incoming_window dynamically, we are strict by
          %% default and don't allow for any excess TRANSFERs.
          incoming_window_margin = 0 :: non_neg_integer(),
          resource_alarms :: sets:set(rabbit_alarm:resource_alarm_source()),
          trace_state :: rabbit_trace:state(),
          conn_name :: binary(),
          max_handle :: link_handle(),
          max_incoming_window :: pos_integer(),
          max_link_credit :: pos_integer(),
          max_queue_credit :: pos_integer(),
          msg_interceptor_ctx :: rabbit_msg_interceptor:context(),
          %% Whether the peer advertised itself as a JMS client.
          is_jms :: boolean()
         }).

-record(state, {
          cfg :: #cfg{},

          %% The following 5 fields are state for session flow control.
          %% See section 2.5.6.
          %%
          %% We omit outgoing-window. We keep the outgoing-window always large and don't
          %% restrict ourselves delivering messages fast to AMQP clients because keeping an
          %% #outgoing_unsettled{} entry in the outgoing_unsettled_map requires far less
          %% memory than holding the message payload in the outgoing_pending queue.
          %%
          %% expected implicit transfer-id of next incoming TRANSFER
          next_incoming_id :: transfer_number(),
          %% Defines the maximum number of incoming transfer frames that we can currently receive.
          %% This value is chosen by us.
          %% Purpose:
          %% 1. It protects our session process from being overloaded, and
          %% 2. Since frames have a maximum size for a given connection, this provides flow control based
          %% on the number of bytes transmitted, and therefore protects our platform, i.e. RabbitMQ as a
          %% whole. We will set this window to 0 if a cluster wide memory or disk alarm occurs (see module
          %% rabbit_alarm) to stop receiving incoming TRANSFERs.
          %% (It's an optional feature: If we wanted we could always keep that window huge, i.e. not
          %% shrinking the window when we receive a TRANSFER. However, we do want to use that feature
          %% due to aforementioned purposes.)
          %% Can become negative up to -incoming_window_margin when client overshoots our window.
          incoming_window :: integer(),
          %% implicit transfer-id of our next outgoing TRANSFER
          next_outgoing_id :: transfer_number(),
          %% Defines the maximum number of outgoing transfer frames that we are
          %% currently allowed to send. This value is chosen by the AMQP client.
          remote_incoming_window :: non_neg_integer(),
          %% This field is informational.
          %% It reflects the maximum number of incoming TRANSFERs that may arrive without exceeding
          %% the AMQP client's own outgoing-window.
          %% When this window shrinks, it is an indication of outstanding transfers (from AMQP client
          %% to us) which we need to settle (after receiving confirmations from target queues) for
          %% the window to grow again.
          remote_outgoing_window :: non_neg_integer(),

          %% These messages were received from queues thanks to sufficient link credit.
          %% However, they are buffered here due to session flow control
          %% (when remote_incoming_window <= 0) before being sent to the AMQP client.
          %%
          %% FLOW frames (and credit reply actions) are stored here as well because for a specific outgoing link
          %% the order in which we send TRANSFER and FLOW frames is important. An outgoing FLOW frame with link
          %% flow control information must not overtake a TRANSFER frame for the same link just because
          %% we are throttled by session flow control. (However, we can still send outgoing FLOW frames
          %% that contain only session flow control information, i.e. where the FLOW's 'handle' field is not set.)
          %% Example:
          %% A receiver grants our queue 2 credits with drain=true and the queue only has 1 message available.
          %% Even when we are limited by session flow control, we must make sure to first send the TRANSFER to the
          %% client (once the remote_incoming_window got opened) followed by the FLOW with drain=true and credit=0
          %% and advanced delivery count. Otherwise, we would violate the AMQP protocol spec.
          outgoing_pending = queue:new() :: queue:queue(#pending_delivery{} |
                                                        rabbit_queue_type:credit_reply_action() |
                                                        #pending_management_delivery{} |
                                                        #'v1_0.flow'{}),

          %% The link or session endpoint assigns each message a unique delivery-id
          %% from a session scoped sequence number.
          %%
          %% Do not confuse this field with next_outgoing_id:
          %% Both are session scoped sequence numbers, but initialised at different arbitrary values.
          %%
          %% next_outgoing_id is an implicit ID, i.e. not sent in the TRANSFER frame.
          %% outgoing_delivery_id is an explicit ID, i.e. sent in the TRANSFER frame.
          %%
          %% next_outgoing_id is incremented per TRANSFER frame.
          %% outgoing_delivery_id is incremented per message.
          %% Remember that a large message can be split up into multiple TRANSFER frames.
          outgoing_delivery_id :: delivery_number(),

          %% Links are unidirectional.
          %% We receive messages from clients on incoming links.
          incoming_links = #{} :: #{link_handle() => #incoming_link{}},
          %% We send messages to clients on outgoing links.
          outgoing_links = #{} :: #{link_handle() => #outgoing_link{}},

          management_link_pairs = #{} :: #{LinkName :: binary() => #management_link_pair{}},
          incoming_management_links = #{} :: #{link_handle() => #management_link{}},
          outgoing_management_links = #{} :: #{link_handle() => #management_link{}},

          %% At most one control link and one transaction per session.
          control_link :: undefined | #control_link{},
          txn :: undefined | #txn{},

          %% TRANSFER delivery IDs published to consuming clients but not yet acknowledged by clients.
          outgoing_unsettled_map = #{} :: #{delivery_number() => #outgoing_unsettled{}},

          %% Queue actions that we will process later such that we can confirm and reject
          %% delivery IDs in ranges to reduce the number of DISPOSITION frames sent to the client.
          stashed_rejected = [] :: [{rejected,
                                     rabbit_amqqueue:name(),
                                     rabbit_queue_type:reject_reason(),
                                     [{link_handle(), delivery_number()},...]}],
          stashed_settled = [] :: [{settled,
                                    rabbit_amqqueue:name(),
                                    [{link_handle(), delivery_number()},...]}],
          %% Classic queues that are down.
          stashed_down = []:: [rabbit_amqqueue:name()],
          %% Queues that got deleted.
          stashed_eol = [] :: [rabbit_amqqueue:name()],
          %% The queue spontaneously released messages since the consumer did not settle in time.
          stashed_consumer_timeout = #{} :: #{{rabbit_types:ctag(),
                                               rabbit_amqqueue:msg_id()} => true},

          queue_states = rabbit_queue_type:init() :: rabbit_queue_type:state(),
          xa_completions = #{} :: #{rabbit_txn_log:txn_id() => #xa_completion{}},
          permission_cache = [] :: permission_cache(),
          topic_permission_cache = [] :: topic_permission_cache()
         }).

-type state() :: #state{}.

start_link(ReaderPid, WriterPid, ChannelNum, FrameMax,
           User, Vhost, ContainerId, ConnName, IsJms, BeginFrame) ->
    Args = {ReaderPid, WriterPid, ChannelNum, FrameMax,
            User, Vhost, ContainerId, ConnName, IsJms, BeginFrame},
    Opts = [{hibernate_after, ?HIBERNATE_AFTER}],
    gen_server:start_link(?MODULE, Args, Opts).

process_frame(Pid, FrameBody) ->
    gen_server:cast(Pid, {frame_body, FrameBody}).

init({ReaderPid, WriterPid, ChannelNum, MaxFrameSize, User, Vhost, ContainerId, ConnName, IsJms,
      #'v1_0.begin'{
         %% "If a session is locally initiated, the remote-channel MUST NOT be set." [2.7.2]
         remote_channel = undefined,
         next_outgoing_id = ?UINT(RemoteNextOutgoingId),
         incoming_window = ?UINT(RemoteIncomingWindow),
         outgoing_window = ?UINT(RemoteOutgoingWindow),
         handle_max = ClientHandleMax}}) ->
    process_flag(trap_exit, true),
    case application:get_env(rabbit, session_min_heap_size) of
        {ok, MinHeapSize} ->
            %% Increasing min_heap_size to e.g. 987 words can greatly speed up
            %% stream filtering due to less minor garbage collections.
            process_flag(min_heap_size, MinHeapSize),
            ok;
        undefined ->
            ok
    end,
    rabbit_process_flag:adjust_for_message_handling_proc(),
    logger:update_process_metadata(#{channel_number => ChannelNum,
                                     amqp_container => ContainerId,
                                     connection => ConnName,
                                     vhost => Vhost,
                                     user => User#user.username}),

    ok = pg:join(pg_scope(), self(), self()),
    Alarms0 = rabbit_alarm:register(self(), {?MODULE, conserve_resources, []}),
    Alarms = sets:from_list(Alarms0, [{version, 2}]),

    {ok, LinkMax} = application:get_env(rabbit, link_max_per_session),
    %% "The handle-max value is the highest handle value that can be used on the session." [2.7.2]
    %% The lowest handle is 0.
    HandleMax = LinkMax - 1,
    %% Assert config is valid.
    true = HandleMax >= 0 andalso HandleMax =< ?UINT_MAX,
    EffectiveHandleMax = case ClientHandleMax of
                             undefined ->
                                 HandleMax;
                             ?UINT(N) ->
                                 min(N, HandleMax)
                         end,

    MaxLinkCredit = application:get_env(
                      rabbit, max_link_credit, ?DEFAULT_MAX_LINK_CREDIT),
    MaxQueueCredit = application:get_env(
                       rabbit, max_queue_credit, ?DEFAULT_MAX_QUEUE_CREDIT),
    MaxIncomingWindow = application:get_env(
                          rabbit, max_incoming_window, ?DEFAULT_MAX_INCOMING_WINDOW),
    true = is_valid_max(MaxLinkCredit),
    true = is_valid_max(MaxQueueCredit),
    true = is_valid_max(MaxIncomingWindow),
    IncomingWindow = case sets:is_empty(Alarms) of
                         true -> MaxIncomingWindow;
                         false -> 0
                     end,
    NextOutgoingId = ?INITIAL_OUTGOING_TRANSFER_ID,

    Reply = #'v1_0.begin'{
               %% "When an endpoint responds to a remotely initiated session, the remote-channel
               %% MUST be set to the channel on which the remote session sent the begin." [2.7.2]
               remote_channel = {ushort, ChannelNum},
               next_outgoing_id = ?UINT(NextOutgoingId),
               incoming_window = ?UINT(IncomingWindow),
               outgoing_window = ?UINT_OUTGOING_WINDOW,
               handle_max = ?UINT(EffectiveHandleMax)},
    rabbit_amqp_writer:send_command(WriterPid, ChannelNum, Reply),

    {ok, #state{next_incoming_id = RemoteNextOutgoingId,
                next_outgoing_id = NextOutgoingId,
                incoming_window = IncomingWindow,
                remote_incoming_window = RemoteIncomingWindow,
                remote_outgoing_window = RemoteOutgoingWindow,
                outgoing_delivery_id = ?INITIAL_OUTGOING_DELIVERY_ID,
                cfg = #cfg{container_id = ContainerId,
                           reader_pid = ReaderPid,
                           writer_pid = WriterPid,
                           outgoing_max_frame_size = MaxFrameSize,
                           user = User,
                           vhost = Vhost,
                           channel_num = ChannelNum,
                           resource_alarms = Alarms,
                           trace_state = rabbit_trace:init(Vhost),
                           conn_name = ConnName,
                           max_handle = EffectiveHandleMax,
                           max_incoming_window = MaxIncomingWindow,
                           max_link_credit = MaxLinkCredit,
                           max_queue_credit = MaxQueueCredit,
                           is_jms = IsJms,
                           msg_interceptor_ctx = #{protocol => ?PROTOCOL,
                                                   vhost => Vhost,
                                                   username => User#user.username,
                                                   connection_name => ConnName}
                          }}}.

terminate(_Reason, #state{incoming_links = IncomingLinks,
                          outgoing_links = OutgoingLinks,
                          queue_states = QStates,
                          cfg = Cfg} = State) ->
    ok = abort_txn_on_terminate(State),
    maps:foreach(
      fun (_, Link) ->
              rabbit_global_counters:publisher_deleted(?PROTOCOL),
              maybe_delete_dynamic_classic_queue(Link, Cfg)
      end, IncomingLinks),
    maps:foreach(
      fun (_, Link) ->
              rabbit_global_counters:consumer_deleted(?PROTOCOL),
              maybe_delete_dynamic_classic_queue(Link, Cfg)
      end, OutgoingLinks),
    ok = rabbit_queue_type:close(QStates).

-spec conserve_resources(pid(),
                         rabbit_alarm:resource_alarm_source(),
                         rabbit_alarm:resource_alert()) -> ok.
conserve_resources(Pid, Source, {_, Conserve, _}) ->
    gen_server:cast(Pid, {conserve_resources, Source, Conserve}).

-spec reset_authz(pid(), rabbit_types:user()) -> ok.
reset_authz(Pid, User) ->
    gen_server:cast(Pid, {reset_authz, User}).

handle_call({has_state, QName, QType},
            _From,
            #state{queue_states = QStates} = State) ->
    Reply = case rabbit_queue_type:module(QName, QStates) of
                {ok, QType} ->
                    true;
                _ ->
                    false
            end,
    reply(Reply, State);
handle_call(infos, _From, State) ->
    reply(infos(State), State);
handle_call(connection_pid, _From, #state{cfg = #cfg{reader_pid = ReaderPid}} = State) ->
    reply(ReaderPid, State);
handle_call(Msg, _From, State) ->
    Reply = {error, {not_understood, Msg}},
    reply(Reply, State).

handle_info(timeout, State) ->
    noreply(State);
handle_info({bump_credit, Msg}, State) ->
    %% We are receiving credit from the writer proc.
    credit_flow:handle_bump_msg(Msg),
    noreply(State);
handle_info({txn_timeout, TxnId}, State0) ->
    {Frames, State} = handle_txn_timeout(TxnId, State0),
    send_frames(Frames, State),
    noreply(State);
handle_info({txn_apply_timeout, TxnId}, State0) ->
    {Frames, State} = handle_txn_apply_timeout(TxnId, State0),
    send_frames(Frames, State),
    noreply(State);
handle_info({xa_apply_timeout, TxnId}, State0) ->
    {Frames, State} = handle_xa_apply_timeout(TxnId, State0),
    send_frames(Frames, State),
    noreply(State);
handle_info({{'DOWN', QName}, _MRef, process, QPid, Reason},
            #state{queue_states = QStates0,
                   stashed_eol = Eol} = State0) ->
    case rabbit_queue_type:handle_down(QPid, QName, Reason, QStates0) of
        {ok, QStates, Actions} ->
            State1 = State0#state{queue_states = QStates},
            State = handle_queue_actions(Actions, State1),
            noreply(State);
        {eol, QStates, QRef} ->
            State = State0#state{queue_states = QStates,
                                 stashed_eol = [QRef | Eol]},
            noreply(State)
    end.

handle_cast({frame_body, FrameBody},
            #state{cfg = #cfg{writer_pid = WriterPid,
                              channel_num = Ch}} = State0) ->
    try handle_frame(FrameBody, State0) of
        {ok, ReplyFrames, State} ->
            lists:foreach(fun(Frame) ->
                                  rabbit_amqp_writer:send_command(WriterPid, Ch, Frame)
                          end, ReplyFrames),
            noreply(State);
        {stop, _, _} = Stop ->
            Stop
    catch exit:normal ->
              {stop, normal, State0};
          exit:#'v1_0.error'{} = Error ->
              log_error_and_close_session(Error, State0);
          _:Reason:Stacktrace ->
              Err = #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                                  description = {utf8, <<"internal error">>}},
              log_error_and_close_session(
                Err, rabbit_misc:format("~tP~n~tP", [Reason, ?FORMAT_DEPTH_LIMIT, Stacktrace, ?FORMAT_DEPTH_LIMIT]), State0)
    end;
handle_cast({queue_event, _, _} = QEvent, State0) ->
    try handle_queue_event(QEvent, State0) of
        State ->
            noreply_coalesce(State)
    catch exit:#'v1_0.error'{} = Error ->
              log_error_and_close_session(Error, State0)
    end;
handle_cast({conserve_resources, Alarm, Conserve},
            #state{incoming_window = IncomingWindow0,
                   cfg = #cfg{resource_alarms = Alarms0,
                              incoming_window_margin = Margin0,
                              writer_pid = WriterPid,
                              channel_num = Ch,
                              max_incoming_window = MaxIncomingWindow
                             } = Cfg
                  } = State0) ->
    Alarms = case Conserve of
                 true -> sets:add_element(Alarm, Alarms0);
                 false -> sets:del_element(Alarm, Alarms0)
             end,
    {SendFlow, IncomingWindow, Margin} =
    case {sets:is_empty(Alarms0), sets:is_empty(Alarms)} of
        {true, false} ->
            %% Alarm kicked in.
            %% Notify the client to not send us any more TRANSFERs. Since we decrase
            %% our incoming window dynamically, there might be incoming in-flight
            %% TRANSFERs. So, let's be lax and allow for some excess TRANSFERs.
            {true, 0, MaxIncomingWindow};
        {false, true} ->
            %% All alarms cleared.
            %% Notify the client that it can resume sending us TRANSFERs.
            {true, MaxIncomingWindow, 0};
        _ ->
            {false, IncomingWindow0, Margin0}
    end,
    State = State0#state{incoming_window = IncomingWindow,
                         cfg = Cfg#cfg{resource_alarms = Alarms,
                                       incoming_window_margin = Margin}},
    case SendFlow of
        true ->
            Flow = session_flow_fields(#'v1_0.flow'{}, State),
            rabbit_amqp_writer:send_command(WriterPid, Ch, Flow);
        false ->
            ok
    end,
    noreply(State);
handle_cast(refresh_config, #state{cfg = #cfg{vhost = Vhost} = Cfg} = State0) ->
    State = State0#state{cfg = Cfg#cfg{trace_state = rabbit_trace:init(Vhost)}},
    noreply(State);
handle_cast({reset_authz, User}, #state{cfg = Cfg} = State0) ->
    State1 = State0#state{
               permission_cache = [],
               topic_permission_cache = [],
               cfg = Cfg#cfg{user = User}},
    try recheck_authz(State1) of
        State ->
            noreply(State)
    catch exit:#'v1_0.error'{} = Error ->
              log_error_and_close_session(Error, State1)
    end;
handle_cast(shutdown, State) ->
    {stop, normal, State}.

log_error_and_close_session(Error = #'v1_0.error'{description = {utf8, Desc}}, State) ->
    log_error_and_close_session(Error, Desc, State).

log_error_and_close_session(
  Error, Detail, State = #state{cfg = #cfg{reader_pid = ReaderPid,
                                           writer_pid = WriterPid,
                                           channel_num = Ch}}) ->
    ?LOG_WARNING("Closing session for connection ~p: ~ts",
                 [ReaderPid, Detail]),
    rabbit_amqp_reader:notify_session_ending(ReaderPid, self(), Ch),
    ok = rabbit_amqp_writer:send_command_sync(
           WriterPid, Ch, #'v1_0.end'{error = Error}),
    {stop, {shutdown, Error}, State}.

%% If we receive consecutive confirms/rejects from queues, we batch them
%% to send fewer disposition frames to publishers.
noreply_coalesce(#state{stashed_rejected = [],
                        stashed_settled = [],
                        stashed_down = [],
                        stashed_eol = [],
                        stashed_consumer_timeout = Map} = State)
  when map_size(Map) =:= 0 ->
    noreply(State);
noreply_coalesce(#state{outgoing_pending = Pending} = State) ->
    case queue:is_empty(Pending) of
        true ->
            Timeout = 0,
            {noreply, State, Timeout};
        false ->
            %% We prioritise processing the Pending queue over batching confirms/rejects
            %% because we must ensure to grant the next batch of link credit to the
            %% volatile queue before processing the next delivery in our mailbox to
            %% avoid the volatile queue dropping messages.
            noreply(State)
    end.

noreply(State0) ->
    try send_buffered(State0) of
        State ->
            {noreply, State}
    catch exit:#'v1_0.error'{} = Error ->
              log_error_and_close_session(Error, State0)
    end.

reply(Reply, State0) ->
    try send_buffered(State0) of
        State ->
            {reply, Reply, State}
    catch exit:#'v1_0.error'{} = Error ->
              log_error_and_close_session(Error, State0)
    end.

send_buffered(State0) ->
    State1 = send_delivery_state_changes(State0),
    State = send_txn_frames(State1),
    send_pending(State).

send_delivery_state_changes(#state{stashed_rejected = [],
                                   stashed_settled = [],
                                   stashed_down = [],
                                   stashed_eol = [],
                                   stashed_consumer_timeout = Map} = State)
  when map_size(Map) =:= 0 ->
    State;
send_delivery_state_changes(State0 = #state{cfg = #cfg{writer_pid = Writer,
                                                       channel_num = ChannelNum,
                                                       max_link_credit = MaxLinkCredit}}) ->
    %% Order is important:
    %% 1. Process queue rejections.
    {RejectedIds, TxnDone0, GrantCredits0, State1} = handle_stashed_rejected(State0),
    maps:foreach(fun({QNameBin, Reason}, Ids) ->
                         Rejected = rejected(QNameBin, Reason),
                         send_dispositions(Ids, Rejected, ?AMQP_ROLE_RECEIVER,
                                           true, Writer, ChannelNum)
                 end, RejectedIds),
    %% 2. Process queue confirmations.
    {AcceptedIds0, TxnDone1, GrantCredits1, State2} =
        handle_stashed_settled(GrantCredits0, TxnDone0, State1),
    %% 3. Process unavailable classic queues.
    {DetachFrames0, State3} = handle_stashed_down(State2),
    %% 4. Process queue deletions.
    {ReleasedIds, AcceptedIds1, TxnDone, DetachFrames, GrantCredits,
     State4} = handle_stashed_eol(DetachFrames0, GrantCredits1, TxnDone1, State3),
    send_dispositions(ReleasedIds, #'v1_0.released'{}, ?AMQP_ROLE_RECEIVER,
                      true, Writer, ChannelNum),
    AcceptedIds = AcceptedIds1 ++ AcceptedIds0,
    send_dispositions(AcceptedIds, #'v1_0.accepted'{}, ?AMQP_ROLE_RECEIVER,
                      true, Writer, ChannelNum),
    rabbit_global_counters:messages_confirmed(?PROTOCOL, length(AcceptedIds)),
    State5 = txn_work_done(TxnDone, State4),
    %% 5. Process consumer timeouts
    {TimeoutReleasedIds, State} = handle_stashed_consumer_timeout(State5),
    send_dispositions(TimeoutReleasedIds, #'v1_0.released'{}, ?AMQP_ROLE_SENDER,
                      false, Writer, ChannelNum),
    %% Send DETACH frames after DISPOSITION frames such that
    %% clients can handle DISPOSITIONs before closing their links.
    lists:foreach(fun(Frame) ->
                          rabbit_amqp_writer:send_command(Writer, ChannelNum, Frame)
                  end, DetachFrames),
    maps:foreach(fun(HandleInt, DeliveryCount) ->
                         F0 = flow(?UINT(HandleInt), DeliveryCount, MaxLinkCredit),
                         F = session_flow_fields(F0, State),
                         rabbit_amqp_writer:send_command(Writer, ChannelNum, F)
                 end, GrantCredits),
    State.

handle_stashed_rejected(#state{stashed_rejected = []} = State) ->
    {#{}, [], #{}, State};
handle_stashed_rejected(#state{cfg = #cfg{max_link_credit = MaxLinkCredit},
                               stashed_rejected = Actions,
                               incoming_links = Links} = State0) ->
    {Ids, TxnDone, GrantCredits, Ls} =
    lists:foldl(
      fun({rejected, #resource{name = QNameBin}, Reason, Correlations}, Accum) ->
              lists:foldl(
                fun({HandleInt, DeliveryId}, {Ids0, TxnDone0, GrantCreds0, Links0} = Acc) ->
                        case Links0 of
                            #{HandleInt := Link0 = #incoming_link{incoming_unconfirmed_map = U0}} ->
                                case maps:take(DeliveryId, U0) of
                                    {{_, Settled, _, TxnId}, U} ->
                                        {Ids1, TxnDone1} =
                                        case TxnId of
                                            undefined when Settled ->
                                                {Ids0, TxnDone0};
                                            undefined ->
                                                {maps:update_with(
                                                   {QNameBin, Reason},
                                                   fun(L) -> [DeliveryId | L] end,
                                                   [DeliveryId],
                                                   Ids0), TxnDone0};
                                            _ ->
                                                {Ids0, [{TxnId, {HandleInt, DeliveryId}, Settled,
                                                         {rejected, QNameBin, Reason}} | TxnDone0]}
                                        end,
                                        Link1 = Link0#incoming_link{incoming_unconfirmed_map = U},
                                        {Link, GrantCreds} = maybe_grant_link_credit(
                                                               MaxLinkCredit, HandleInt,
                                                               Link1, GrantCreds0),
                                        {Ids1, TxnDone1, GrantCreds, maps:update(HandleInt, Link, Links0)};
                                    error ->
                                        Acc
                                end;
                            _ ->
                                Acc
                        end
                end, Accum, Correlations)
      end, {#{}, [], #{}, Links}, Actions),

    State = State0#state{stashed_rejected = [],
                         incoming_links = Ls},
    {Ids, TxnDone, GrantCredits, State}.

handle_stashed_settled(GrantCredits, TxnDone, #state{stashed_settled = []} = State) ->
    {[], TxnDone, GrantCredits, State};
handle_stashed_settled(GrantCredits0, TxnDone0,
                       #state{cfg = #cfg{max_link_credit = MaxLinkCredit},
                              stashed_settled = Actions,
                              incoming_links = Links} = State0) ->
    {Ids, TxnDone, GrantCredits, Ls} =
    lists:foldl(
      fun({settled, QName, Correlations}, Accum) ->
              lists:foldl(
                fun({HandleInt, DeliveryId}, {Ids0, TxnDone1, GrantCreds0, Links0} = Acc) ->
                        case Links0 of
                            #{HandleInt := Link0 = #incoming_link{incoming_unconfirmed_map = U0}} ->
                                case maps:take(DeliveryId, U0) of
                                    {{#{QName := _} = Qs, Settled, _, TxnId}, U1} ->
                                        UnconfirmedQs = map_size(Qs),
                                        {Ids2, TxnDone2, U} =
                                        if UnconfirmedQs =:= 1 ->
                                               %% last queue confirmed
                                               case TxnId of
                                                   undefined when Settled ->
                                                       {Ids0, TxnDone1, U1};
                                                   undefined ->
                                                       {[DeliveryId | Ids0], TxnDone1, U1};
                                                   _ ->
                                                       {Ids0,
                                                        [{TxnId, {HandleInt, DeliveryId}, Settled, accepted}
                                                         | TxnDone1],
                                                        U1}
                                               end;
                                           UnconfirmedQs > 1 ->
                                               U2 = maps:update(
                                                      DeliveryId,
                                                      {maps:remove(QName, Qs), Settled, true, TxnId},
                                                      U0),
                                               {Ids0, TxnDone1, U2}
                                        end,
                                        Link1 = Link0#incoming_link{incoming_unconfirmed_map = U},
                                        {Link, GrantCreds} = maybe_grant_link_credit(
                                                               MaxLinkCredit, HandleInt,
                                                               Link1, GrantCreds0),
                                        {Ids2, TxnDone2, GrantCreds, maps:update(HandleInt, Link, Links0)};
                                    _ ->
                                        Acc
                                end;
                            _ ->
                                Acc
                        end
                end, Accum, Correlations)
      end, {[], TxnDone0, GrantCredits0, Links}, Actions),

    State = State0#state{stashed_settled = [],
                         incoming_links = Ls},
    {Ids, TxnDone, GrantCredits, State}.

%% When a consumer did not settle in time, the queue releases the messages and notifies us.
%% We send DISPOSITION(released, settled=false) to the client. When the client settles back
%% with DISPOSITION(released, settled=true), the normal requeue path in the queue machine
%% calls maybe_untimeout to clear the consumer's timeout state. We follow [2.6.12]:
%% "it is possible for the sending application [RabbitMQ] to transition a delivery to a terminal
%% state at the sender spontaneously (i.e., not as a consequence of a disposition that has been
%% received from the receiver). In this case the sender SHOULD send a disposition to the
%% receiver, but not settle until the receiver confirms, via a disposition in the opposite
%% direction, that it has updated the state at its endpoint."
handle_stashed_consumer_timeout(#state{stashed_consumer_timeout = Map} = State)
  when map_size(Map) =:= 0 ->
    {[], State};
handle_stashed_consumer_timeout(#state{cfg = #cfg{container_id = ContainerId,
                                                  conn_name = ConnName},
                                       stashed_consumer_timeout = ConsumerTimeout,
                                       outgoing_unsettled_map = Unsettled,
                                       outgoing_links = Links0} = State0) ->
    {Ids, CTags} = maps:fold(fun(DeliveryId,
                                 #outgoing_unsettled{consumer_tag = CTag,
                                                     msg_id = MsgId},
                                 {Ids0, CTags0} = Acc) ->
                                     case is_map_key({CTag, MsgId}, ConsumerTimeout) of
                                         true ->
                                             {[DeliveryId | Ids0], CTags0#{CTag => true}};
                                         false ->
                                             Acc
                                     end
                             end, {[], #{}}, Unsettled),
    Links = maps:fold(
              fun(CTag, true, Acc) ->
                      Handle = ctag_to_handle(CTag),
                      case Acc of
                          #{Handle := #outgoing_link{name = LinkName,
                                                     queue_name = QName,
                                                     timeout_log_level = Level} = Link} ->
                              ?LOG(Level,
                                   "released unsettled messages due to consumer timeout on "
                                   "connection '~ts' for link '~ts' with handle ~b to "
                                   "AMQP container '~ts' consuming from ~ts",
                                   [ConnName, LinkName, Handle, ContainerId, rabbit_misc:rs(QName)]),
                              Acc#{Handle := Link#outgoing_link{timeout_log_level = debug}};
                          _ ->
                              Acc
                      end
              end, Links0, CTags),
    State = State0#state{stashed_consumer_timeout = #{},
                         outgoing_links = Links},
    {Ids, State}.

handle_stashed_down(#state{stashed_down = []} = State) ->
    {[], State};
handle_stashed_down(#state{stashed_down = QNames,
                           outgoing_links = OutgoingLinks0} = State0) ->
    %% We already processed queue actions settled and rejected for classic queues that are down.
    %% Here, we destroy any outgoing links that consume from unavailable classic queues.
    %% (This roughly corresponds to consumer_cancel_notify sent from server to client in AMQP 0.9.1.)
    {DetachFrames, OutgoingLinks} =
    lists:foldl(fun(#resource{name = QNameBinDown}, Acc = {_, OutgoingLinks1}) ->
                        maps:fold(fun(Handle, Link = #outgoing_link{queue_name = #resource{name = QNameBin}}, {Frames0, Links0})
                                        when QNameBin =:= QNameBinDown ->
                                          Detach = detach(Handle, Link, ?V_1_0_AMQP_ERROR_ILLEGAL_STATE),
                                          Frames = [Detach | Frames0],
                                          Links = maps:remove(Handle, Links0),
                                          {Frames, Links};
                                     (_, _, Accum) ->
                                          Accum
                                  end, Acc, OutgoingLinks1)
                end, {[], OutgoingLinks0}, QNames),
    State1 = State0#state{stashed_down = [],
                          outgoing_links = OutgoingLinks},
    State = lists:foldl(fun txn_participant_down/2, State1, QNames),
    {DetachFrames, txn_outgoing_link_removed(State)}.

handle_stashed_eol(DetachFrames, GrantCredits, TxnDone, #state{stashed_eol = []} = State) ->
    {[], [], TxnDone, DetachFrames, GrantCredits, State};
handle_stashed_eol(DetachFrames0, GrantCredits0, TxnDone0,
                   #state{cfg = #cfg{max_link_credit = MaxLinkCredit},
                          stashed_eol = Eols} = State0) ->
    {ReleasedIs, AcceptedIds, TxnDone, DetachFrames, GrantCredits, State1} =
    lists:foldl(fun(QName, {RIds0, AIds0, TxnDone1, DetachFrames1, GrantCreds0,
                            S0 = #state{incoming_links = Links0,
                                        queue_states = QStates0}}) ->
                        {RIds, AIds, TxnDone2, GrantCreds1, Links} =
                            settle_eol(QName, MaxLinkCredit,
                                       {RIds0, AIds0, TxnDone1, GrantCreds0, Links0}),
                        QStates = rabbit_queue_type:remove(QName, QStates0),
                        S1 = S0#state{incoming_links = Links,
                                      queue_states = QStates},
                        S2 = txn_participant_deleted(QName, S1),
                        {DetachFrames2, GrantCreds, S} = destroy_links(QName, DetachFrames1, GrantCreds1, S2),
                        {RIds, AIds, TxnDone2, DetachFrames2, GrantCreds, S}
                end, {[], [], TxnDone0, DetachFrames0, GrantCredits0, State0}, Eols),

    State = State1#state{stashed_eol = []},
    {ReleasedIs, AcceptedIds, TxnDone, DetachFrames, GrantCredits, State}.

settle_eol(QName, MaxLinkCredit, {_ReleasedIds, _AcceptedIds, _TxnDone, _GrantCredits, Links} = Acc) ->
    maps:fold(fun(HandleInt,
                  #incoming_link{incoming_unconfirmed_map = U0} = Link0,
                  {RelIds0, AcceptIds0, TxnDone0, GrantCreds0, Links0}) ->
                      {RelIds, AcceptIds, TxnDone, U} =
                          settle_eol0(QName, HandleInt, {RelIds0, AcceptIds0, TxnDone0, U0}),
                      Link1 = Link0#incoming_link{incoming_unconfirmed_map = U},
                      {Link, GrantCreds} = maybe_grant_link_credit(
                                             MaxLinkCredit, HandleInt, Link1, GrantCreds0),
                      Links1 = maps:update(HandleInt,
                                           Link,
                                           Links0),
                      {RelIds, AcceptIds, TxnDone, GrantCreds, Links1}
              end, Acc, Links).

settle_eol0(QName, HandleInt, {_ReleasedIds, _AcceptedIds, _TxnDone, UnconfirmedMap} = Acc) ->
    maps:fold(
      fun(DeliveryId,
          {#{QName := _} = Qs, Settled, AtLeastOneQueueConfirmed, TxnId},
          {RelIds, AcceptIds, TxnDone, U0}) ->
              UnconfirmedQs = map_size(Qs),
              if UnconfirmedQs =:= 1 ->
                     %% The last queue that this delivery ID was waiting a confirm for got deleted.
                     U = maps:remove(DeliveryId, U0),
                     case TxnId of
                         undefined when Settled ->
                             {RelIds, AcceptIds, TxnDone, U};
                         undefined ->
                             case AtLeastOneQueueConfirmed of
                                 true ->
                                     %% Since at least one queue confirmed this message, we reply to
                                     %% the client with ACCEPTED. This allows e.g. for large fanout
                                     %% scenarios where temporary target queues are deleted
                                     %% (think about an MQTT subscriber disconnects).
                                     {RelIds, [DeliveryId | AcceptIds], TxnDone, U};
                                 false ->
                                     %% Since no queue confirmed this message, we reply to the client
                                     %% with RELEASED. (The client can then re-publish this message.)
                                     {[DeliveryId | RelIds], AcceptIds, TxnDone, U}
                             end;
                         _ ->
                             Outcome = case AtLeastOneQueueConfirmed of
                                           true -> accepted;
                                           false -> released
                                       end,
                             {RelIds, AcceptIds,
                              [{TxnId, {HandleInt, DeliveryId}, Settled, Outcome} | TxnDone], U}
                     end;
                 UnconfirmedQs > 1 ->
                     U = maps:update(DeliveryId,
                                     {maps:remove(QName, Qs), Settled, AtLeastOneQueueConfirmed, TxnId},
                                     U0),
                     {RelIds, AcceptIds, TxnDone, U}
              end;
         (_, _, A) ->
              A
      end, Acc, UnconfirmedMap).

destroy_links(#resource{kind = queue,
                        name = QNameBin},
              Frames0,
              GrantCredits0,
              #state{incoming_links = IncomingLinks0,
                     outgoing_links = OutgoingLinks0,
                     outgoing_unsettled_map = Unsettled0,
                     outgoing_pending = Pending0} = State0) ->
    {Frames1,
     GrantCredits,
     IncomingLinks} = maps:fold(fun(Handle, Link, Acc) ->
                                        destroy_incoming_link(Handle, Link, QNameBin, Acc)
                                end, {Frames0, GrantCredits0, IncomingLinks0}, IncomingLinks0),
    {Frames,
     Unsettled,
     Pending,
     OutgoingLinks} = maps:fold(fun(Handle, Link, Acc) ->
                                        destroy_outgoing_link(Handle, Link, QNameBin, Acc)
                                end, {Frames1, Unsettled0, Pending0, OutgoingLinks0}, OutgoingLinks0),
    State = State0#state{incoming_links = IncomingLinks,
                         outgoing_links = OutgoingLinks,
                         outgoing_unsettled_map = Unsettled,
                         outgoing_pending = Pending},
    {Frames, GrantCredits, txn_outgoing_link_removed(State)}.

destroy_incoming_link(Handle,
                      Link = #incoming_link{queue_name_bin = QNameBin},
                      QNameBin,
                      {Frames, GrantCreds, Links}) ->
    {[detach(Handle, Link, ?V_1_0_AMQP_ERROR_RESOURCE_DELETED) | Frames],
     %% Don't grant credits for a link that we destroy.
     maps:remove(Handle, GrantCreds),
     maps:remove(Handle, Links)};
destroy_incoming_link(_, _, _, Acc) ->
    Acc.

destroy_outgoing_link(Handle,
                      Link = #outgoing_link{queue_name = #resource{name = QNameBin}},
                      QNameBin,
                      {Frames, Unsettled0, Pending0, Links}) ->
    {Unsettled, Pending} = remove_outgoing_link(Handle, Unsettled0, Pending0),
    {[detach(Handle, Link, ?V_1_0_AMQP_ERROR_RESOURCE_DELETED) | Frames],
     Unsettled,
     Pending,
     maps:remove(Handle, Links)};
destroy_outgoing_link(_, _, _, Acc) ->
    Acc.

detach(Handle, Link, Error = #'v1_0.error'{}) ->
    ?LOG_WARNING("Detaching link handle ~b due to error: ~tp",
                 [Handle, Error]),
    publisher_or_consumer_deleted(Link),
    #'v1_0.detach'{handle = ?UINT(Handle),
                   closed = true,
                   error = Error};
detach(Handle, Link, ErrorCondition) ->
    detach(Handle, Link, #'v1_0.error'{condition = ErrorCondition}).

send_dispositions(Ids, DeliveryState, Role, Settled, Writer, ChannelNum) ->
    Ranges = serial_number:ranges(Ids),
    lists:foreach(fun({First, Last}) ->
                          Disposition = disposition(DeliveryState, First,
                                                    Last, Role, Settled),
                          rabbit_amqp_writer:send_command(Writer, ChannelNum, Disposition)
                  end, Ranges).

disposition(DeliveryState, First, Last, Role, Settled) ->
    Last1 = case First of
                Last ->
                    %% "If not set, this is taken to be the same as first." [2.7.6]
                    %% Save a few bytes.
                    undefined;
                _ ->
                    ?UINT(Last)
            end,
    #'v1_0.disposition'{role = Role,
                        settled = Settled,
                        state = DeliveryState,
                        first = ?UINT(First),
                        last = Last1}.

handle_frame({Performative = #'v1_0.transfer'{handle = ?UINT(Handle)}, Payload},
             State0 = #state{control_link = #control_link{handle = Handle}}) ->
    {Flows, State1} = session_flow_control_received_transfer(State0),
    {Reply, State} = control_link_transfer(Performative, Payload, State1),
    reply_frames(Reply ++ Flows, State);
handle_frame({Performative = #'v1_0.transfer'{handle = ?UINT(Handle)}, Payload},
             State0 = #state{incoming_links = IncomingLinks}) ->
    {Flows, State1} = session_flow_control_received_transfer(State0),

    {Reply, State} =
    case IncomingLinks of
        #{Handle := Link0} ->
            try incoming_link_transfer(Performative, Payload, Link0, State1) of
                {ok, Reply0, Link, State2} ->
                    {Reply0, State2#state{incoming_links = IncomingLinks#{Handle := Link}}};
                {error, Reply0} ->
                    %% "When an error occurs at a link endpoint, the endpoint MUST be detached
                    %% with appropriate error information supplied in the error field of the
                    %% detach frame. The link endpoint MUST then be destroyed." [2.6.5]
                    State2 = State1#state{incoming_links = maps:remove(Handle, IncomingLinks)},
                    {Reply0, txn_transfer_failed(Performative, Link0, State2)}
            catch {link_error, Error} ->
                      Detach = detach(Handle, Link0, Error),
                      State2 = State1#state{incoming_links = maps:remove(Handle, IncomingLinks)},
                      {[Detach], txn_transfer_failed(Performative, Link0, State2)}
            end;
        _ ->
            incoming_mgmt_link_transfer(Performative, Payload, State1)
    end,
    reply_frames(Reply ++ Flows, State);

%% Although the AMQP message format [3.2] requires a body, it is valid to send a transfer frame without payload.
%% For example, when a large multi transfer message is streamed using the ProtonJ2 client, the client could send
%% a final #'v1_0.transfer'{more=false} frame without a payload.
handle_frame(Performative = #'v1_0.transfer'{}, State) ->
    handle_frame({Performative, <<>>}, State);

%% Flow control. These frames come with two pieces of information:
%% the session window, and optionally, credit for a particular link.
%% We'll deal with each of them separately.
handle_frame(#'v1_0.flow'{handle = Handle} = Flow,
             #state{incoming_links = IncomingLinks,
                    outgoing_links = OutgoingLinks,
                    incoming_management_links = IncomingMgmtLinks,
                    outgoing_management_links = OutgoingMgmtLinks
                   } = State0) ->
    State = session_flow_control_received_flow(Flow, State0),
    S = case Handle of
            undefined ->
                %% "If not set, the flow frame is carrying only information
                %% pertaining to the session endpoint." [2.7.4]
                State;
            ?UINT(HandleInt) ->
                %% "If set, indicates that the flow frame carries flow state information
                %% for the local link endpoint associated with the given handle." [2.7.4]
                case OutgoingLinks of
                    #{HandleInt := OutgoingLink} ->
                        outgoing_link_flow(OutgoingLink, Flow, State);
                    _ ->
                        IsControlLink = is_control_link(HandleInt, State),
                        case OutgoingMgmtLinks of
                            #{HandleInt := OutgoingMgmtLink} ->
                                handle_outgoing_mgmt_link_flow_control(OutgoingMgmtLink, Flow, State);
                            _ when is_map_key(HandleInt, IncomingLinks) orelse
                                   is_map_key(HandleInt, IncomingMgmtLinks) orelse
                                   IsControlLink ->
                                %% We're being told about available messages at the sender.
                                State;
                            _ ->
                                %% "If set to a handle that is not currently associated with
                                %% an attached link, the recipient MUST respond by ending the
                                %% session with an unattached-handle session error." [2.7.4]
                                ?LOG_WARNING("Received Flow frame for unknown link handle: ~tP",
                                             [Flow, ?FORMAT_DEPTH_LIMIT]),
                                protocol_error(
                                  ?V_1_0_SESSION_ERROR_UNATTACHED_HANDLE,
                                  "Unattached link handle: ~b", [HandleInt])
                        end
                end
        end,
    reply_frames([], S);

handle_frame(#'v1_0.disposition'{role = ?AMQP_ROLE_RECEIVER,
                                 first = ?UINT(First),
                                 last = Last0,
                                 state = #'v1_0.transactional_state'{} = TxnState,
                                 settled = DispositionSettled},
             State0) ->
    Last = disposition_last(First, Last0),
    ClientSettled = default(DispositionSettled, false),
    State1 = txn_client_settled(First, Last, ClientSettled, State0),
    case take_unsettled(First, Last, State1#state.outgoing_unsettled_map) of
        {[], _} ->
            reply_frames([], State1);
        {Deliveries, UnsettledMap} ->
            State2 = State1#state{outgoing_unsettled_map = UnsettledMap},
            State = txn_retire(TxnState, Deliveries, ClientSettled, State2),
            reply_frames([], State)
    end;
handle_frame(#'v1_0.disposition'{role = ?AMQP_ROLE_RECEIVER,
                                 first = ?UINT(First),
                                 last = Last0,
                                 state = Outcome,
                                 settled = DispositionSettled} = Disposition,
             #state{outgoing_unsettled_map = UnsettledMap0,
                    queue_states = QStates0} = State00) ->
    Last = disposition_last(First, Last0),
    DispositionRangeSize = case range_size(First, Last) of
                               undefined ->
                                   protocol_error(
                                     ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                                     "invalid disposition delivery ID range "
                                     "(first ~b, last ~b)", [First, Last]);
                               Size ->
                                   Size
                           end,
    State0 = txn_client_settled(First, Last, DispositionSettled =:= true, State00),
    UnsettledMapSize = map_size(UnsettledMap0),
    case UnsettledMapSize of
        0 ->
            reply_frames([], State0);
        _ ->
            {Settled, UnsettledMap} =
            case DispositionRangeSize =< UnsettledMapSize of
                true ->
                    %% It is cheaper to iterate over the range of settled delivery IDs.
                    serial_number:foldl(fun settle_delivery_id/2,
                                        {#{}, UnsettledMap0},
                                        First, Last);
                false ->
                    %% It is cheaper to iterate over the outgoing unsettled map.
                    Iter = maps:iterator(UnsettledMap0,
                                         fun(D1, D2) -> compare(D1, D2) =/= greater end),
                    {Settled0, UnsettledList} =
                    maps:fold(
                      fun (DeliveryId,
                           #outgoing_unsettled{queue_name = QName,
                                               consumer_tag = Ctag,
                                               msg_id = MsgId} = Unsettled,
                           {SettledAcc, UnsettledAcc}) ->
                              case range_size(First, DeliveryId) of
                                  IdRangeSize when IdRangeSize =< DispositionRangeSize ->
                                      SettledAcc1 = maps_update_with(
                                                      {QName, Ctag},
                                                      fun(MsgIds) -> [MsgId | MsgIds] end,
                                                      [MsgId],
                                                      SettledAcc),
                                      {SettledAcc1, UnsettledAcc};
                                  _ ->
                                      {SettledAcc, [{DeliveryId, Unsettled} | UnsettledAcc]}
                              end
                      end,
                      {#{}, []}, Iter),
                    {Settled0, maps:from_list(UnsettledList)}
            end,

            SettleOp = settle_op_from_outcome(Outcome),
            {QStates, Actions} =
            maps:fold(
              fun({QName, Ctag}, MsgIdsRev, {QS0, ActionsAcc}) ->
                      MsgIds = lists:reverse(MsgIdsRev),
                      case rabbit_queue_type:settle(QName, SettleOp, Ctag, MsgIds, QS0) of
                          {ok, QS, Actions0} ->
                              messages_acknowledged(SettleOp, QName, QS, MsgIds),
                              {QS, ActionsAcc ++ Actions0};
                          {protocol_error, _ErrorType, Reason, ReasonArgs} ->
                              protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                                             Reason, ReasonArgs)
                      end
              end, {QStates0, []}, Settled),

            State1 = State0#state{outgoing_unsettled_map = UnsettledMap,
                                  queue_states = QStates},
            Reply = case DispositionSettled of
                        true  -> [];
                        false -> [Disposition#'v1_0.disposition'{settled = true,
                                                                 role = ?AMQP_ROLE_SENDER}]
                    end,
            State = handle_queue_actions(Actions, State1),
            reply_frames(Reply, State)
    end;

handle_frame(#'v1_0.attach'{handle = ?UINT(Handle)},
             #state{cfg = #cfg{max_handle = MaxHandle}})
  when Handle > MaxHandle ->
    protocol_error(?V_1_0_CONNECTION_ERROR_FRAMING_ERROR,
                   "link handle value (~b) exceeds maximum link handle value (~b)",
                   [Handle, MaxHandle]);
handle_frame(#'v1_0.attach'{name = {utf8, NameBin} = Name,
                            handle = ?UINT(HandleInt) = Handle,
                            role = Role,
                            source = Source,
                            target = Target,
                            snd_settle_mode = SndSettleMode,
                            rcv_settle_mode = RcvSettleMode} = Attach,
             State) ->
    ok = validate_handle_not_in_use(HandleInt, State),
    try
        ok = validate_attach(Attach),
        handle_attach(Attach, State)
    catch
        {link_error, Error} ->
            %% Figure 2.33
            ?LOG_WARNING("refusing link '~ts': ~tp", [NameBin, Error]),
            AttachReply = case Role of
                              ?AMQP_ROLE_SENDER ->
                                  #'v1_0.attach'{
                                     name = Name,
                                     handle = Handle,
                                     role = ?AMQP_ROLE_RECEIVER,
                                     source = Source,
                                     target = null,
                                     snd_settle_mode = SndSettleMode,
                                     rcv_settle_mode = RcvSettleMode};
                              ?AMQP_ROLE_RECEIVER ->
                                  #'v1_0.attach'{
                                     name = Name,
                                     handle = Handle,
                                     role = ?AMQP_ROLE_SENDER,
                                     source = null,
                                     target = Target,
                                     initial_delivery_count = ?UINT(?INITIAL_DELIVERY_COUNT),
                                     snd_settle_mode = SndSettleMode,
                                     rcv_settle_mode = RcvSettleMode}
                          end,
            Detach = #'v1_0.detach'{handle = Handle,
                                    closed = true,
                                    error = Error},
            {ok, [AttachReply, Detach], State}
    end;

handle_frame(Detach = #'v1_0.detach'{handle = ?UINT(HandleInt)},
             State0 = #state{control_link = #control_link{handle = HandleInt}}) ->
    {Frames, State} = remove_control_link(State0),
    reply_frames(Frames ++ [Detach], State);
handle_frame(Detach0 = #'v1_0.detach'{handle = ?UINT(HandleInt),
                                      closed = Closed},
             State0 = #state{cfg = Cfg = #cfg{user = User = #user{username = Username}},
                             permission_cache = PC,
                             incoming_links = IncomingLinks0,
                             outgoing_links = OutgoingLinks0,
                             outgoing_unsettled_map = Unsettled0,
                             outgoing_pending = Pending0,
                             queue_states = QStates0}) ->
    {OutgoingLinks, Unsettled, Pending, QStates, Detach, PermCache} =
    case maps:take(HandleInt, OutgoingLinks0) of
        {#outgoing_link{queue_name = QName,
                        queue_type = QType,
                        is_jms_subscription_lookup = IsJmsSubscriptionLookup,
                        dynamic = Dynamic,
                        resume = LinkResume}, OutgoingLinks1} ->
            Ctag = handle_to_ctag(HandleInt),
            {Unsettled1, Pending1} = remove_outgoing_link(Ctag, Unsettled0, Pending0),
            case Dynamic of
                true when QType =:= rabbit_classic_queue ->
                    delete_dynamic_classic_queue(QName, Cfg),
                    {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach0, PC};
                true when QType =:= rabbit_volatile_queue ->
                    QStates1 = rabbit_queue_type:remove(QName, QStates0),
                    {OutgoingLinks1, Unsettled1, Pending1, QStates1, Detach0, PC};
                false when IsJmsSubscriptionLookup ->
                    case Closed of
                        true ->
                            %% "Closing (detach with closed=true) a link ends the
                            %% subscription, except if in use by other subscribers"
                            %% [amqp-bindmap-jms-v1.0-wd10 8.8]
                            case jms_topic(end_subscription, [QName, User, PC]) of
                                {ok, PC1} ->
                                    {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach0, PC1};
                                {amqp_error, Condition, Description} ->
                                    Err = #'v1_0.error'{condition = Condition,
                                                        description = {utf8, Description}},
                                    Detach1 = Detach0#'v1_0.detach'{error = Err},
                                    {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach1, PC};
                                {error, not_implemented} ->
                                    {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach0, PC}
                            end;
                        false ->
                            {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach0, PC}
                    end;
                false ->
                    case rabbit_amqqueue:lookup(QName) of
                        {ok, Q} ->
                            Reason = case LinkResume of
                                         #{} when Closed =/= true ->
                                             detach;
                                         _ ->
                                             remove
                                     end,
                            Spec = #{consumer_tag => Ctag,
                                     reason => Reason,
                                     user => Username},
                            case rabbit_queue_type:cancel(Q, Spec, QStates0) of
                                {ok, QStates1} ->
                                    {OutgoingLinks1, Unsettled1, Pending1, QStates1, Detach0, PC};
                                {error, Reason} ->
                                    protocol_error(
                                      ?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                                      "Failed to remove consumer from ~s: ~tP",
                                      [rabbit_misc:rs(amqqueue:get_name(Q)), Reason, ?FORMAT_DEPTH_LIMIT])
                            end;
                        {error, not_found} ->
                            {OutgoingLinks1, Unsettled1, Pending1, QStates0, Detach0, PC}
                    end
            end;
        error ->
            {OutgoingLinks0, Unsettled0, Pending0, QStates0, Detach0, PC}
    end,
    {IncomingLinks, RemovedIncomingLink} =
    case maps:take(HandleInt, IncomingLinks0) of
        {IncomingLink, IncomingLinks1} ->
            maybe_delete_dynamic_classic_queue(IncomingLink, Cfg),
            {IncomingLinks1, IncomingLink};
        error ->
            {IncomingLinks0, undefined}
    end,
    State1 = State0#state{incoming_links = IncomingLinks,
                          outgoing_links = OutgoingLinks,
                          outgoing_unsettled_map = Unsettled,
                          outgoing_pending = Pending,
                          queue_states = QStates,
                          permission_cache = PermCache},
    State2 = maybe_detach_mgmt_link(HandleInt, State1),
    State3 = txn_incoming_link_removed(RemovedIncomingLink, State2),
    State = txn_outgoing_link_removed(State3),
    Reply = detach_reply(Detach, State, State0),
    publisher_or_consumer_deleted(State, State0),
    reply_frames(Reply, State);

handle_frame(#'v1_0.end'{},
             State0 = #state{cfg = #cfg{reader_pid = ReaderPid,
                                        writer_pid = WriterPid,
                                        channel_num = Ch}}) ->
    State = send_delivery_state_changes(State0),
    rabbit_amqp_reader:notify_session_ending(ReaderPid, self(), Ch),
    ok = try rabbit_amqp_writer:send_command_sync(WriterPid, Ch, #'v1_0.end'{})
         catch exit:{Reason, {gen_server, call, _ArgList}}
                 when Reason =:= shutdown orelse
                      Reason =:= noproc ->
                   %% AMQP connection and therefore the writer process got already terminated
                   %% before we had the chance to synchronously end the session.
                   ok;
               exit:{{shutdown, _}, {gen_server, call, _ArgList}} ->
                   ok
         end,
    {stop, normal, State};

handle_frame(Frame, _State) ->
    protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                   "Unexpected frame ~tP",
                   [amqp10_framing:pprint(Frame), ?FORMAT_DEPTH_LIMIT]).

reply_frames(Frames, State) ->
    {ok, session_flow_fields(Frames, State), State}.

handle_attach(#'v1_0.attach'{
                role = ?AMQP_ROLE_SENDER,
                snd_settle_mode = ?V_1_0_SENDER_SETTLE_MODE_SETTLED,
                name = Name = {utf8, LinkName},
                handle = Handle = ?UINT(HandleInt),
                source = Source = #'v1_0.source'{address = ClientTerminusAddress},
                target = Target = #'v1_0.target'{address = {utf8, ?MANAGEMENT_NODE_ADDRESS}},
                initial_delivery_count = DeliveryCount = ?UINT(DeliveryCountInt),
                properties = Properties
               } = Attach,
              #state{management_link_pairs = Pairs0,
                     incoming_management_links = Links
                    } = State0) ->
    ok = check_paired(Properties),
    Pairs = case Pairs0 of
                #{LinkName := #management_link_pair{
                                 client_terminus_address = ClientTerminusAddress,
                                 incoming_half = unattached,
                                 outgoing_half = H} = Pair}
                  when is_integer(H) ->
                    maps:update(LinkName,
                                Pair#management_link_pair{incoming_half = HandleInt},
                                Pairs0);
                #{LinkName := Other} ->
                    link_error(?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                               "received invalid attach ~P for management link pair ~P",
                               [Attach, ?FORMAT_DEPTH_LIMIT, Other, ?FORMAT_DEPTH_LIMIT]);
                _ ->
                    maps:put(LinkName,
                             #management_link_pair{client_terminus_address = ClientTerminusAddress,
                                                   incoming_half = HandleInt,
                                                   outgoing_half = unattached},
                             Pairs0)
            end,
    Credit = case maps:get(LinkName, Pairs) of
                 #management_link_pair{pending_responses = 0} ->
                     ?MAX_MANAGEMENT_LINK_CREDIT;
                 #management_link_pair{} ->
                     0
             end,
    MaxMessageSize = persistent_term:get(max_message_size),
    Link = #management_link{name = LinkName,
                            delivery_count = DeliveryCountInt,
                            credit = Credit,
                            max_message_size = MaxMessageSize},
    State = State0#state{management_link_pairs = Pairs,
                         incoming_management_links = maps:put(HandleInt, Link, Links)},
    Reply = #'v1_0.attach'{
               name = Name,
               handle = Handle,
               %% We are the receiver.
               role = ?AMQP_ROLE_RECEIVER,
               snd_settle_mode = ?V_1_0_SENDER_SETTLE_MODE_SETTLED,
               rcv_settle_mode = ?V_1_0_RECEIVER_SETTLE_MODE_FIRST,
               source = Source,
               target = Target,
               max_message_size = {ulong, MaxMessageSize},
               properties = Properties},
    Flow = #'v1_0.flow'{handle = Handle,
                        delivery_count = DeliveryCount,
                        link_credit = ?UINT(Credit)},
    reply_frames([Reply, Flow], State);

handle_attach(#'v1_0.attach'{
                role = ?AMQP_ROLE_RECEIVER,
                name = Name = {utf8, LinkName},
                handle = Handle = ?UINT(HandleInt),
                source = Source = #'v1_0.source'{address = {utf8, ?MANAGEMENT_NODE_ADDRESS}},
                target = Target = #'v1_0.target'{address = ClientTerminusAddress},
                rcv_settle_mode = RcvSettleMode,
                max_message_size = MaybeMaxMessageSize,
                properties = Properties
               } = Attach,
              #state{management_link_pairs = Pairs0,
                     outgoing_management_links = Links
                    } = State0) ->
    ok = check_paired(Properties),
    Pairs = case Pairs0 of
                #{LinkName := #management_link_pair{
                                 client_terminus_address = ClientTerminusAddress,
                                 incoming_half = H,
                                 outgoing_half = unattached} = Pair}
                  when is_integer(H) ->
                    maps:update(LinkName,
                                Pair#management_link_pair{outgoing_half = HandleInt},
                                Pairs0);
                #{LinkName := Other} ->
                    link_error(?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                               "received invalid attach ~P for management link pair ~P",
                               [Attach, ?FORMAT_DEPTH_LIMIT, Other, ?FORMAT_DEPTH_LIMIT]);
                _ ->
                    maps:put(LinkName,
                             #management_link_pair{client_terminus_address = ClientTerminusAddress,
                                                   incoming_half = unattached,
                                                   outgoing_half = HandleInt},
                             Pairs0)
            end,
    MaxMessageSize = max_message_size(MaybeMaxMessageSize),
    Link = #management_link{name = LinkName,
                            delivery_count = ?INITIAL_DELIVERY_COUNT,
                            credit = 0,
                            max_message_size = MaxMessageSize},
    State = State0#state{management_link_pairs = Pairs,
                         outgoing_management_links = maps:put(HandleInt, Link, Links)},
    Reply = #'v1_0.attach'{
               name = Name,
               handle = Handle,
               role = ?AMQP_ROLE_SENDER,
               snd_settle_mode = ?V_1_0_SENDER_SETTLE_MODE_SETTLED,
               rcv_settle_mode = RcvSettleMode,
               source = Source,
               target = Target,
               initial_delivery_count = ?UINT(?INITIAL_DELIVERY_COUNT),
               %% Echo back that we will respect the client's requested max-message-size.
               max_message_size = MaybeMaxMessageSize,
               properties = Properties},
    reply_frames([Reply], State);

handle_attach(#'v1_0.attach'{role = ?AMQP_ROLE_SENDER,
                             target = #'v1_0.coordinator'{}},
              #state{control_link = #control_link{}}) ->
    link_error(?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED,
               "only one control link per session is supported", []);
handle_attach(#'v1_0.attach'{role = ?AMQP_ROLE_SENDER,
                             snd_settle_mode = ?V_1_0_SENDER_SETTLE_MODE_SETTLED,
                             target = #'v1_0.coordinator'{}},
              _State) ->
    %% "This message MUST NOT be sent settled" [4.2]
    link_error(?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
               "control link must not use sender settle mode settled", []);
handle_attach(#'v1_0.attach'{role = ?AMQP_ROLE_SENDER,
                             name = Name = {utf8, LinkName},
                             handle = Handle = ?UINT(HandleInt),
                             source = Source,
                             snd_settle_mode = SndSettleMode,
                             target = #'v1_0.coordinator'{capabilities = DesiredCaps},
                             initial_delivery_count = DeliveryCount = ?UINT(DeliveryCountInt)},
              State) ->
    Xa = wants_xa(DesiredCaps) andalso
         supports_rejected_outcome(Source) andalso
         rabbit_txn_coordinator:supports_xa(),
    ActualCaps = case Xa of
                     true ->
                         {array, symbol, [?V_1_0_TXN_CAPABILITY_LOCAL_TRANSACTIONS,
                                          ?V_1_0_TXN_CAPABILITY_DISTRIBUTED_TRANSACTIONS,
                                          ?XA_CAPABILITY]};
                     false ->
                         {array, symbol, [?V_1_0_TXN_CAPABILITY_LOCAL_TRANSACTIONS]}
                 end,
    Reply = #'v1_0.attach'{
               name = Name,
               handle = Handle,
               role = ?AMQP_ROLE_RECEIVER,
               snd_settle_mode = SndSettleMode,
               rcv_settle_mode = ?V_1_0_RECEIVER_SETTLE_MODE_FIRST,
               source = Source,
               target = #'v1_0.coordinator'{capabilities = ActualCaps},
               properties = case Xa of
                                true ->
                                    {map, [{{symbol, <<"rabbitmq:transaction-timeout">>},
                                            {uint, (rabbit_txn_coordinator:timeout() + 999) div 1000}}]};
                                false ->
                                    undefined
                            end,
               max_message_size = {ulong, persistent_term:get(max_message_size)}},
    Flow = #'v1_0.flow'{handle = Handle,
                        delivery_count = DeliveryCount,
                        link_credit = ?UINT(?MAX_CONTROL_LINK_CREDIT)},
    Link = #control_link{handle = HandleInt,
                         name = LinkName,
                         delivery_count = DeliveryCountInt,
                         credit = ?MAX_CONTROL_LINK_CREDIT,
                         rejected_outcome = supports_rejected_outcome(Source),
                         xa = Xa},
    reply_frames([Reply, Flow], State#state{control_link = Link});

handle_attach(#'v1_0.attach'{role = ?AMQP_ROLE_SENDER,
                             name = LinkName = {utf8, LinkNameBin},
                             handle = Handle = ?UINT(HandleInt),
                             source = Source,
                             snd_settle_mode = MaybeSndSettleMode,
                             target = Target0,
                             initial_delivery_count = DeliveryCount = ?UINT(DeliveryCountInt)
                            },
              State0 = #state{incoming_links = IncomingLinks0,
                              permission_cache = PermCache0,
                              cfg = #cfg{max_link_credit = MaxLinkCredit} = Cfg}) ->
    case ensure_target(Target0, LinkNameBin, Cfg, PermCache0) of
        {ok, Exchange, RoutingKey, QNameBin, Target, PermCache} ->
            SndSettleMode = snd_settle_mode(MaybeSndSettleMode),
            MaxMessageSize = persistent_term:get(max_message_size),
            IncomingLink = #incoming_link{
                              name = LinkNameBin,
                              snd_settle_mode = SndSettleMode,
                              target_address = address(Target#'v1_0.target'.address),
                              exchange = Exchange,
                              routing_key = RoutingKey,
                              queue_name_bin = QNameBin,
                              dynamic = default(Target#'v1_0.target'.dynamic, false),
                              max_message_size = MaxMessageSize,
                              delivery_count = DeliveryCountInt,
                              credit = MaxLinkCredit},
            _Outcomes = outcomes(Source),
            %% amqp_link_capabilities (e.g. quorum queues' deferral tokens,
            %% streams' filter expressions) are all consuming-link concepts,
            %% so a publish (incoming) link has no offered capabilities.
            Reply = #'v1_0.attach'{
                       name = LinkName,
                       handle = Handle,
                       source = Source,
                       snd_settle_mode = MaybeSndSettleMode,
                       rcv_settle_mode = ?V_1_0_RECEIVER_SETTLE_MODE_FIRST,
                       target = Target,
                       %% We are the receiver.
                       role = ?AMQP_ROLE_RECEIVER,
                       max_message_size = {ulong, MaxMessageSize},
                       offered_capabilities = undefined},
            Flow = #'v1_0.flow'{handle = Handle,
                                delivery_count = DeliveryCount,
                                link_credit = ?UINT(MaxLinkCredit)},
            IncomingLinks = IncomingLinks0#{HandleInt => IncomingLink},
            State = State0#state{incoming_links = IncomingLinks,
                                 permission_cache = PermCache},
            rabbit_global_counters:publisher_created(?PROTOCOL),
            reply_frames([Reply, Flow], State);
        {error, Reason} ->
            link_error(?V_1_0_AMQP_ERROR_INVALID_FIELD,
                       "Attach refused: ~tP",
                       [Reason, ?FORMAT_DEPTH_LIMIT])
    end;

handle_attach(#'v1_0.attach'{role = ?AMQP_ROLE_RECEIVER,
                             name = LinkName = {utf8, LinkNameBin},
                             handle = Handle = ?UINT(HandleInt),
                             source = Source0,
                             snd_settle_mode = SndSettleMode,
                             rcv_settle_mode = RcvSettleMode,
                             max_message_size = MaybeMaxMessageSize,
                             unsettled = ClientUnsettled,
                             properties = Properties} = Attach,
              State0 = #state{queue_states = QStates0,
                              outgoing_links = OutgoingLinks0,
                              permission_cache = PermCache0,
                              topic_permission_cache = TopicPermCache0,
                              cfg = #cfg{vhost = Vhost,
                                         user = User = #user{username = Username},
                                         reader_pid = ReaderPid,
                                         is_jms = IsJms} = Cfg}) ->
    {SndSettled, EffectiveSndSettleMode} =
    case SndSettleMode of
        ?V_1_0_SENDER_SETTLE_MODE_SETTLED ->
            {true, SndSettleMode};
        _ ->
            %% In the future, we might want to support sender settle
            %% mode mixed where we would expect a settlement from the
            %% client only for durable messages.
            {false, ?V_1_0_SENDER_SETTLE_MODE_UNSETTLED}
    end,

    case ensure_source(Source0, SndSettled, LinkNameBin,
                       Cfg, PermCache0, TopicPermCache0) of
        {error, {amqp_error, Condition, Description}} ->
            link_error(Condition, "~ts", [Description]);
        {error, Reason} ->
            link_error(?V_1_0_AMQP_ERROR_INVALID_FIELD, "Attach refused: ~tP", [Reason, ?FORMAT_DEPTH_LIMIT]);
        {ok, #resource{name = QNameBin} = QName,
         #'v1_0.source'{address = {utf8, SourceAddress},
                        filter = DesiredFilter,
                        distribution_mode = DesiredDistMode,
                        capabilities = SourceCaps} = Source,
         PermCache1, TopicPermCache} ->
            PermCache = check_resource_access(QName, read, User, PermCache1),
            case rabbit_amqqueue:with(
                   QName,
                   fun(Q) ->
                           try rabbit_amqqueue:check_exclusive_access(Q, ReaderPid)
                           catch exit:#amqp_error{name = resource_locked} ->
                                     %% An exclusive queue can only be consumed from by its declaring connection.
                                     link_error(
                                       ?V_1_0_AMQP_ERROR_RESOURCE_LOCKED,
                                       "cannot obtain exclusive access to locked ~s",
                                       [rabbit_misc:rs(QName)])
                           end,
                           ConsumerArgs0 = parse_attach_properties(Properties),
                           IsJmsTopic = is_jms_topic_terminus(IsJms, Source),
                           QType = amqqueue:get_type(Q),
                           {EffectiveFilter,
                            ConsumerFilter,
                            ConsumerArgs1} =
                           case IsJmsTopic of
                               true ->
                                   %% For a JMS topic subscription, the filter is
                                   %% applied by routing, not by the queue itself.
                                   {DesiredFilter, undefined, []};
                               false ->
                                   parse_filter(DesiredFilter, QType)
                           end,
                           ExclConsume = IsJmsTopic andalso not lists:member(
                                                                  <<"shared">>,
                                                                  amqp10_util:capabilities_to_list(
                                                                    SourceCaps)),
                           Spec0 = #{no_ack => SndSettled,
                                     channel_pid => self(),
                                     limiter_pid => none,
                                     limiter_active => false,
                                     mode => {credited, ?INITIAL_DELIVERY_COUNT},
                                     consumer_tag => handle_to_ctag(HandleInt),
                                     exclusive_consume => ExclConsume,
                                     args => ConsumerArgs0 ++ ConsumerArgs1,
                                     filter => ConsumerFilter,
                                     ok_msg => undefined,
                                     acting_user => Username},
                           Spec1 = case DesiredDistMode of
                                      undefined ->
                                          Spec0;
                                      _ ->
                                          maps:put(distribution_mode,
                                                   amqp10_util:dist_mode_to_atom(DesiredDistMode),
                                                   Spec0)
                                  end,
                           Spec = case asks_for_resumable_link(Attach) andalso
                                       not SndSettled andalso
                                       not IsJmsTopic andalso
                                       QType =:= rabbit_quorum_queue of
                                      true ->
                                          resume_spec(Cfg#cfg.container_id,
                                                      LinkNameBin, Source0,
                                                      ClientUnsettled, Spec1);
                                      false ->
                                          Spec1
                                  end,
                           case consume(Q, Spec, QStates0) of
                               {ok, QStates, ResumeInfo} ->
                                   EffectiveDistMode = effective_dist_mode(DesiredDistMode, QType),
                                   A = #'v1_0.attach'{
                                          name = LinkName,
                                          handle = Handle,
                                          role = ?AMQP_ROLE_SENDER,
                                          initial_delivery_count = ?UINT(?INITIAL_DELIVERY_COUNT),
                                          snd_settle_mode = EffectiveSndSettleMode,
                                          rcv_settle_mode = RcvSettleMode,
                                          %% "the sending endpoint sets the filter actually in place" [3.5.3]
                                          source = resume_source(
                                                     ResumeInfo,
                                                     Source#'v1_0.source'{
                                                       filter = EffectiveFilter,
                                                       distribution_mode = EffectiveDistMode,
                                                       capabilities = source_capabilities(QType, SourceCaps)}),
                                          %% Echo back that we will respect the client's requested max-message-size.
                                          max_message_size = MaybeMaxMessageSize,
                                          unsettled = resume_unsettled(ResumeInfo),
                                          offered_capabilities = resume_capabilities(
                                                                   ResumeInfo,
                                                                   link_capabilities(QType))},
                                   L = #outgoing_link{
                                          name = LinkNameBin,
                                          source_address = SourceAddress,
                                          queue_name = queue_resource(Vhost, QNameBin),
                                          queue_type = QType,
                                          dynamic = default(Source#'v1_0.source'.dynamic, false),
                                          send_settled = SndSettled,
                                          max_message_size = max_message_size(MaybeMaxMessageSize),
                                          filter = format_filter(EffectiveFilter),
                                          client_flow_ctl = #client_flow_ctl{
                                                               delivery_count = ?INITIAL_DELIVERY_COUNT,
                                                               credit = 0,
                                                               echo = false,
                                                               properties = maps:new()},
                                          queue_flow_ctl = #queue_flow_ctl{
                                                              delivery_count = ?INITIAL_DELIVERY_COUNT,
                                                              credit = 0,
                                                              drain = false},
                                          at_least_one_credit_req_in_flight = false,
                                          stashed_credit_req = none,
                                          timeout_log_level = warning,
                                          resume = resume_link_state(ResumeInfo)},
                                   OutgoingLinks = OutgoingLinks0#{HandleInt => L},
                                   State1 = State0#state{queue_states = QStates,
                                                         outgoing_links = OutgoingLinks,
                                                         permission_cache = PermCache,
                                                         topic_permission_cache = TopicPermCache},
                                   rabbit_global_counters:consumer_created(?PROTOCOL),
                                   {ok, [A], State1};
                               {error, Type, Reason, Args} ->
                                   link_error(rabbit_amqp_util:atom_to_error_condition(Type),
                                              Reason, Args)
                           end
                   end) of
                {ok, Reply, State} ->
                    reply_frames(Reply, State);
                {error, Reason} ->
                    link_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                               "Could not operate on ~ts: ~tP",
                               [rabbit_misc:rs(QName), Reason, ?FORMAT_DEPTH_LIMIT])
            end;
        {ok, jms_subscription_lookup, QName, QType,
         #'v1_0.source'{address = {utf8, SourceAddress},
                        filter = Filter} = Source,
         PermCache, TopicPermCache} ->
            %% This is a 'null source lookup' used by JMS clients before
            %% unsubscribing from a durable topic subscription.
            %% See amqp-bindmap-jms-v1.0-wd10 8.8
            A = #'v1_0.attach'{
                   name = LinkName,
                   handle = Handle,
                   role = ?AMQP_ROLE_SENDER,
                   initial_delivery_count = ?UINT(?INITIAL_DELIVERY_COUNT),
                   snd_settle_mode = EffectiveSndSettleMode,
                   rcv_settle_mode = RcvSettleMode,
                   source = Source,
                   max_message_size = MaybeMaxMessageSize},
            L = #outgoing_link{
                   name = LinkNameBin,
                   source_address = SourceAddress,
                   queue_name = QName,
                   queue_type = QType,
                   dynamic = false,
                   send_settled = SndSettled,
                   max_message_size = max_message_size(MaybeMaxMessageSize),
                   filter = format_filter(Filter),
                   client_flow_ctl = #client_flow_ctl{
                                        delivery_count = ?INITIAL_DELIVERY_COUNT,
                                        credit = 0,
                                        echo = false,
                                        properties = #{}},
                   queue_flow_ctl = #queue_flow_ctl{
                                       delivery_count = ?INITIAL_DELIVERY_COUNT,
                                       credit = 0,
                                       drain = false},
                   at_least_one_credit_req_in_flight = false,
                   stashed_credit_req = none,
                   timeout_log_level = warning,
                   is_jms_subscription_lookup = true},
            OutgoingLinks = OutgoingLinks0#{HandleInt => L},
            State = State0#state{outgoing_links = OutgoingLinks,
                                 permission_cache = PermCache,
                                 topic_permission_cache = TopicPermCache},
            rabbit_global_counters:consumer_created(?PROTOCOL),
            {ok, [A], State}
    end.

-spec link_error(term(), io:format(), [term()]) ->
    no_return().
link_error(Condition, Msg, Args) ->
    Description = unicode:characters_to_binary(lists:flatten(io_lib:format(Msg, Args))),
    throw({link_error, #'v1_0.error'{condition = Condition,
                                     description = {utf8, Description}}}).

send_pending(#state{remote_incoming_window = RemoteIncomingWindow,
                    outgoing_pending = Buf0
                   } = State) ->
    case queue:out(Buf0) of
        {empty, _} ->
            State;
        {{value, #credit_reply{} = CreditReply}, Buf} ->
            State1 = State#state{outgoing_pending = Buf},
            State2 = handle_credit_reply(CreditReply, State1),
            send_pending(State2);
        {{value, #'v1_0.flow'{} = Flow0}, Buf} ->
            #cfg{writer_pid = WriterPid,
                 channel_num = Ch} = State#state.cfg,
            State1 = State#state{outgoing_pending = Buf},
            Flow = session_flow_fields(Flow0, State1),
            rabbit_amqp_writer:send_command(WriterPid, Ch, Flow),
            send_pending(State1);
        {{value, Delivery}, Buf} ->
            case RemoteIncomingWindow =:= 0 orelse
                 credit_flow:blocked() of
                true ->
                    State;
                false ->
                    {NewRemoteIncomingWindow, State1} =
                    send_pending_delivery(Delivery, Buf, State),
                    NumTransfersSent = RemoteIncomingWindow - NewRemoteIncomingWindow,
                    State2 = session_flow_control_sent_transfers(NumTransfersSent, State1),
                    %% Recurse to possibly send FLOW frames.
                    send_pending(State2)
            end
    end.

handle_credit_reply(#credit_reply{ctag = Ctag} = Action,
                    #state{outgoing_links = OutgoingLinks} = State) ->
    Handle = ctag_to_handle(Ctag),
    case OutgoingLinks of
        #{Handle := Link} ->
            handle_credit_reply0(Action, Handle, Link, State);
        _ ->
            %% Ignore credit reply for a detached link.
            State
    end.

handle_credit_reply0(#credit_reply{ctag = Ctag,
                                   delivery_count = DeliveryCount,
                                   credit = Credit,
                                   available = Available,
                                   drain = false = Drain,
                                   properties = Props},
                     Handle,
                     #outgoing_link{
                        client_flow_ctl = #client_flow_ctl{
                                             delivery_count = CDeliveryCount,
                                             credit = CCredit,
                                             echo = CEcho,
                                             properties = OldProps
                                            } = CFC0,
                        queue_flow_ctl = QFC0,
                        stashed_credit_req = StashedCreditReq
                       } = Link0,
                     #state{cfg = #cfg{writer_pid = Writer,
                                       channel_num = ChanNum},
                            outgoing_links = OutgoingLinks,
                            queue_states = QStates0
                           } = State) ->

    %% "The receiver's [our] value is calculated based on the last known value
    %% from the sender [queue]". [2.6.7]
    %% Therefore, we accept whatever the queue reports because deliveries can be
    %% lost during leader changes or temporary distribution link outages while the
    %% Ra credit command that advanced the delivery-count was still committed.
    QFC = QFC0#queue_flow_ctl{delivery_count = DeliveryCount},

    case StashedCreditReq of
        #credit_req{} ->
            Link = Link0#outgoing_link{queue_flow_ctl = QFC},
            %% We prioritise the stashed client request over finishing the current
            %% top-up rounds because the latest link state from the client applies.
            pop_credit_req(Handle, Ctag, Link, State);
        none when Credit =:= 0 andalso
                  CCredit > 0 ->
            QName = Link0#outgoing_link.queue_name,
            %% Provide queue next batch of credits.
            CappedCredit = cap_credit(CCredit, State#state.cfg#cfg.max_queue_credit),
            {ok, QStates, Actions} = rabbit_queue_type:credit(
                                       QName, Ctag, DeliveryCount, CappedCredit,
                                       false, QStates0),
            Link = Link0#outgoing_link{
                     queue_flow_ctl = QFC#queue_flow_ctl{credit = CappedCredit},
                     at_least_one_credit_req_in_flight = true},
            State1 = State#state{queue_states = QStates,
                                 outgoing_links = OutgoingLinks#{Handle := Link}},
            handle_queue_actions(Actions, State1);
        none ->
            ConsumerActiveChanged = consumer_active_changed(OldProps, Props),
            case CEcho orelse ConsumerActiveChanged of
                true ->
                    Flow0 = #'v1_0.flow'{handle = ?UINT(Handle),
                                         delivery_count = ?UINT(CDeliveryCount),
                                         link_credit = ?UINT(CCredit),
                                         available = ?UINT(Available),
                                         drain = Drain,
                                         echo = false},
                    Flow1 = case ConsumerActiveChanged of
                                true ->
                                    set_flow_properties(Flow0, Props);
                                false ->
                                    Flow0
                            end,
                    Flow = session_flow_fields(Flow1, State),
                    rabbit_amqp_writer:send_command(Writer, ChanNum, Flow);
                false ->
                    ok
            end,
            CFC = CFC0#client_flow_ctl{properties = Props},
            Link = Link0#outgoing_link{client_flow_ctl = CFC,
                                       queue_flow_ctl = QFC,
                                       at_least_one_credit_req_in_flight = false},
            State#state{outgoing_links = OutgoingLinks#{Handle := Link}}
    end;
handle_credit_reply0(#credit_reply{ctag = Ctag,
                                   delivery_count = DeliveryCount,
                                   credit = Credit,
                                   available = Available,
                                   drain = true,
                                   properties = Props},
                     Handle,
                     #outgoing_link{
                        queue_name = QName,
                        client_flow_ctl = #client_flow_ctl{
                                             delivery_count = CDeliveryCount0,
                                             credit = CCredit,
                                             properties = OldProps
                                            } = CFC,
                        queue_flow_ctl = #queue_flow_ctl{
                                            delivery_count = QDeliveryCount0
                                           } = QFC,
                        stashed_credit_req = StashedCreditReq
                       } = Link0,
                     #state{cfg = #cfg{writer_pid = Writer,
                                       channel_num = ChanNum,
                                       max_queue_credit = MaxQueueCredit},
                            outgoing_links = OutgoingLinks,
                            queue_states = QStates0
                           } = S0) ->
    %% If the queue sent us a drain credit_reply,
    %% the queue must have consumed all our granted credit.
    0 = Credit,

    case DeliveryCount =:= QDeliveryCount0 andalso
         CCredit > 0 of
        true ->
            %% We're in drain mode. The queue did not advance its delivery-count which means
            %% it might still have messages available for us. The client also desires more messages.
            %% Therefore, we do the next round of credit top-up. We prioritise finishing
            %% the current drain credit top-up rounds over a stashed credit request because
            %% this is easier to reason about and the queue will reply promptly meaning
            %% the stashed request will be processed soon enough.
            CappedCredit = cap_credit(CCredit, MaxQueueCredit),
            {ok, QStates, Actions} = rabbit_queue_type:credit(
                                       QName, Ctag, DeliveryCount,
                                       CappedCredit, true, QStates0),
            Link = Link0#outgoing_link{
                     queue_flow_ctl = QFC#queue_flow_ctl{credit = CappedCredit},
                     at_least_one_credit_req_in_flight = true},
            S = S0#state{queue_states = QStates,
                         outgoing_links = OutgoingLinks#{Handle := Link}},
            handle_queue_actions(Actions, S);
        false ->
            case compare(DeliveryCount, QDeliveryCount0) of
                equal -> ok;
                greater -> ok; %% the sending queue advanced its delivery-count
                less -> error({unexpected_delivery_count, DeliveryCount, QDeliveryCount0})
            end,

            %% We're in drain mode.
            %% The queue either advanced its delivery-count which means it has
            %% no more messages available for us, or the client does not desire more messages.
            %% Therefore, we're done with draining and we "the sender will (after sending
            %% all available messages) advance the delivery-count as much as possible,
            %% consuming all link-credit, and send the flow state to the receiver."
            CDeliveryCount = add(CDeliveryCount0, CCredit),
            Flow0 = #'v1_0.flow'{handle = ?UINT(Handle),
                                 delivery_count = ?UINT(CDeliveryCount),
                                 link_credit = ?UINT(0),
                                 available = ?UINT(Available),
                                 drain = true,
                                 echo = false},
            Flow1 = case consumer_active_changed(OldProps, Props) of
                        true ->
                            set_flow_properties(Flow0, Props);
                        false ->
                            Flow0
                    end,
            Flow = session_flow_fields(Flow1, S0),
            rabbit_amqp_writer:send_command(Writer, ChanNum, Flow),
            Link = Link0#outgoing_link{
                     client_flow_ctl = CFC#client_flow_ctl{
                                         delivery_count = CDeliveryCount,
                                         credit = 0,
                                         properties = Props},
                     queue_flow_ctl = QFC#queue_flow_ctl{
                                        delivery_count = DeliveryCount,
                                        credit = 0,
                                        drain = false},
                     at_least_one_credit_req_in_flight = false
                    },
            S = S0#state{outgoing_links = OutgoingLinks#{Handle := Link}},
            case StashedCreditReq of
                none ->
                    S;
                #credit_req{} ->
                    pop_credit_req(Handle, Ctag, Link, S)
            end
    end.

consumer_active_changed(OldProps, #{active := Active})
  when not is_map_key(active, OldProps) orelse
       map_get(active, OldProps) =/= Active ->
    true;
consumer_active_changed(_, _) ->
    false.

set_flow_properties(Flow, #{active := Active}) ->
    Flow#'v1_0.flow'{properties = {map, [{{symbol, <<"rabbitmq:active">>},
                                          {boolean, Active}}]}}.

pop_credit_req(
  Handle, Ctag,
  Link0 = #outgoing_link{
             queue_name = QName,
             client_flow_ctl = #client_flow_ctl{
                                  delivery_count = CDeliveryCount
                                 } = CFC,
             queue_flow_ctl = #queue_flow_ctl{
                                 delivery_count = QDeliveryCount
                                } = QFC,
             stashed_credit_req = #credit_req{
                                     delivery_count = DeliveryCountRcv,
                                     credit = LinkCreditRcv,
                                     drain = Drain,
                                     echo = Echo,
                                     tokens = Tokens
                                    }},
  S0 = #state{cfg = #cfg{max_queue_credit = MaxQueueCredit},
              outgoing_links = OutgoingLinks,
              queue_states = QStates0}) ->
    LinkCreditSnd = amqp10_util:link_credit_snd(
                      DeliveryCountRcv, LinkCreditRcv, CDeliveryCount),
    CappedCredit = cap_credit(LinkCreditSnd, MaxQueueCredit),
    {ok, QStates, Actions} = claim_deferred_then_credit(
                               QName, Ctag, Tokens, QDeliveryCount,
                               CappedCredit, Drain, QStates0),
    Link = Link0#outgoing_link{
             client_flow_ctl = CFC#client_flow_ctl{
                                 credit = LinkCreditSnd,
                                 echo = Echo},
             queue_flow_ctl = QFC#queue_flow_ctl{
                                credit = CappedCredit,
                                drain = Drain},
             at_least_one_credit_req_in_flight = true,
             stashed_credit_req = none
            },
    S = S0#state{queue_states = QStates,
                 outgoing_links = OutgoingLinks#{Handle := Link}},
    handle_queue_actions(Actions, S).

send_pending_delivery(#pending_delivery{
                         frames = Frames,
                         outgoing_unsettled = #outgoing_unsettled{consumer_tag = Ctag}
                        } = Pending,
                      Buf0,
                      #state{remote_incoming_window = Space,
                             outgoing_links = OutgoingLinks,
                             cfg = #cfg{writer_pid = WriterPid,
                                        channel_num = Ch}
                            } = State0) ->
    Handle = ctag_to_handle(Ctag),
    case is_map_key(Handle, OutgoingLinks) of
        true ->
            case send_frames(send_fun(WriterPid, Ch), Frames, Space) of
                {sent_all, SpaceLeft} ->
                    State1 = State0#state{outgoing_pending = Buf0},
                    State = sent_pending_delivery(Pending, Handle, State1),
                    {SpaceLeft, State};
                {sent_some, SpaceLeft, Rest} ->
                    Buf = queue:in_r(Pending#pending_delivery{frames = Rest}, Buf0),
                    State = State0#state{outgoing_pending = Buf},
                    {SpaceLeft, State}
            end;
        false ->
            %% Link got detached. Either the client closed the link in which case the queue
            %% already requeued all checked out messages or the queue doesn't exist anymore
            %% in which case there is no point in requeuing this message.
            %% Therefore, ignore (drop) this delivery.
            State = State0#state{outgoing_pending = Buf0},
            {Space, State}
    end;
send_pending_delivery(#pending_management_delivery{link_name = Name,
                                                   frames = Frames} = Pending,
                      Buf0,
                      #state{remote_incoming_window = Space,
                             management_link_pairs = Pairs,
                             cfg = #cfg{writer_pid = WriterPid,
                                        channel_num = Ch}
                            } = State0) ->
    SendFun = send_fun(WriterPid, Ch),
    case send_frames(SendFun, Frames, Space) of
        {sent_all, SpaceLeft} ->
            #management_link_pair{pending_responses = N} = Pair0 = maps:get(Name, Pairs),
            Pair = Pair0#management_link_pair{pending_responses = N - 1},
            State1 = State0#state{outgoing_pending = Buf0,
                                  management_link_pairs = maps:update(Name, Pair, Pairs)},
            State2 = maybe_grant_mgmt_link_credit(Pair, State1),
            State = maybe_send_mgmt_flow_reply(Pair, State2),
            {SpaceLeft, State};
        {sent_some, SpaceLeft, Rest} ->
            Buf = queue:in_r(Pending#pending_management_delivery{frames = Rest}, Buf0),
            State = State0#state{outgoing_pending = Buf},
            {SpaceLeft, State}
    end.

send_frames(_, [], SpaceLeft) ->
    {sent_all, SpaceLeft};
send_frames(_, Rest, SpaceLeft = 0) ->
    {sent_some, SpaceLeft, Rest};
send_frames(SendFun, [[Transfer, Sections] | Rest] = Frames, SpaceLeft) ->
    case SendFun(Transfer, Sections) of
        ok ->
            send_frames(SendFun, Rest, SpaceLeft - 1);
        {error, blocked} ->
            {sent_some, SpaceLeft, Frames}
    end.

send_fun(WriterPid, Ch) ->
    fun(Transfer, Sections) ->
            rabbit_amqp_writer:send_command(WriterPid, Ch, Transfer, Sections)
    end.

sent_pending_delivery(#pending_delivery{
                         outgoing_unsettled = #outgoing_unsettled{
                                                 consumer_tag = Ctag,
                                                 queue_name = QName}} = Pending,
                      Handle,
                      #state{outgoing_links = OutgoingLinks0,
                             queue_states = QStates0} = S0) ->

    #outgoing_link{client_flow_ctl = CFC0,
                   queue_flow_ctl = QFC0,
                   at_least_one_credit_req_in_flight = CreditReqInFlight0
                  } = Link0 = maps:get(Handle, OutgoingLinks0),
    #client_flow_ctl{delivery_count = CDeliveryCount0,
                     credit = CCredit0
                    } = CFC0,
    #queue_flow_ctl{delivery_count = QDeliveryCount0,
                    credit = QCredit0
                   } = QFC0,

    CDeliveryCount = add(CDeliveryCount0, 1),
    %% Even though the spec mandates
    %% "If the link-credit is less than or equal to zero, i.e.,
    %% the delivery-count is the same as or greater than the
    %% delivery-limit, a sender MUST NOT send more messages."
    %% we forced the message through to be sent to the client.
    %% Due to our dual link approach, we don't want to buffer any
    %% messages in the session if the receiving client dynamically
    %% decreased link credit. The alternative is to requeue messages.
    %% "the receiver MAY either handle the excess messages normally
    %% or detach the link with a transfer-limit-exceeded error code."
    CCredit = max(0, CCredit0 - 1),

    QDeliveryCount = add(QDeliveryCount0, 1),
    QCredit1 = max(0, QCredit0 - 1),

    {QCredit, CreditReqInFlight, QStates, Actions} =
    case QCredit1 =:= 0 andalso
         CCredit > 0 andalso
         not CreditReqInFlight0 of
        true ->
            %% assertion
            none = Link0#outgoing_link.stashed_credit_req,
            %% Provide queue next batch of credits.
            CappedCredit = cap_credit(CCredit,
                                      S0#state.cfg#cfg.max_queue_credit),
            {ok, QStates1, Actions0} =
            rabbit_queue_type:credit(
              QName, Ctag, QDeliveryCount, CappedCredit,
              QFC0#queue_flow_ctl.drain, QStates0),
            {CappedCredit, true, QStates1, Actions0};
        false ->
            {QCredit1, CreditReqInFlight0, QStates0, []}
    end,

    CFC = CFC0#client_flow_ctl{delivery_count = CDeliveryCount,
                               credit = CCredit},
    QFC = QFC0#queue_flow_ctl{delivery_count = QDeliveryCount,
                              credit = QCredit},
    Link = Link0#outgoing_link{client_flow_ctl = CFC,
                               queue_flow_ctl = QFC,
                               at_least_one_credit_req_in_flight = CreditReqInFlight},
    OutgoingLinks = OutgoingLinks0#{Handle := Link},
    S1 = S0#state{outgoing_links = OutgoingLinks,
                  queue_states = QStates},
    S = handle_queue_actions(Actions, S1),
    record_outgoing_unsettled(Pending, S).

record_outgoing_unsettled(#pending_delivery{queue_ack_required = true,
                                            delivery_id = DeliveryId,
                                            outgoing_unsettled = Unsettled},
                          #state{outgoing_unsettled_map = Map0} = State) ->
    %% Record by DeliveryId such that we will ack this message to the queue
    %% once we receive the DISPOSITION from the AMQP client.
    Map = Map0#{DeliveryId => Unsettled},
    State#state{outgoing_unsettled_map = Map};
record_outgoing_unsettled(#pending_delivery{queue_ack_required = false}, State) ->
    %% => 'snd-settle-mode' at attachment must have been 'settled'.
    %% => 'settled' field in TRANSFER must have been 'true'.
    %% => AMQP client won't ack this message.
    %% Also, queue client already acked to queue on behalf of us.
    State.

%% Implements section "receiving a transfer" in 2.5.6
session_flow_control_received_transfer(
  #state{next_incoming_id = NextIncomingId,
         incoming_window = InWindow0,
         remote_outgoing_window = RemoteOutgoingWindow,
         cfg = #cfg{incoming_window_margin = Margin,
                    resource_alarms = Alarms,
                    max_incoming_window = MaxIncomingWindow}
        } = State) ->
    InWindow1 = InWindow0 - 1,
    case InWindow1 < -Margin of
        true ->
            protocol_error(
              ?V_1_0_SESSION_ERROR_WINDOW_VIOLATION,
              "incoming window violation (tolerated excess tranfers: ~b)",
              [Margin]);
        false ->
            ok
    end,
    {Flows, InWindow} = case InWindow1 =< (MaxIncomingWindow div 2) andalso
                             sets:is_empty(Alarms) of
                            true ->
                                %% We've reached halfway and there are no
                                %% disk or memory alarm, open the window.
                                {[#'v1_0.flow'{}], MaxIncomingWindow};
                            false ->
                                {[], InWindow1}
                        end,
    {Flows, State#state{incoming_window = InWindow,
                        next_incoming_id = add(NextIncomingId, 1),
                        remote_outgoing_window = RemoteOutgoingWindow - 1}}.

%% Implements section "sending a transfer" in 2.5.6
session_flow_control_sent_transfers(
  NumTransfers,
  #state{remote_incoming_window = RemoteIncomingWindow,
         next_outgoing_id = NextOutgoingId} = State) ->
    State#state{remote_incoming_window = RemoteIncomingWindow - NumTransfers,
                next_outgoing_id = add(NextOutgoingId, NumTransfers)}.

disposition_last(_First, ?UINT(Last)) ->
    Last;
disposition_last(First, undefined) ->
    %% "If not set, this is taken to be the same as first." [2.7.6]
    First.

settle_delivery_id(Current, {Settled, Unsettled} = Acc) ->
    case maps:take(Current, Unsettled) of
        {#outgoing_unsettled{queue_name = QName,
                             consumer_tag = Ctag,
                             msg_id = MsgId}, Unsettled1} ->
            Settled1 = maps_update_with(
                         {QName, Ctag},
                         fun(MsgIds) -> [MsgId | MsgIds] end,
                         [MsgId],
                         Settled),
            {Settled1, Unsettled1};
        error ->
            Acc
    end.

settle_op_from_outcome(#'v1_0.accepted'{}) ->
    complete;
settle_op_from_outcome(#'v1_0.rejected'{}) ->
    discard;
settle_op_from_outcome(#'v1_0.released'{}) ->
    requeue;

%% Not all queue types support the modified outcome fields correctly.
%% However, we still allow the client to settle with the modified outcome
%% because some client libraries such as Apache QPid make use of it:
%% https://github.com/apache/qpid-jms/blob/90eb60f59cb59b7b9ad8363ee8a843d6903b8e77/qpid-jms-client/src/main/java/org/apache/qpid/jms/JmsMessageConsumer.java#L464
%% In such cases, it's better when RabbitMQ does not end the session.
%% See https://github.com/rabbitmq/rabbitmq-server/issues/6121
settle_op_from_outcome(#'v1_0.modified'{delivery_failed = DelFailed,
                                        undeliverable_here = UndelHere,
                                        message_annotations = Anns0}) ->
    Anns = case Anns0 of
               undefined ->
                   #{};
               {map, KVList} ->
                   Anns1 = lists:map(
                             %% "all symbolic keys except those beginning with "x-" are reserved." [3.2.10]
                             fun({{symbol, <<"x-opt-deferral-token">> = K}, {utf8, Bin} = V}) ->
                                     _ = validate_deferral_token_size(Bin),
                                     {K, unwrap_simple_type(V)};
                                ({{symbol, <<"x-opt-deferral-token">>}, Other}) ->
                                     protocol_error(
                                       ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                                       "x-opt-deferral-token must be of AMQP type utf8, got: ~tP",
                                       [Other, ?FORMAT_DEPTH_LIMIT]);
                                ({{symbol, <<"x-", _/binary>> = K}, V}) ->
                                     {K, unwrap_simple_type(V)}
                             end, KVList),
                   maps:from_list(Anns1)
           end,
    {modify,
     default(DelFailed, false),
     default(UndelHere, false),
     Anns};
settle_op_from_outcome(Outcome) ->
    protocol_error(
      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
      "Unrecognised state: ~tP in DISPOSITION",
      [Outcome, ?FORMAT_DEPTH_LIMIT]).

-spec flow({uint, link_handle()}, sequence_no(), rabbit_queue_type:credit()) ->
    #'v1_0.flow'{}.
flow(Handle, DeliveryCount, LinkCredit) ->
    #'v1_0.flow'{handle = Handle,
                 delivery_count = ?UINT(DeliveryCount),
                 link_credit = ?UINT(LinkCredit)}.

session_flow_fields(Frames, State)
  when is_list(Frames) ->
    [session_flow_fields(F, State) || F <- Frames];
session_flow_fields(Flow = #'v1_0.flow'{},
                    #state{next_outgoing_id = NextOutgoingId,
                           next_incoming_id = NextIncomingId,
                           incoming_window = IncomingWindow0}) ->
    %% IncomingWindow0 can be negative when the sending client overshoots our window.
    %% However, we must set a floor of 0 in the FLOW frame because field incoming-window is an uint.
    IncomingWindow = max(0, IncomingWindow0),
    Flow#'v1_0.flow'{
           next_outgoing_id = ?UINT(NextOutgoingId),
           outgoing_window = ?UINT_OUTGOING_WINDOW,
           next_incoming_id = ?UINT(NextIncomingId),
           incoming_window = ?UINT(IncomingWindow)};
session_flow_fields(Frame, _State) ->
    Frame.

%% Implements section "receiving a flow" in 2.5.6
session_flow_control_received_flow(
  #'v1_0.flow'{next_incoming_id = FlowNextIncomingId,
               incoming_window = ?UINT(FlowIncomingWindow),
               next_outgoing_id = ?UINT(FlowNextOutgoingId),
               outgoing_window = ?UINT(FlowOutgoingWindow)},
  #state{next_outgoing_id = NextOutgoingId} = State) ->

    Seq = case FlowNextIncomingId of
              ?UINT(Id) -> Id;
              undefined -> ?INITIAL_OUTGOING_TRANSFER_ID
          end,
    InFlight = case range_size(Seq, NextOutgoingId) of
                   undefined ->
                       protocol_error(
                         ?V_1_0_SESSION_ERROR_WINDOW_VIOLATION,
                         "next-incoming-id from FLOW (~b) leads next-outgoing-id (~b)",
                         [Seq, NextOutgoingId]);
                   Size ->
                       Size - 1
               end,
    RemoteIncomingWindow = max(0, FlowIncomingWindow - InFlight),

    State#state{next_incoming_id = FlowNextOutgoingId,
                remote_outgoing_window = FlowOutgoingWindow,
                remote_incoming_window = RemoteIncomingWindow}.

handle_queue_event({queue_event, QRef, Evt},
                   #state{queue_states = QStates0} = S0) ->
    case rabbit_queue_type:handle_event(QRef, Evt, QStates0) of
        {ok, QStates1, Actions} ->
            S = S0#state{queue_states = QStates1},
            handle_queue_actions(Actions, S);
        {eol, Actions} ->
            S = handle_queue_actions(Actions, S0),
            S#state{stashed_eol = [QRef | S#state.stashed_eol]};
        {protocol_error, _Type, Reason, ReasonArgs} ->
            protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR, Reason, ReasonArgs)
    end.

handle_queue_actions(Actions, State) ->
    lists:foldl(
      fun ({settled, _QName, _Corrs} = Action, #state{stashed_settled = As} = S) ->
              S#state{stashed_settled = [Action | As]};
          ({rejected, _QName, _Reason, _Corrs} = Action, #state{stashed_rejected = As} = S) ->
              S#state{stashed_rejected = [Action | As]};
          ({released, _QName, CTag, MsgIds, timeout}, #state{stashed_consumer_timeout = Map} = S) ->
              L = lists:map(fun(MsgId) ->
                                    {{CTag, MsgId}, true}
                            end, MsgIds),
              S#state{stashed_consumer_timeout = maps:merge(Map, maps:from_list(L))};
          ({deliver, CTag, AckRequired, Msgs}, S0) ->
              lists:foldl(fun(Msg, S) ->
                                  handle_deliver(CTag, AckRequired, Msg, S)
                          end, S0, Msgs);
          ({credit_reply, Ctag, DelCnt, Credit0, Avail, Drain},
           #state{outgoing_pending = Pending} = S) ->
              %% Backward compat clause: Add link state properties
              A = #credit_reply{ctag = Ctag,
                                delivery_count = DelCnt,
                                credit = Credit0,
                                available = Avail,
                                drain = Drain,
                                properties = #{}},
              S#state{outgoing_pending = queue:in(A, Pending)};
          (#credit_reply{} = Action, #state{outgoing_pending = Pending} = S) ->
              S#state{outgoing_pending = queue:in(Action, Pending)};
          ({queue_down, QName}, #state{stashed_down = L} = S) ->
              S#state{stashed_down = [QName | L]};
          ({queue_deleted, QName}, #state{stashed_eol = L} = S) ->
              S#state{stashed_eol = [QName | L]};
          ({consumer_taken_over, _QName, CTag}, S) ->
              %% "the first attach MUST then be closed with a link error of
              %% stolen" [2.6.1]
              detach_resumable_link(CTag, true, ?V_1_0_LINK_ERROR_STOLEN,
                                    <<"the link was resumed by another connection">>,
                                    S);
          ({consumer_detached, _QName, CTag}, S) ->
              detach_resumable_link(CTag, false, ?V_1_0_LINK_ERROR_DETACH_FORCED,
                                    <<"the queue lost contact with this session">>,
                                    S);
          ({txn_discharged, QName, TxnId}, S) ->
              txn_participant_discharged(QName, TxnId, S);
          ({txn_prepared, QName, TxnId}, S) ->
              txn_participant_applied(QName, TxnId, S);
          ({txn_prepare_failed, QName, TxnId}, S) ->
              txn_prepare_failed(QName, TxnId, "failed to keep the transaction", S);
          ({txn_settled, _QName, Correlations}, S) ->
              txn_work_confirmed(Correlations, S);
          ({txn_rejected, QName, Reason, Correlations}, S0) ->
              S = txn_work_confirmed(Correlations, S0),
              txn_rollback_only(
                txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                          "~ts rejected a transactional settlement: ~ts",
                          [rabbit_misc:rs(QName), Reason]),
                S);
          (_Action, S) ->
              %% Ignore 'block' and 'unblock' queue actions since we rely on our
              %% own mechanism to detect if a client sends to fast into a link:
              %% If the number of outstanding queue confirmations grows, we won't
              %% grant new credits to publishers.
              S
      end, State, Actions).

handle_deliver(ConsumerTag, AckRequired,
               {QName, _QPid, MsgId, Redelivered, Mc0} = Msg,
               #state{outgoing_pending = Pending,
                      outgoing_delivery_id = DeliveryId,
                      outgoing_links = OutgoingLinks,
                      cfg = #cfg{outgoing_max_frame_size = MaxFrameSize,
                                 conn_name = ConnName,
                                 channel_num = ChannelNum,
                                 user = #user{username = Username},
                                 trace_state = Trace,
                                 msg_interceptor_ctx = MsgIcptCtx}} = State) ->
    Handle = ctag_to_handle(ConsumerTag),
    case OutgoingLinks of
        #{Handle := #outgoing_link{queue_type = QType,
                                   send_settled = SendSettled,
                                   max_message_size = MaxMessageSize,
                                   resume = Resume} = Link} ->
            {Dtag, Resumed, State1} =
                case Resume of
                    none ->
                        {delivery_tag(MsgId, SendSettled), false, State};
                    #{key := Key, resuming := Resuming} ->
                        {resume_delivery_tag(Key, MsgId),
                         is_map_key(MsgId, Resuming),
                         State#state{outgoing_links =
                                     OutgoingLinks#{Handle :=
                                                    Link#outgoing_link{
                                                      resume = Resume#{resuming :=
                                                                       maps:remove(MsgId, Resuming)}}}}}
                end,
            Transfer = #'v1_0.transfer'{handle = ?UINT(Handle),
                                        delivery_id = ?UINT(DeliveryId),
                                        delivery_tag = {binary, Dtag},
                                        message_format = ?UINT(?MESSAGE_FORMAT),
                                        settled = SendSettled,
                                        resume = Resumed,
                                        more = false},
            Mc1 = rabbit_msg_interceptor:intercept_outgoing(Mc0, MsgIcptCtx),
            Mc2 = mc:convert(mc_amqp, Mc1),
            Mc = mc:set_annotation(redelivered, Redelivered, Mc2),
            Sections = mc:protocol_state(Mc),
            validate_message_size(Sections, MaxMessageSize),
            Frames = transfer_frames(Transfer, Sections, MaxFrameSize),
            messages_delivered(Redelivered, QType),
            rabbit_trace:tap_out(Msg, ConnName, ChannelNum, Username, Trace),
            Del = #outgoing_unsettled{msg_id = MsgId,
                                      consumer_tag = ConsumerTag,
                                      queue_name = QName},
            PendingDel = #pending_delivery{frames = Frames,
                                           queue_ack_required = AckRequired,
                                           delivery_id = DeliveryId,
                                           outgoing_unsettled = Del},
            State1#state{outgoing_pending = queue:in(PendingDel, Pending),
                         outgoing_delivery_id = add(DeliveryId, 1)};
        _ ->
            ?LOG_WARNING(
               "No link handle ~b exists for delivery with consumer tag ~p from queue ~tp",
               [Handle, ConsumerTag, QName]),
            State
    end.

%% "The delivery-tag MUST be unique amongst all deliveries that could be
%% considered unsettled by either end of the link." [2.6.12]
delivery_tag(MsgId, _)
  when is_integer(MsgId) ->
    %% We use MsgId (the consumer scoped sequence number from the queue) as
    %% delivery-tag since delivery-tag must be unique only per link (not per session).
    %% "A delivery-tag can be up to 32 octets of binary data." [2.8.7]
    case MsgId =< ?UINT_MAX of
        true -> <<MsgId:32>>;
        false -> <<MsgId:64>>
    end;
delivery_tag(undefined, true) ->
    %% Both ends of the link will always consider this message settled because
    %% "the sender will send all deliveries settled to the receiver" [3.8.2].
    %% Hence, the delivery tag does not have to be unique on this link.
    %% However, the spec still mandates to send a delivery tag.
    <<>>;
%% Message comes from a (classic) priority queue.
delivery_tag({Priority, undefined}, true)
  when is_integer(Priority) ->
    <<>>;
delivery_tag(MsgId = {Priority, Seq}, _)
  when is_integer(Priority) andalso
       is_integer(Seq) ->
    term_to_binary(MsgId).

%%%%%%%%%%%%%%%%%%%%%
%%% Incoming Link %%%
%%%%%%%%%%%%%%%%%%%%%

incoming_mgmt_link_transfer(
  #'v1_0.transfer'{
     settled = Settled,
     more = More,
     handle = ?UINT(IncomingHandleInt)},
  Request,
  #state{management_link_pairs = LinkPairs,
         incoming_management_links = IncomingLinks,
         outgoing_management_links = OutgoingLinks,
         outgoing_pending = Pending,
         outgoing_delivery_id = OutgoingDeliveryId,
         permission_cache = PermCache0,
         topic_permission_cache = TopicPermCache0,
         cfg = #cfg{outgoing_max_frame_size = MaxFrameSize,
                    vhost = Vhost,
                    user = User,
                    reader_pid = ReaderPid}
        } = State0) ->
    IncomingLink0 = case maps:find(IncomingHandleInt, IncomingLinks) of
                        {ok, Link} ->
                            Link;
                        error ->
                            protocol_error(
                              ?V_1_0_SESSION_ERROR_UNATTACHED_HANDLE,
                              "Unknown link handle: ~p", [IncomingHandleInt])
                    end,
    %% We only allow settled management requests
    %% given that we are going to send a response anyway.
    true = Settled,
    %% In the current implementation, we disallow large incoming management request messages.
    false = default(More, false),
    #management_link{name = Name,
                     delivery_count = IncomingDeliveryCount0,
                     credit = IncomingCredit0,
                     max_message_size = IncomingMaxMessageSize
                    } = IncomingLink0,
    case IncomingCredit0 > 0 of
        true ->
            ok;
        false ->
            protocol_error(
              ?V_1_0_LINK_ERROR_TRANSFER_LIMIT_EXCEEDED,
              "insufficient credit (~b) for management link from client to RabbitMQ",
              [IncomingCredit0])
    end,
    #management_link_pair{
       incoming_half = IncomingHandleInt,
       outgoing_half = OutgoingHandleInt,
       pending_responses = PendingResponses
      } = LinkPair0 = maps:get(Name, LinkPairs),
    OutgoingLink0 = case OutgoingHandleInt of
                        unattached ->
                            protocol_error(
                              ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                              "received transfer on half open management link pair", []);
                        _ ->
                            maps:get(OutgoingHandleInt, OutgoingLinks)
                    end,
    #management_link{name = Name,
                     delivery_count = OutgoingDeliveryCount,
                     credit = OutgoingCredit,
                     max_message_size = OutgoingMaxMessageSize} = OutgoingLink0,
    case OutgoingCredit > 0 of
        true ->
            ok;
        false ->
            protocol_error(
              ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
              "insufficient credit (~b) for management link from RabbitMQ to client",
              [OutgoingCredit])
    end,
    validate_message_size(Request, IncomingMaxMessageSize),
    {Response,
     {PermCache, TopicPermCache}} = rabbit_amqp_management:handle_request(
                                      Request, Vhost, User, ReaderPid, {PermCache0, TopicPermCache0}),

    Transfer = #'v1_0.transfer'{
                  handle = ?UINT(OutgoingHandleInt),
                  delivery_id = ?UINT(OutgoingDeliveryId),
                  delivery_tag = {binary, <<>>},
                  message_format = ?UINT(?MESSAGE_FORMAT),
                  settled = true,
                  more = false},
    validate_message_size(Response, OutgoingMaxMessageSize),
    Frames = transfer_frames(Transfer, Response, MaxFrameSize),
    PendingDelivery = #pending_management_delivery{link_name = Name,
                                                   frames = Frames},
    IncomingLink = IncomingLink0#management_link{delivery_count = add(IncomingDeliveryCount0, 1),
                                                 credit = IncomingCredit0 - 1},
    OutgoingLink = OutgoingLink0#management_link{delivery_count = add(OutgoingDeliveryCount, 1),
                                                 credit = OutgoingCredit - 1},
    LinkPair = LinkPair0#management_link_pair{pending_responses = PendingResponses + 1},
    State = State0#state{
              outgoing_delivery_id = add(OutgoingDeliveryId, 1),
              outgoing_pending = queue:in(PendingDelivery, Pending),
              management_link_pairs = maps:update(Name, LinkPair, LinkPairs),
              incoming_management_links = maps:update(IncomingHandleInt, IncomingLink, IncomingLinks),
              outgoing_management_links = maps:update(OutgoingHandleInt, OutgoingLink, OutgoingLinks),
              permission_cache = PermCache,
              topic_permission_cache = TopicPermCache},
    {[], State}.

%%%%%%%%%%%%%%%%%%%%
%%% Transactions %%%
%%%%%%%%%%%%%%%%%%%%

is_control_link(Handle, #state{control_link = #control_link{handle = Handle}}) ->
    true;
is_control_link(_, _) ->
    false.

wants_xa({array, symbol, Caps}) ->
    lists:member(?XA_CAPABILITY, Caps);
wants_xa({symbol, _} = Cap) ->
    Cap =:= ?XA_CAPABILITY;
wants_xa(_) ->
    false.

supports_rejected_outcome(#'v1_0.source'{outcomes = {array, symbol, Outcomes}}) ->
    lists:member(?V_1_0_SYMBOL_REJECTED, Outcomes);
supports_rejected_outcome(#'v1_0.source'{default_outcome = #'v1_0.rejected'{}}) ->
    true;
supports_rejected_outcome(_) ->
    false.

control_link_transfer(#'v1_0.transfer'{more = true}, _, State) ->
    detach_control_link(
      txn_error(?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                "multi-transfer messages on the control link are not supported", []),
      State);
control_link_transfer(#'v1_0.transfer'{}, _,
                      #state{control_link = #control_link{credit = Credit}} = State)
  when Credit =< 0 ->
    detach_control_link(
      txn_error(?V_1_0_LINK_ERROR_TRANSFER_LIMIT_EXCEEDED,
                "insufficient credit on the control link", []),
      State);
control_link_transfer(#'v1_0.transfer'{settled = true}, _, State) ->
    %% "If the coordinator receives a transfer that has been settled by the
    %% sender, it SHOULD detach with an amqp:illegal-state error." [4.2]
    detach_control_link(
      txn_error(?V_1_0_AMQP_ERROR_ILLEGAL_STATE,
                "transfers on the control link must not be sent settled", []),
      State);
control_link_transfer(#'v1_0.transfer'{state = DeliveryState}, _, State)
  when DeliveryState =/= undefined ->
    %% "No transactional work is allowed on the control link." [4.1]
    detach_control_link(
      txn_error(?V_1_0_AMQP_ERROR_ILLEGAL_STATE,
                "transfers on the control link must not carry a delivery state", []),
      State);
control_link_transfer(#'v1_0.transfer'{delivery_id = ?UINT(DeliveryId)}, Payload,
                      #state{control_link = Link = #control_link{delivery_count = DeliveryCount,
                                                                 credit = Credit,
                                                                 xa = Xa}} = State0) ->
    State1 = State0#state{control_link = Link#control_link{
                                           delivery_count = add(DeliveryCount, 1),
                                           credit = Credit - 1}},
    {Frames, State} = case decode_control_message(Payload) of
                          #'v1_0.declare'{global_id = undefined} ->
                              handle_declare(DeliveryId, undefined, State1);
                          {declare_xid, Xid} when Xa ->
                              handle_declare(DeliveryId, Xid, State1);
                          {declare_xid, _} ->
                              control_link_error(
                                DeliveryId,
                                txn_error(?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                                          "distributed transactions are not supported", []),
                                State1);
                          {xa_prepare, TxnId} when Xa ->
                              handle_xa_prepare(DeliveryId, TxnId, State1);
                          {xa_commit, Xid} when Xa ->
                              handle_xa_complete(commit, DeliveryId, Xid, State1);
                          {xa_rollback, Xid} when Xa ->
                              handle_xa_complete(abort, DeliveryId, Xid, State1);
                          {xa_forget, Xid} when Xa ->
                              handle_xa_forget(DeliveryId, Xid, State1);
                          {xa_recover, StartAfter} when Xa ->
                              handle_xa_recover(DeliveryId, StartAfter, State1);
                          {invalid_xid, Description} when Xa ->
                              control_link_error(
                                DeliveryId,
                                txn_error(?V_1_0_AMQP_ERROR_INVALID_FIELD, "~ts", [Description]),
                                State1);
                          #'v1_0.declare'{} ->
                              control_link_error(
                                DeliveryId,
                                txn_error(?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                                          "distributed transactions are not supported", []),
                                State1);
                          #'v1_0.discharge'{txn_id = {binary, TxnId},
                                            fail = Fail} ->
                              handle_discharge(DeliveryId, TxnId, Fail =:= true, State1);
                          _ ->
                              control_link_error(
                                DeliveryId,
                                txn_error(?V_1_0_AMQP_ERROR_DECODE_ERROR,
                                          "expected declare or discharge in a single "
                                          "amqp-value section", []),
                                State1)
                      end,
    maybe_grant_control_link_credit(Frames, State).

decode_control_message(Payload) ->
    try
        Sections = amqp10_framing:decode_bin(iolist_to_binary(Payload)),
        %% "Other standard message sections such as the header
        %% section SHOULD be ignored." [4.2]
        case [Content || #'v1_0.amqp_value'{content = Content} <- Sections] of
            [Content] ->
                decode_control_content(Content);
            _ ->
                undefined
        end
    catch _:_ ->
              undefined
    end.

%% The XA messages and the Xid are described types that the AMQP framing
%% does not know.
decode_control_content({described, Descriptor, {list, [{described, {symbol, ?XA_XID}, XidFields}]}})
  when Descriptor =:= {ulong, 16#31} orelse
       Descriptor =:= ?V_1_0_SYMBOL_DECLARE ->
    with_xid(declare_xid, XidFields);
decode_control_content({described, {symbol, <<"rabbitmq:xa-prepare">>}, {list, [{binary, TxnId}]}}) ->
    {xa_prepare, TxnId};
decode_control_content({described, {symbol, <<"rabbitmq:xa-commit">>}, {list, [{described, {symbol, ?XA_XID}, XidFields}]}}) ->
    with_xid(xa_commit, XidFields);
decode_control_content({described, {symbol, <<"rabbitmq:xa-rollback">>}, {list, [{described, {symbol, ?XA_XID}, XidFields}]}}) ->
    with_xid(xa_rollback, XidFields);
decode_control_content({described, {symbol, <<"rabbitmq:xa-forget">>}, {list, [{described, {symbol, ?XA_XID}, XidFields}]}}) ->
    with_xid(xa_forget, XidFields);
decode_control_content({described, {symbol, <<"rabbitmq:xa-recover">>}, {list, []}}) ->
    {xa_recover, undefined};
decode_control_content({described, {symbol, <<"rabbitmq:xa-recover">>}, {list, [null]}}) ->
    {xa_recover, undefined};
decode_control_content({described, {symbol, <<"rabbitmq:xa-recover">>}, {list, [{described, {symbol, ?XA_XID}, XidFields}]}}) ->
    case parse_xid(XidFields) of
        {ok, Xid} -> {xa_recover, Xid};
        {error, Description} -> {invalid_xid, Description}
    end;
decode_control_content(Content) ->
    amqp10_framing:decode(Content).

with_xid(Tag, XidFields) ->
    case parse_xid(XidFields) of
        {ok, Xid} -> {Tag, Xid};
        {error, Description} -> {invalid_xid, Description}
    end.

parse_xid({list, [{int, FormatId}, {binary, GlobalTxId}, {binary, BranchQual}]})
  when byte_size(GlobalTxId) >= 1 andalso
       byte_size(GlobalTxId) =< 64 andalso
       byte_size(BranchQual) =< 64 ->
    {ok, {FormatId, GlobalTxId, BranchQual}};
parse_xid(_) ->
    {error, <<"invalid xid: expected format-id (int), global-transaction-id "
              "(1 to 64 octets) and branch-qualifier (up to 64 octets)">>}.

xid_to_amqp({FormatId, Gtrid, Bqual}) ->
    {list, [{int, FormatId}, {binary, Gtrid}, {binary, Bqual}]}.

maybe_grant_control_link_credit(
  Frames, #state{control_link = Link = #control_link{handle = Handle,
                                                     delivery_count = DeliveryCount,
                                                     credit = Credit}} = State)
  when Credit =< ?MAX_CONTROL_LINK_CREDIT div 2 ->
    Flow = flow(?UINT(Handle), DeliveryCount, ?MAX_CONTROL_LINK_CREDIT),
    {Frames ++ [Flow],
     State#state{control_link = Link#control_link{credit = ?MAX_CONTROL_LINK_CREDIT}}};
maybe_grant_control_link_credit(Frames, State) ->
    {Frames, State}.

handle_declare(DeliveryId, Xid, #state{txn = undefined} = State) ->
    declare_txn(DeliveryId, Xid, State);
handle_declare(DeliveryId, _Xid, #state{txn = #txn{status = Status,
                                                   discharged = false}} = State)
  when Status =:= open orelse
       Status =:= rollback_only ->
    control_link_error(
      DeliveryId,
      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                "only one transaction per session is supported, and a "
                "transaction is already open", []),
      State);
handle_declare(DeliveryId, Xid, #state{control_link = Link = #control_link{held_declare = undefined}} = State) ->
    %% The previous transaction was discharged, but it has not finished yet.
    %% Hold the declare until it has.
    {[], State#state{control_link = Link#control_link{held_declare = {DeliveryId, Xid}}}};
handle_declare(DeliveryId, _Xid, State) ->
    control_link_error(
      DeliveryId,
      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                "only one transaction per session is supported, and another "
                "declare is already pending", []),
      State).

declare_txn(DeliveryId, Xid, #state{cfg = #cfg{vhost = Vhost,
                                               container_id = ContainerId,
                                               user = #user{username = Username}}} = State) ->
    Meta = #{vhost => Vhost,
             username => Username,
             container_id => ContainerId},
    Result = case Xid of
                 undefined -> rabbit_txn_coordinator:declare(self(), Meta);
                 _ -> rabbit_txn_coordinator:declare(self(), Meta, Xid)
             end,
    case Result of
        {ok, TxnId} ->
            ok = txn_counter(?TXN_DECLARED),
            Timer = erlang:send_after(rabbit_txn_coordinator:timeout(), self(), {txn_timeout, TxnId}),
            Txn = #txn{id = TxnId,
                       xid = Xid,
                       timer = Timer},
            Disposition = disposition(DeliveryId, #'v1_0.declared'{txn_id = {binary, TxnId}}),
            {[Disposition], State#state{txn = Txn}};
        {error, duplicate_xid} ->
            control_link_error(
              DeliveryId,
              txn_error(?XA_ERROR_DUPLICATE_ID, "the xid is already in use", []),
              State);
        {error, Reason} ->
            control_link_error(
              DeliveryId,
              txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                        "failed to declare transaction: ~tp", [Reason]),
              State)
    end.

handle_discharge(DeliveryId, TxnId, Fail,
                 #state{txn = #txn{id = TxnId,
                                   status = Status,
                                   discharged = false} = Txn} = State)
  when Status =:= open orelse
       Status =:= rollback_only ->
    case has_incomplete_txn_transfer(TxnId, State) of
        true ->
            %% "It is an error for the controller to attempt to discharge a
            %% transaction against which a partial delivery has been posted. If this
            %% happens, the control link MUST be terminated with the
            %% transaction-rollback error." [4.4.1]
            Error = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                              "discharged while a transactional multi-transfer "
                              "delivery is incomplete", []),
            case Fail of
                true ->
                    detach_control_link(Error, State);
                false ->
                    {Frames0, State1} = abort_txn(failed, State),
                    {Frames, State2} = detach_control_link(Error, State1),
                    {Frames0 ++ Frames, State2}
            end;
        false when Fail ->
            abort_txn({accepted, DeliveryId}, State);
        false ->
            %% We commit once all target queues have confirmed the transactional work.
            Txn1 = case Status of
                       open -> Txn#txn{status = committing};
                       rollback_only -> Txn
                   end,
            {[], State#state{txn = Txn1#txn{discharged = true,
                                            discharge_id = DeliveryId}}}
    end;
handle_discharge(DeliveryId, TxnId, _Fail,
                 #state{txn = #txn{id = TxnId,
                                   xid = Xid,
                                   status = Status}} = State)
  when Xid =/= undefined andalso
       (Status =:= preparing orelse Status =:= preparing_queues) ->
    control_link_error(
      DeliveryId,
      txn_error(?XA_ERROR_PROTOCOL_ERROR,
                "the transaction is being prepared", []),
      State);
handle_discharge(DeliveryId, _TxnId, _Fail, State) ->
    control_link_error(
      DeliveryId,
      txn_error(?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID,
                "unknown transaction ID", []),
      State).

has_incomplete_txn_transfer(TxnId, #state{incoming_links = Links}) ->
    lists:any(fun(#incoming_link{multi_transfer_msg = #multi_transfer_msg{txn_id = Id}}) ->
                      Id =:= TxnId;
                 (#incoming_link{}) ->
                      false
              end, maps:values(Links)).

send_txn_frames(#state{txn = undefined,
                       xa_completions = Completions} = State)
  when map_size(Completions) =:= 0 ->
    State;
send_txn_frames(State0) ->
    {Frames0, State1} = progress_xa_completions(State0),
    {Frames, State} = progress_txn(State1),
    send_frames(Frames0 ++ Frames, State),
    State.

send_frames(Frames, #state{cfg = #cfg{writer_pid = Writer,
                                      channel_num = ChannelNum}} = State) ->
    lists:foreach(fun(Frame) ->
                          rabbit_amqp_writer:send_command(Writer, ChannelNum, Frame)
                  end, session_flow_fields(Frames, State)).

%% Moves the transaction forward once what it waits for has happened.
progress_txn(#state{txn = #txn{status = committing,
                               unconfirmed = Unconfirmed}} = State0)
  when map_size(Unconfirmed) =:= 0 ->
    {Frames0, State1} = commit_txn(State0),
    {Frames, State} = progress_txn(State1),
    {Frames0 ++ Frames, State};
progress_txn(#state{txn = #txn{status = preparing,
                               unconfirmed = Unconfirmed}} = State0)
  when map_size(Unconfirmed) =:= 0 ->
    progress_txn(prepare_participants(State0));
progress_txn(#state{txn = #txn{status = preparing_queues,
                               discharging = Discharging}} = State0)
  when map_size(Discharging) =:= 0 ->
    {Frames0, State1} = prepare_txn(State0),
    {Frames, State} = progress_txn(State1),
    {Frames0 ++ Frames, State};
progress_txn(#state{txn = #txn{status = rollback_only,
                               rollback_reason = Reason,
                               discharged = true,
                               discharge_id = DeliveryId}} = State0) ->
    {Frames0, State1} = abort_txn({rejected, DeliveryId, Reason}, State0),
    {Frames, State} = progress_txn(State1),
    {Frames0 ++ Frames, State};
progress_txn(#state{txn = #txn{status = committed,
                               id = TxnId,
                               discharge_id = DeliveryId,
                               discharging = Discharging,
                               forget = Forget}} = State0)
  when map_size(Discharging) =:= 0 ->
    %% All participants have applied the commit.
    ok = case Forget of
             true -> rabbit_txn_coordinator:forget(TxnId);
             false -> ok
         end,
    {Frames0, State1} = reply_discharge({accepted, DeliveryId}, State0),
    Frames1 = settle_retired(State1),
    {Frames, State} = finish_txn(State1),
    {Frames0 ++ Frames1 ++ Frames, State};
progress_txn(#state{txn = #txn{status = aborting,
                               discharging = Discharging}} = State)
  when map_size(Discharging) =:= 0 ->
    finish_txn(State);
progress_txn(State) ->
    {[], State}.

commit_txn(#state{txn = #txn{id = TxnId,
                             participants = Participants,
                             discharge_id = DeliveryId}} = State0)
  when map_size(Participants) =:= 0 ->
    %% The transaction did not do any work, so there is nothing to commit.
    ok = rabbit_txn_coordinator:forget(TxnId),
    ok = txn_counter(?TXN_COMMITTED),
    {Frames0, State1} = reply_discharge({accepted, DeliveryId}, State0),
    {Frames, State} = finish_txn(State1),
    {Frames0 ++ Frames, State};
commit_txn(#state{txn = #txn{id = TxnId,
                             participants = Participants,
                             timer = Timer0} = Txn} = State0) ->
    %% If we crash in this callback, terminate/2 gets the state from before
    %% the callback, in which the transaction might still be open.
    put(?TXN_COMMIT_ATTEMPTED, TxnId),
    case commit_record(TxnId, maps:keys(Participants), ?TXN_COMMIT_ATTEMPTS) of
        ok ->
            %% The transaction is committed.
            ok = txn_counter(?TXN_COMMITTED),
            ok = erlang:cancel_timer(Timer0, [{async, true}, {info, false}]),
            Timer = erlang:send_after(txn_apply_timeout(), self(), {txn_apply_timeout, TxnId}),
            State = State0#state{txn = Txn#txn{status = committed,
                                               timer = Timer}},
            {[], discharge_participants(commit, State)};
        {error, Reason} ->
            %% A committed record can be removed before a lost reply is retried.
            protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                           "transaction commit outcome is unknown: ~tp", [Reason])
    end.

commit_record(TxnId, QNames, Attempts) ->
    case rabbit_txn_coordinator:commit(TxnId, QNames) of
        {error, Reason} when Reason =/= unknown_id andalso
                             Attempts > 1 ->
            ?LOG_WARNING("Failed to commit transaction, retrying: ~tp", [Reason]),
            commit_record(TxnId, QNames, Attempts - 1);
        Result ->
            Result
    end.

%% The outcome is decided, so we can reply straight away.
%% "Note that the coordinator MUST always be able to complete
%% a discharge where the fail flag is set to true" [4.3]
abort_txn(Reply, #state{txn = #txn{id = TxnId,
                                    timer = Timer0} = Txn} = State0) ->
    ok = rabbit_txn_coordinator:forget(TxnId),
    ok = case Reply of
             {rejected, _, _} -> txn_counter(?TXN_FAILED);
             failed -> txn_counter(?TXN_FAILED);
             _ -> txn_counter(?TXN_ROLLED_BACK)
         end,
    ok = erlang:cancel_timer(Timer0, [{async, true}, {info, false}]),
    Timer = erlang:send_after(txn_apply_timeout(), self(), {txn_apply_timeout, TxnId}),
    State1 = State0#state{txn = Txn#txn{status = aborting,
                                        discharge_id = undefined,
                                        timer = Timer}},
    State2 = discharge_participants(abort, State1),
    {Frames0, State3} = case Txn#txn.xid of
                            undefined ->
                                {[], restore_retired(State2)};
                            _ ->
                                %% The messages of an XA branch go back to the
                                %% queue, as they do after a prepared branch
                                %% rolled back.
                                return_retired(State2)
                        end,
    {Frames, State} = reply_discharge(Reply, State3),
    {Frames0 ++ Frames, State}.

discharge_participants(Outcome, #state{txn = #txn{id = TxnId,
                                                  participants = Participants} = Txn,
                                       queue_states = QStates0} = State0) ->
    {QStates, Actions} = maps:fold(
                           fun(QName, ok, {QS0, As0}) ->
                                   {ok, QS, As} = rabbit_queue_type:discharge_txn(
                                                    QName, TxnId, Outcome, QS0),
                                   {QS, As ++ As0}
                           end, {QStates0, []}, Participants),
    State = State0#state{txn = Txn#txn{discharging = Participants},
                         queue_states = QStates},
    handle_queue_actions(Actions, State).

reply_discharge(_Reply, #state{control_link = undefined} = State) ->
    {[], State};
reply_discharge({accepted, DeliveryId}, State)
  when DeliveryId =/= undefined ->
    {[disposition(DeliveryId, #'v1_0.accepted'{})], State};
reply_discharge({rejected, DeliveryId, Error}, State)
  when DeliveryId =/= undefined ->
    control_link_error(DeliveryId, Error, State);
reply_discharge(_, State) ->
    {[], State}.

%% Drops the transaction and handles the declare that we held back.
finish_txn(#state{txn = #txn{timer = Timer}} = State0) ->
    ok = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    _ = erase(?TXN_COMMIT_ATTEMPTED),
    State = State0#state{txn = undefined},
    case State of
        #state{control_link = Link = #control_link{held_declare = {DeliveryId, Xid}}} ->
            handle_declare(DeliveryId, Xid,
                           State#state{control_link = Link#control_link{held_declare = undefined}});
        _ ->
            {[], State}
    end.

control_link_error(DeliveryId, Error,
                   #state{control_link = #control_link{rejected_outcome = true}} = State) ->
    {[disposition(DeliveryId, #'v1_0.rejected'{error = Error})], State};
control_link_error(_DeliveryId, Error, State) ->
    detach_control_link(Error, State).

detach_control_link(Error, #state{control_link = #control_link{handle = Handle}} = State0) ->
    ?LOG_WARNING("Detaching control link handle ~b due to error: ~tp",
                 [Handle, Error]),
    {Frames, State} = remove_control_link(State0),
    Detach = #'v1_0.detach'{handle = ?UINT(Handle),
                            closed = true,
                            error = Error},
    {Frames ++ [Detach], State}.

remove_control_link(#state{xa_completions = Completions} = State) ->
    %% As for a discharge, the outcome of a completion is not sent on a
    %% control link attached later.
    remove_control_link_txn(
      State#state{xa_completions = maps:map(fun(_, C) ->
                                                    C#xa_completion{delivery_id = undefined}
                                            end, Completions)}).

%% "If the control link is closed while there exist non-discharged
%% transactions it created, then all such transactions are immediately
%% rolled back" [4.1]
remove_control_link_txn(#state{txn = #txn{status = Status,
                                          discharged = false}} = State0)
  when Status =:= open orelse
       Status =:= rollback_only ->
    State1 = State0#state{control_link = undefined},
    abort_txn(none, State1);
remove_control_link_txn(#state{txn = #txn{} = Txn} = State) ->
    %% A discharged transaction finishes as if the control link was still
    %% attached. Its outcome is not sent, because a control link attached
    %% later did not send the discharge.
    {[], State#state{control_link = undefined,
                     txn = Txn#txn{discharge_id = undefined}}};
remove_control_link_txn(State) ->
    {[], State#state{control_link = undefined}}.

txn_error(Condition, Format, Args) ->
    Description = unicode:characters_to_binary(lists:flatten(io_lib:format(Format, Args))),
    #'v1_0.error'{condition = Condition,
                  description = {utf8, Description}}.

txn_rollback_only(Reason, #state{txn = #txn{status = Status} = Txn} = State)
  when Status =:= open orelse
       Status =:= committing orelse
       Status =:= preparing orelse
       Status =:= preparing_queues ->
    State#state{txn = Txn#txn{status = rollback_only,
                              rollback_reason = Reason}};
txn_rollback_only(_Reason, State) ->
    State.

handle_txn_timeout(TxnId, #state{txn = #txn{id = TxnId,
                                            status = Status}} = State)
  when Status =:= open orelse
       Status =:= committing orelse
       Status =:= preparing orelse
       Status =:= preparing_queues ->
    Error = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_TIMEOUT,
                      "transaction timed out after ~b ms",
                      [rabbit_txn_coordinator:timeout()]),
    {[], txn_rollback_only(Error, State)};
handle_txn_timeout(_TxnId, State) ->
    {[], State}.

handle_txn_apply_timeout(TxnId, #state{txn = #txn{id = TxnId,
                                                  status = committed,
                                                  discharge_id = DeliveryId,
                                                  discharging = Discharging,
                                                  forget = Forget},
                                       xa_completions = Completions} = State0) ->
    %% The commit is decided. A queue applies it before any work of the next
    %% transaction, which can therefore start.
    ?LOG_WARNING("Accepting discharge of committed transaction although ~b "
                 "participant(s) have not applied the commit within ~b ms: ~ts",
                 [map_size(Discharging), txn_apply_timeout(),
                  lists:join(", ", [rabbit_misc:rs(QName) || QName <- maps:keys(Discharging)])]),
    Timer = erlang:send_after(txn_apply_timeout(), self(), {xa_apply_timeout, TxnId}),
    Completion = #xa_completion{outcome = commit,
                                discharging = Discharging,
                                forget = Forget,
                                timer = Timer},
    State1 = State0#state{xa_completions = Completions#{TxnId => Completion}},
    {Frames0, State2} = reply_discharge({accepted, DeliveryId}, State1),
    Frames1 = settle_retired(State2),
    {Frames, State} = finish_txn(State2),
    {Frames0 ++ Frames1 ++ Frames, State};
handle_txn_apply_timeout(TxnId, #state{txn = #txn{id = TxnId,
                                                  status = aborting,
                                                  discharging = Discharging}} = State) ->
    ?LOG_WARNING("Finishing aborted transaction although ~b participant(s) "
                 "have not applied the abort within ~b ms",
                 [map_size(Discharging), txn_apply_timeout()]),
    finish_txn(State);
handle_txn_apply_timeout(_TxnId, State) ->
    {[], State}.

txn_counter(Counter) ->
    rabbit_global_counters:increase_protocol_counter(?PROTOCOL, Counter, 1).

%% A disposition for a retired delivery is ignored until the outcome of the
%% transaction is decided, but we remember that the client settled it.
txn_client_settled(First, Last, true, #state{txn = #txn{retired = Retired0} = Txn} = State)
  when map_size(Retired0) > 0 ->
    Retired = maps:map(fun(DeliveryId, {Unsettled, false, Outcome} = V) ->
                               case serial_number:in_range(DeliveryId, First, Last) of
                                   true -> {Unsettled, true, Outcome};
                                   false -> V
                               end;
                          (_DeliveryId, V) ->
                               V
                       end, Retired0),
    State#state{txn = Txn#txn{retired = Retired}};
txn_client_settled(_First, _Last, _ClientSettled, State) ->
    State.

is_small_range(First, Last, MaxSize) ->
    case range_size(First, Last) of
        undefined -> false;
        Size -> Size =< MaxSize
    end.

take_unsettled(First, Last, UnsettledMap0) ->
    case is_small_range(First, Last, map_size(UnsettledMap0)) of
        true ->
            %% It is cheaper to iterate over the range of delivery IDs.
            serial_number:foldl(
              fun(DeliveryId, {Acc, Map} = Acc0) ->
                      case maps:take(DeliveryId, Map) of
                          {Unsettled, Map1} ->
                              {[{DeliveryId, Unsettled} | Acc], Map1};
                          error ->
                              Acc0
                      end
              end, {[], UnsettledMap0}, First, Last);
        false ->
            %% Ordered like the range above, so that the queue applies the
            %% settlements in delivery order.
            Iter = maps:iterator(UnsettledMap0,
                                 fun(D1, D2) -> compare(D1, D2) =/= greater end),
            maps:fold(
              fun(DeliveryId, Unsettled, {Acc, Map} = Acc0) ->
                      case serial_number:in_range(DeliveryId, First, Last) of
                          true ->
                              {[{DeliveryId, Unsettled} | Acc], maps:remove(DeliveryId, Map)};
                          false ->
                              Acc0
                      end
              end, {[], UnsettledMap0}, Iter)
    end.

txn_retire(#'v1_0.transactional_state'{txn_id = {binary, TxnId},
                                       outcome = Outcome},
           Deliveries, ClientSettled,
           #state{txn = #txn{id = TxnId,
                             status = Status,
                             discharged = false,
                             retired = Retired0} = Txn} = State0)
  when Status =:= open orelse
       Status =:= rollback_only ->
    SettleOp = settle_op_from_outcome(Outcome),
    {Retired, Groups} =
    lists:foldl(
      fun({DeliveryId, #outgoing_unsettled{queue_name = QName,
                                           consumer_tag = Ctag,
                                           msg_id = MsgId} = Unsettled}, {R, G}) ->
              {R#{DeliveryId => {Unsettled, ClientSettled, Outcome}},
               maps_update_with({QName, Ctag}, fun(Ids) -> [MsgId | Ids] end, [MsgId], G)}
      end, {Retired0, #{}}, Deliveries),
    State = State0#state{txn = Txn#txn{retired = Retired}},
    maps:fold(fun({QName, Ctag}, MsgIds, S) ->
                      txn_settle(QName, Ctag, SettleOp, MsgIds, S)
              end, State, Groups);
txn_retire(_TxnState, _Deliveries, _ClientSettled, _State) ->
    %% A disposition can cover deliveries on several links,
    %% so we end the session instead of detaching a link.
    protocol_error(?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID,
                   "unknown transaction ID", []).

txn_settle(_QName, _Ctag, _SettleOp, _MsgIds,
           #state{txn = #txn{status = rollback_only}} = State) ->
    %% There is no point in storing more work for a transaction that cannot commit.
    State;
txn_settle(QName, Ctag, SettleOp, MsgIds,
           #state{txn = #txn{id = TxnId,
                             participants = Participants,
                             unconfirmed = Unconfirmed,
                             num_ops = NumOps} = Txn,
                  queue_states = QStates0} = State0) ->
    MaxOps = txn_max_operations(),
    NumOps1 = NumOps + length(MsgIds),
    case rabbit_queue_type:module(QName, QStates0) of
        {ok, Mod} ->
            case rabbit_queue_type:supports_transactions(Mod) of
                true when NumOps1 =< MaxOps ->
                    Correlation = {settle, Ctag, erlang:unique_integer()},
                    Op = {txn, TxnId, Correlation, SettleOp},
                    case rabbit_queue_type:settle(QName, Op, Ctag, MsgIds, QStates0) of
                        {ok, QStates, Actions} ->
                            Txn1 = Txn#txn{participants = Participants#{QName => ok},
                                           unconfirmed = Unconfirmed#{Correlation => QName},
                                           num_ops = NumOps1},
                            State = State0#state{txn = Txn1,
                                                 queue_states = QStates},
                            handle_queue_actions(Actions, State);
                        {protocol_error, _ErrorType, Reason, ReasonArgs} ->
                            protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                                           Reason, ReasonArgs)
                    end;
                true ->
                    txn_rollback_only(
                      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                                "transaction exceeded the maximum of ~b operations",
                                [MaxOps]),
                      State0);
                false ->
                    txn_rollback_only(
                      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                                "~ts does not support transactions",
                                [rabbit_misc:rs(QName)]),
                      State0)
            end;
        {error, not_found} ->
            txn_rollback_only(
              txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                        "~ts was deleted", [rabbit_misc:rs(QName)]),
              State0)
    end.

handle_xa_prepare(DeliveryId, TxnId,
                  #state{txn = #txn{id = TxnId,
                                    xid = Xid,
                                    status = Status,
                                    discharged = false} = Txn} = State)
  when Xid =/= undefined andalso
       (Status =:= open orelse Status =:= rollback_only) ->
    case has_incomplete_txn_transfer(TxnId, State) of
        true ->
            Error = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                              "prepared while a transactional multi-transfer "
                              "delivery is incomplete", []),
            {Frames0, State1} = abort_txn(failed, State),
            {Frames, State2} = detach_control_link(Error, State1),
            {Frames0 ++ Frames, State2};
        false ->
            Txn1 = case Status of
                       open -> Txn#txn{status = preparing};
                       rollback_only -> Txn
                   end,
            {[], State#state{txn = Txn1#txn{discharged = true,
                                            discharge_id = DeliveryId}}}
    end;
handle_xa_prepare(DeliveryId, TxnId, #state{txn = #txn{id = TxnId, xid = undefined}} = State) ->
    control_link_error(
      DeliveryId,
      txn_error(?XA_ERROR_PROTOCOL_ERROR,
                "the transaction was not declared with an xid", []),
      State);
handle_xa_prepare(DeliveryId, TxnId, #state{txn = #txn{id = TxnId}} = State) ->
    control_link_error(
      DeliveryId,
      txn_error(?XA_ERROR_PROTOCOL_ERROR,
                "the transaction has been discharged or prepared already", []),
      State);
handle_xa_prepare(DeliveryId, _TxnId, State) ->
    control_link_error(
      DeliveryId,
      txn_error(?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID,
                "unknown transaction ID", []),
      State).

prepare_participants(#state{txn = #txn{id = TxnId,
                                       participants = Participants} = Txn,
                            queue_states = QStates0} = State0) ->
    {QStates, Actions} =
    maps:fold(fun(QName, ok, {QS0, As0}) ->
                      {ok, QS, As} = rabbit_queue_type:prepare_txn(QName, TxnId, QS0),
                      {QS, As ++ As0}
              end, {QStates0, []}, Participants),
    State = State0#state{txn = Txn#txn{status = preparing_queues,
                                       discharging = Participants},
                         queue_states = QStates},
    handle_queue_actions(Actions, State).

%% Queues must prepare before recovery can find the branch and roll it back.
prepare_txn(#state{txn = #txn{id = TxnId,
                              participants = Participants,
                              discharge_id = DeliveryId}} = State0) ->
    put(?TXN_COMMIT_ATTEMPTED, TxnId),
    case prepare_record(TxnId, maps:keys(Participants), ?TXN_COMMIT_ATTEMPTS) of
        ok ->
            SettleFrames = settle_retired(State0),
            {Frames0, State1} = reply_xa_prepared(DeliveryId, State0),
            {Frames, State} = finish_txn(State1),
            {SettleFrames ++ Frames0 ++ Frames, State};
        {error, Reason} ->
            %% Recovery can complete and forget a branch before prepare is retried.
            protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                           "failed to prepare transaction: ~tp", [Reason])
    end.

prepare_record(TxnId, QNames, Attempts) ->
    case rabbit_txn_coordinator:prepare(TxnId, QNames) of
        {error, Reason} when Reason =/= unknown_id andalso
                             Reason =/= committed andalso
                             Attempts > 1 ->
            ?LOG_WARNING("Failed to prepare transaction, retrying: ~tp", [Reason]),
            prepare_record(TxnId, QNames, Attempts - 1);
        Result ->
            Result
    end.

%% Every branch is prepared, also one that did no work: the transaction manager
%% completes it later, and a standard outcome is all that a client library
%% can decode.
reply_xa_prepared(DeliveryId, State) ->
    reply_discharge({accepted, DeliveryId}, State).

xa_scope(#state{cfg = #cfg{vhost = Vhost,
                           user = #user{username = Username}}}) ->
    {Vhost, Username}.

handle_xa_complete(Outcome, DeliveryId, Xid,
                   #state{xa_completions = Completions0,
                          queue_states = QStates0} = State0) ->
    Result = case Outcome of
                 commit -> rabbit_txn_coordinator:xa_commit(xa_scope(State0), Xid);
                 abort -> rabbit_txn_coordinator:xa_rollback(xa_scope(State0), Xid)
             end,
    case Result of
        {Tag, TxnId, _Participants} when (Tag =:= ok orelse Tag =:= committed) andalso
                                         is_map_key(TxnId, Completions0) ->
            control_link_error(
              DeliveryId,
              txn_error(?XA_ERROR_PROTOCOL_ERROR,
                        "the transaction is already being completed", []),
              State0);
        {Tag, TxnId, Participants} when Tag =:= ok orelse Tag =:= committed ->
            {QStates, Actions, Discharging, NotFound} =
            lists:foldl(
              fun(QName, {QS0, As0, D, N}) ->
                      case xa_queue_state(QName, QS0) of
                          {ok, QS1} ->
                              {ok, QS, As} = rabbit_queue_type:discharge_txn(QName, TxnId, Outcome, QS1),
                              {QS, As ++ As0, D#{QName => ok}, N};
                          {error, not_found} ->
                              {QS0, As0, D, true}
                      end
              end, {QStates0, [], #{}, false}, Participants),
            Timer = erlang:send_after(txn_apply_timeout(), self(), {xa_apply_timeout, TxnId}),
            Completion = #xa_completion{delivery_id = DeliveryId,
                                        outcome = Outcome,
                                        discharging = Discharging,
                                        forget = not NotFound,
                                        timer = Timer},
            State1 = State0#state{xa_completions = Completions0#{TxnId => Completion},
                                  queue_states = QStates},
            State = handle_queue_actions(Actions, State1),
            case Outcome of
                abort ->
                    %% The outcome is decided, so we can reply straight away.
                    ok = txn_counter(?TXN_ROLLED_BACK),
                    {Frames, State2} = reply_discharge({accepted, DeliveryId}, State),
                    {Frames, State2#state{xa_completions = maps:update_with(
                                                             TxnId,
                                                             fun(C) -> C#xa_completion{delivery_id = undefined} end,
                                                             State2#state.xa_completions)}};
                commit when Tag =:= ok ->
                    ok = txn_counter(?TXN_COMMITTED),
                    {[], State};
                commit ->
                    {[], State}
            end;
        {error, Reason} ->
            control_link_error(DeliveryId, xa_error(Reason), State0)
    end.

xa_queue_state(QName, QStates) ->
    case rabbit_queue_type:module(QName, QStates) of
        {ok, _Mod} ->
            {ok, QStates};
        {error, not_found} ->
            case rabbit_amqqueue:lookup(QName) of
                {ok, Q} ->
                    {ok, rabbit_queue_type:new(Q, QStates)};
                {error, not_found} ->
                    {error, not_found}
            end
    end.

progress_xa_completions(#state{xa_completions = Completions} = State)
  when map_size(Completions) =:= 0 ->
    {[], State};
progress_xa_completions(#state{xa_completions = Completions0} = State0) ->
    case maps:filter(fun(_, #xa_completion{discharging = Discharging}) ->
                             map_size(Discharging) =:= 0
                     end, Completions0) of
        Done when map_size(Done) =:= 0 ->
            {[], State0};
        Done ->
            {Accepted, Forget} =
            maps:fold(
              fun(TxnId, #xa_completion{delivery_id = DeliveryId,
                                        outcome = Outcome,
                                        forget = Forget,
                                        timer = Timer}, {A, F}) ->
                      ok = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
                      case Outcome of
                          commit when Forget ->
                              {[DeliveryId | A], [TxnId | F]};
                          commit ->
                              {[DeliveryId | A], F};
                          abort ->
                              {A, F}
                      end
              end, {[], []}, Done),
            lists:foreach(fun(TxnId) -> ok = rabbit_txn_coordinator:forget(TxnId) end, Forget),
            State1 = State0#state{xa_completions = maps:without(maps:keys(Done), Completions0)},
            lists:foldl(fun(DeliveryId, {Fs, S}) ->
                                {Fs1, S1} = reply_discharge({accepted, DeliveryId}, S),
                                {Fs ++ Fs1, S1}
                        end, {[], State1}, Accepted)
    end.

handle_xa_apply_timeout(TxnId, #state{xa_completions = Completions} = State0) ->
    case Completions of
        #{TxnId := #xa_completion{delivery_id = DeliveryId,
                                  discharging = Discharging}} ->
            ?LOG_WARNING("Accepting completion of transaction although ~b "
                         "participant(s) have not applied the outcome within ~b ms",
                         [map_size(Discharging), txn_apply_timeout()]),
            State1 = State0#state{xa_completions = maps:remove(TxnId, Completions)},
            case DeliveryId of
                undefined -> {[], State1};
                _ -> reply_discharge({accepted, DeliveryId}, State1)
            end;
        _ ->
            {[], State0}
    end.

handle_xa_forget(DeliveryId, Xid, State) ->
    case rabbit_txn_coordinator:xa_forget(xa_scope(State), Xid) of
        ok ->
            reply_discharge({accepted, DeliveryId}, State);
        {error, Reason} ->
            control_link_error(DeliveryId, xa_error(Reason), State)
    end.

handle_xa_recover(DeliveryId, StartAfter, #state{control_link = #control_link{}} = State) ->
    case rabbit_txn_coordinator:xa_recover(xa_scope(State), StartAfter, ?XA_RECOVER_PAGE_SIZE) of
        {ok, Xids0, More0} ->
            {Xids, More} = fit_xids(Xids0, More0, State),
            %% A standard outcome carries the xids in its annotations, because a
            %% client library cannot decode a new outcome.
            Outcome = #'v1_0.modified'{
                         message_annotations =
                         {map, [{?XA_ANN_XIDS, {list, [xid_to_amqp(Xid) || Xid <- Xids]}},
                                {?XA_ANN_MORE, {boolean, More}}]}},
            {[disposition(DeliveryId, Outcome)], State};
        {error, Reason} ->
            control_link_error(DeliveryId, xa_error(Reason), State)
    end.

%% The reply must fit into a single frame. The client asks again with the last
%% Xid that it received.
fit_xids(Xids, More, #state{cfg = #cfg{outgoing_max_frame_size = unlimited}}) ->
    {Xids, More};
fit_xids(Xids, More, #state{cfg = #cfg{outgoing_max_frame_size = MaxFrameSize}}) ->
    %% The performative, the outcome and the list take up some space.
    Budget = max(0, MaxFrameSize - 256),
    {Fit, _} = lists:foldl(
                 fun(Xid, {Acc, Size0}) ->
                         Size = Size0 + xid_size(Xid),
                         case Size =< Budget orelse Acc =:= [] of
                             true -> {[Xid | Acc], Size};
                             false -> {Acc, Budget + 1}
                         end
                 end, {[], 0}, Xids),
    Page = lists:reverse(Fit),
    {Page, More orelse length(Page) < length(Xids)}.

xid_size({_FormatId, Gtrid, Bqual}) ->
    byte_size(Gtrid) + byte_size(Bqual) + 32.

xa_error(unknown_id) ->
    txn_error(?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID, "unknown xid", []);
xa_error(unauthorized) ->
    txn_error(?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS,
              "the transaction was declared by another user", []);
xa_error(heuristic_rollback) ->
    txn_error(?XA_ERROR_HEURISTIC_ROLLBACK,
              "the transaction was rolled back heuristically", []);
xa_error(heuristic_commit) ->
    txn_error(?XA_ERROR_HEURISTIC_COMMIT,
              "the transaction was committed heuristically", []);
xa_error(not_prepared) ->
    txn_error(?XA_ERROR_PROTOCOL_ERROR, "the transaction is not prepared", []);
xa_error(committed) ->
    txn_error(?XA_ERROR_PROTOCOL_ERROR, "the transaction is committed", []);
xa_error(not_heuristic) ->
    txn_error(?XA_ERROR_PROTOCOL_ERROR,
              "the transaction was not completed heuristically", []);
xa_error(Reason) ->
    txn_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR, "~tp", [Reason]).

%% The messages of an XA branch that is rolled back before it was prepared go
%% back to the queue as failed deliveries, whether or not the client settled
%% them, and we settle the deliveries for the client.
return_retired(#state{txn = #txn{retired = Retired} = Txn,
                      queue_states = QStates0} = State0)
  when map_size(Retired) > 0 ->
    Outcome = #'v1_0.modified'{delivery_failed = true},
    {Return, UnsettledIds} =
    maps:fold(
      fun(DeliveryId, {#outgoing_unsettled{consumer_tag = Ctag,
                                           queue_name = QName,
                                           msg_id = MsgId},
                       ClientSettled, _Outcome}, {R, U}) ->
              {maps_update_with({QName, Ctag}, fun(Ids) -> [MsgId | Ids] end, [MsgId], R),
               case ClientSettled of
                   false -> [DeliveryId | U];
                   true -> U
               end}
      end, {#{}, []}, Retired),
    {QStates, Actions} = settle_messages(Outcome, Return, QStates0),
    Frames = [disposition(Outcome, First, Last, ?AMQP_ROLE_SENDER, true)
              || {First, Last} <- serial_number:ranges(UnsettledIds)],
    State = State0#state{txn = Txn#txn{retired = #{}},
                         queue_states = QStates},
    {Frames, handle_queue_actions(Actions, State)};
return_retired(State) ->
    {[], State}.

%% Once the participants have applied the commit, we settle the retired
%% deliveries that the client has not settled yet.
settle_retired(#state{txn = #txn{retired = Retired},
                      queue_states = QStates}) ->
    {ByOutcome, Acked} =
    maps:fold(
      fun(DeliveryId, {#outgoing_unsettled{queue_name = QName,
                                           msg_id = MsgId},
                       ClientSettled, Outcome}, {B, A}) ->
              B1 = case ClientSettled of
                       false ->
                           maps_update_with(Outcome, fun(Ids) -> [DeliveryId | Ids] end,
                                            [DeliveryId], B);
                       true ->
                           B
                   end,
              A1 = case Outcome of
                       #'v1_0.accepted'{} ->
                           maps_update_with(QName, fun(Ids) -> [MsgId | Ids] end, [MsgId], A);
                       _ ->
                           A
                   end,
              {B1, A1}
      end, {#{}, #{}}, Retired),
    maps:foreach(fun(QName, MsgIds) ->
                         messages_acknowledged(complete, QName, QStates, MsgIds)
                 end, Acked),
    maps:fold(fun(Outcome, DeliveryIds, Frames) ->
                      [disposition(Outcome, First, Last, ?AMQP_ROLE_SENDER, true)
                       || {First, Last} <- serial_number:ranges(DeliveryIds)] ++ Frames
              end, [], ByOutcome).

%% Applies Outcome to messages that were checked out.
settle_messages(Outcome, MsgIdsByConsumer, QStates0) ->
    SettleOp = settle_op_from_outcome(Outcome),
    maps:fold(fun({QName, Ctag}, MsgIds, {QS0, Acts}) ->
                      case rabbit_queue_type:settle(QName, SettleOp, Ctag, MsgIds, QS0) of
                          {ok, QS, Acts1} ->
                              {QS, Acts ++ Acts1};
                          {protocol_error, _ErrorType, Reason, ReasonArgs} ->
                              protocol_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                                             Reason, ReasonArgs)
                      end
              end, {QStates0, []}, MsgIdsByConsumer).

%% On abort, the retired deliveries stay acquired by the client [4.4.2].
%% We apply the default outcome to the deliveries the client already
%% settled [4.4.4.2].
restore_retired(#state{txn = #txn{retired = Retired} = Txn,
                       outgoing_unsettled_map = UnsettledMap0,
                       queue_states = QStates0} = State0)
  when map_size(Retired) > 0 ->
    {UnsettledMap, Release} =
    maps:fold(
      fun(_DeliveryId, {#outgoing_unsettled{consumer_tag = Ctag,
                                            queue_name = QName,
                                            msg_id = MsgId},
                        true, _Outcome}, {U, R}) ->
              {U, maps_update_with({QName, Ctag}, fun(Ids) -> [MsgId | Ids] end,
                                   [MsgId], R)};
         (DeliveryId, {Unsettled, false, _Outcome}, {U, R}) ->
              {U#{DeliveryId => Unsettled}, R}
      end, {UnsettledMap0, #{}}, Retired),
    {QStates, Actions} = settle_messages(?DEFAULT_OUTCOME, Release, QStates0),
    State = State0#state{txn = Txn#txn{retired = #{}},
                         outgoing_unsettled_map = UnsettledMap,
                         queue_states = QStates},
    handle_queue_actions(Actions, State);
restore_retired(State) ->
    State.

%% Decides whether a transfer is delivered to its target queues.
txn_transfer(undefined, _X, _RoutedQs, _Qs, _Correlation, State) ->
    {deliver, State};
txn_transfer(_TxnId, _X, _RoutedQs, [], _Correlation, State) ->
    %% The transfer gets released, which does not affect the transaction.
    {deliver, State};
txn_transfer(_TxnId, _X, _RoutedQs, _Qs, _Correlation,
             #state{txn = #txn{status = rollback_only,
                               rollback_reason = Reason}} = State) ->
    {reject, Reason, State};
txn_transfer(_TxnId, X, RoutedQs, Qs0, Correlation,
             #state{txn = #txn{participants = Participants,
                               unconfirmed = Unconfirmed,
                               num_ops = NumOps} = Txn} = State) ->
    MaxOps = txn_max_operations(),
    case NumOps >= MaxOps of
        true ->
            Error = txn_error(?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED,
                              "transaction exceeded the maximum of ~b operations", [MaxOps]),
            Reason = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                               "transaction exceeded the maximum of ~b operations", [MaxOps]),
            {reject, Error, txn_rollback_only(Reason, State)};
        false ->
            case cannot_participate(X, RoutedQs) of
                [QName | _] ->
                    Args = [rabbit_misc:rs(QName)],
                    Error = txn_error(?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                                      "~ts does not support transactions", Args),
                    Reason = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                                       "~ts does not support transactions", Args),
                    {reject, Error, txn_rollback_only(Reason, State)};
                [] ->
                    %% A queue type that does not support transactions, and a
                    %% classic queue that does not hold work, get the message
                    %% straight away, and a rollback does not remove it. The
                    %% client cannot tell which queues an exchange routes to.
                    QNames = [amqqueue:get_name(Q)
                              || Q <- lists:map(fun rabbit_amqqueue:queue/1, Qs0),
                                 rabbit_queue_type:supports_transactions(Q)],
                    Txn1 = Txn#txn{participants = maps:merge(Participants,
                                                             maps:from_keys(QNames, ok)),
                                   unconfirmed = Unconfirmed#{Correlation => ok},
                                   num_ops = NumOps + 1},
                    {deliver, State#state{txn = Txn1}}
            end
    end.

%% A client that posts to the default exchange names every target queue.
%% `extra_bcc` queues are not checked, so that warm standby replication
%% works with transactions.
cannot_participate(#exchange{name = #resource{name = ?DEFAULT_EXCHANGE_NAME}}, RoutedQs) ->
    [amqqueue:get_name(Q) || Q <- lists:map(fun rabbit_amqqueue:queue/1, RoutedQs),
                             not rabbit_queue_type:holds_txn_work(Q)];
cannot_participate(_X, _RoutedQs) ->
    [].

transfer_txn_id(#'v1_0.transactional_state'{txn_id = {binary, TxnId}}) ->
    TxnId;
transfer_txn_id(#'v1_0.transactional_state'{}) ->
    link_error(?V_1_0_AMQP_ERROR_INVALID_FIELD,
               "transactional-state requires a txn-id", []);
transfer_txn_id(_) ->
    undefined.

validate_transfer_txn(undefined, _State) ->
    ok;
validate_transfer_txn(TxnId, #state{txn = #txn{id = TxnId,
                                               status = Status}})
  when Status =:= open orelse
       Status =:= rollback_only ->
    ok;
validate_transfer_txn(_TxnId, _State) ->
    link_error(?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID,
               "unknown transaction ID", []).

%% Handles the queue outcomes of transactional transfers.
txn_work_done([], State) ->
    State;
txn_work_done(TxnDone, State0) ->
    {DeliveryIds, State} =
    lists:foldl(
      fun({TxnId, {_HandleInt, DeliveryId} = Correlation, Settled, Outcome}, {Ids0, S0}) ->
              S = txn_transfer_done(TxnId, Correlation, Outcome, S0),
              Ids = case Settled of
                        true ->
                            Ids0;
                        false ->
                            maps_update_with({TxnId, Outcome},
                                             fun(L) -> [DeliveryId | L] end,
                                             [DeliveryId], Ids0)
                    end,
              {Ids, S}
      end, {#{}, State0}, TxnDone),
    #state{cfg = #cfg{writer_pid = Writer,
                      channel_num = ChannelNum}} = State,
    maps:foreach(fun({TxnId, Outcome}, Ids) ->
                         DeliveryState = delivery_state(txn_outcome(Outcome), TxnId),
                         send_dispositions(Ids, DeliveryState, ?AMQP_ROLE_RECEIVER,
                                           true, Writer, ChannelNum),
                         case Outcome of
                             accepted ->
                                 rabbit_global_counters:messages_confirmed(
                                   ?PROTOCOL, length(Ids));
                             _ ->
                                 ok
                         end
                 end, DeliveryIds),
    State.

txn_outcome(accepted) ->
    #'v1_0.accepted'{};
txn_outcome(released) ->
    #'v1_0.released'{};
txn_outcome({rejected, QNameBin, Reason}) ->
    rejected(QNameBin, Reason).

txn_transfer_done(TxnId, Correlation, Outcome,
                  #state{txn = #txn{id = TxnId}} = State0) ->
    State = txn_work_confirmed([Correlation], State0),
    case Outcome of
        {rejected, QNameBin, Reason} ->
            %% Other target queues might have stored the message.
            txn_rollback_only(
              txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                        "queue '~ts' rejected a transactional message: ~ts",
                        [QNameBin, Reason]),
              State);
        _ ->
            State
    end;
txn_transfer_done(_, _, _, State) ->
    %% The transaction has finished.
    State.

txn_work_confirmed(Correlations, #state{txn = #txn{unconfirmed = Unconfirmed} = Txn} = State) ->
    State#state{txn = Txn#txn{unconfirmed = maps:without(Correlations, Unconfirmed)}};
txn_work_confirmed(_Correlations, State) ->
    State.

%% "If the resource can no longer apply the outcome that it originally indicated
%% would be the result of a successful discharge then it MUST NOT allow the
%% successful discharge of the associated transaction." [4.4.4.1]
txn_participant_deleted(QName, #state{xa_completions = Completions} = State0)
  when map_size(Completions) > 0 ->
    State = State0#state{xa_completions =
                             maps:map(fun(_, #xa_completion{discharging = D} = C) ->
                                              C#xa_completion{discharging = maps:remove(QName, D)}
                                      end, Completions)},
    txn_participant_deleted0(QName, State);
txn_participant_deleted(QName, State) ->
    txn_participant_deleted0(QName, State).

%% The work of a deleted queue goes with it, as its messages do, see section
%% 7.4 of the design. The transaction commits at the other participants.
txn_participant_deleted0(QName, #state{txn = #txn{status = Status,
                                                  participants = Participants,
                                                  unconfirmed = Unconfirmed} = Txn} = State)
  when (Status =:= open orelse Status =:= committing orelse
        Status =:= preparing orelse Status =:= preparing_queues) andalso
       is_map_key(QName, Participants) ->
    State#state{txn = Txn#txn{participants = maps:remove(QName, Participants),
                              discharging = maps:remove(QName, Txn#txn.discharging),
                              unconfirmed = maps:filter(fun(_, Q) -> Q =/= QName end,
                                                        Unconfirmed)}};
txn_participant_deleted0(QName, #state{txn = #txn{id = TxnId}} = State) ->
    %% A deleted queue has nothing left to apply.
    txn_participant_applied(QName, TxnId, State);
txn_participant_deleted0(_QName, State) ->
    State.

%% A classic queue holds the work of a transaction in memory, which it loses
%% when its process goes down. The process can also be alive on a node that we
%% are disconnected from, so we do not forget a committed record.
txn_participant_down(QName, #state{xa_completions = Completions} = State0) ->
    State = State0#state{xa_completions =
                             maps:map(fun(_, #xa_completion{discharging = #{QName := _} = D} = C) ->
                                              C#xa_completion{discharging = maps:remove(QName, D),
                                                              forget = false};
                                         (_, C) ->
                                              C
                                      end, Completions)},
    txn_participant_down0(QName, State).

txn_participant_down0(QName, #state{txn = #txn{status = Status,
                                               participants = Participants} = Txn} = State)
  when (Status =:= open orelse Status =:= rollback_only orelse
        Status =:= committing orelse Status =:= preparing orelse
        Status =:= preparing_queues) andalso
       is_map_key(QName, Participants) ->
    txn_rollback_only(
      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                "~ts is down", [rabbit_misc:rs(QName)]),
      State#state{txn = Txn#txn{participants = maps:remove(QName, Participants)}});
txn_participant_down0(QName, #state{txn = #txn{status = committed,
                                               discharging = Discharging} = Txn} = State)
  when is_map_key(QName, Discharging) ->
    State#state{txn = Txn#txn{discharging = maps:remove(QName, Discharging),
                              forget = false}};
txn_participant_down0(QName, #state{txn = #txn{id = TxnId}} = State) ->
    txn_participant_applied(QName, TxnId, State);
txn_participant_down0(_QName, State) ->
    State.

txn_prepare_failed(QName, TxnId, Desc,
                   #state{txn = #txn{status = preparing_queues,
                                     id = TxnId,
                                     discharging = Discharging}} = State)
  when is_map_key(QName, Discharging) ->
    Error = txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                      "~ts ~ts", [rabbit_misc:rs(QName), Desc]),
    txn_rollback_only(Error, State);
txn_prepare_failed(_QName, _TxnId, _Desc, State) ->
    State.

txn_participant_discharged(QName, TxnId, #state{xa_completions = Completions} = State)
  when is_map_key(TxnId, Completions) ->
    #{TxnId := #xa_completion{discharging = Discharging} = Completion} = Completions,
    State#state{xa_completions = Completions#{TxnId := Completion#xa_completion{
                                                         discharging = maps:remove(QName, Discharging)}}};
txn_participant_discharged(QName, TxnId, State) ->
    txn_participant_applied(QName, TxnId, State).

txn_participant_applied(QName, TxnId, #state{txn = #txn{id = TxnId,
                                                         discharging = Discharging} = Txn} = State) ->
    State#state{txn = Txn#txn{discharging = maps:remove(QName, Discharging)}};
txn_participant_applied(_QName, _TxnId, State) ->
    State.

%% The link was detached because of an error in the transfer. A transaction
%% must not commit without a transfer that we did not deliver.
txn_transfer_failed(#'v1_0.transfer'{state = DeliveryState},
                    #incoming_link{multi_transfer_msg = Multi} = Link,
                    #state{txn = #txn{id = TxnId,
                                      status = open}} = State0) ->
    State = txn_incoming_link_removed(Link, State0),
    case Multi of
        #multi_transfer_msg{txn_id = TxnId} ->
            txn_transfer_failed(State);
        _ ->
            case DeliveryState of
                #'v1_0.transactional_state'{txn_id = {binary, TxnId}} ->
                    txn_transfer_failed(State);
                _ ->
                    State
            end
    end;
txn_transfer_failed(_Transfer, Link, State) ->
    txn_incoming_link_removed(Link, State).

txn_transfer_failed(State) ->
    txn_rollback_only(
      txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                "a transactional transfer failed", []),
      State).

%% We can no longer send the outcomes of the transactional transfers on
%% this link, and we no longer learn whether all target queues stored them.
txn_incoming_link_removed(#incoming_link{incoming_unconfirmed_map = U},
                          #state{txn = #txn{id = TxnId}} = State) ->
    case lists:any(fun({_, _, _, Id}) -> Id =:= TxnId end, maps:values(U)) of
        true ->
            txn_rollback_only(
              txn_error(?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                        "link detached before all its transactional transfers "
                        "were confirmed", []),
              State);
        false ->
            State
    end;
txn_incoming_link_removed(_, State) ->
    State.

%% The queue decides what happens to the messages of a removed consumer, so
%% we forget the retired deliveries of removed links. Otherwise, a link
%% attached later with the same handle would get their outcomes.
txn_outgoing_link_removed(#state{txn = #txn{retired = Retired0} = Txn,
                                 outgoing_links = OutgoingLinks} = State)
  when map_size(Retired0) > 0 ->
    Retired = maps:filter(fun(_DeliveryId, {#outgoing_unsettled{consumer_tag = Ctag}, _, _}) ->
                                  is_map_key(ctag_to_handle(Ctag), OutgoingLinks)
                          end, Retired0),
    State#state{txn = Txn#txn{retired = Retired}};
txn_outgoing_link_removed(State) ->
    State.

txn_max_operations() ->
    application:get_env(rabbit, amqp_transaction_max_operations,
                        ?DEFAULT_TXN_MAX_OPERATIONS).

txn_apply_timeout() ->
    application:get_env(rabbit, amqp_transaction_apply_timeout,
                        ?DEFAULT_TXN_APPLY_TIMEOUT).

%% Aborts on a best-effort basis. If we die without doing so, the coordinator
%% learns via its monitor, and the participants resolve the transaction.
%% A transaction that might have committed is never aborted here.
abort_txn_on_terminate(#state{txn = #txn{id = TxnId,
                                         status = Status,
                                         participants = Participants},
                              queue_states = QStates})
  when Status =:= open orelse
       Status =:= rollback_only ->
    case get(?TXN_COMMIT_ATTEMPTED) of
        TxnId ->
            ok;
        _ ->
            ok = rabbit_txn_coordinator:forget(TxnId),
            ok = txn_counter(?TXN_ROLLED_BACK),
            _ = maps:fold(fun(QName, ok, QS0) ->
                                  try rabbit_queue_type:discharge_txn(QName, TxnId, abort, QS0) of
                                      {ok, QS, _Actions} -> QS
                                  catch _:_ -> QS0
                                  end
                          end, QStates, Participants),
            ok
    end;
abort_txn_on_terminate(_) ->
    ok.

incoming_link_transfer(
  #'v1_0.transfer'{more = true,
                   %% "The delivery-id MUST be supplied on the first transfer of a multi-transfer delivery."
                   delivery_id = ?UINT(DeliveryId),
                   settled = Settled,
                   state = DeliveryState},
  MsgPart,
  Link0 = #incoming_link{multi_transfer_msg = undefined},
  State) ->
    %% This is the first transfer of a multi-transfer message.
    TxnId = transfer_txn_id(DeliveryState),
    ok = validate_transfer_txn(TxnId, State),
    Link = Link0#incoming_link{
             multi_transfer_msg = #multi_transfer_msg{
                                     payload_fragments_rev = [MsgPart],
                                     payload_size = byte_size(MsgPart),
                                     delivery_id = DeliveryId,
                                     %% "If not set on the first (or only) transfer for a (multi-transfer)
                                     %% delivery, then the settled flag MUST be interpreted as being false."
                                     settled = default(Settled, false),
                                     txn_id = TxnId}},
    {ok, [], Link, State};
incoming_link_transfer(
  #'v1_0.transfer'{more = true,
                   delivery_id = DeliveryId,
                   settled = Settled},
  MsgPart,
  Link0 = #incoming_link{
             max_message_size = MaxMessageSize,
             multi_transfer_msg = Multi = #multi_transfer_msg{
                                             payload_fragments_rev = PFR0,
                                             payload_size = PayloadSize0,
                                             delivery_id = FirstDeliveryId,
                                             settled = FirstSettled}},
  State) ->
    %% This is a continuation transfer with even more transfers to come.
    validate_multi_transfer_delivery_id(DeliveryId, FirstDeliveryId),
    validate_multi_transfer_settled(Settled, FirstSettled),
    PayloadSize = PayloadSize0 + byte_size(MsgPart),
    validate_message_size(PayloadSize, MaxMessageSize),
    PFR = case MsgPart of
              <<>> -> PFR0;
              _ -> [MsgPart | PFR0]
          end,
    Link = Link0#incoming_link{multi_transfer_msg = Multi#multi_transfer_msg{
                                                      payload_fragments_rev = PFR,
                                                      payload_size = PayloadSize}},
    {ok, [], Link, State};
incoming_link_transfer(
  #'v1_0.transfer'{handle = ?UINT(HandleInt)},
  _,
  #incoming_link{credit = Credit} = Link,
  _)
  when Credit =< 0 ->
    Detach = detach(HandleInt, Link, ?V_1_0_LINK_ERROR_TRANSFER_LIMIT_EXCEEDED),
    {error, [Detach]};
incoming_link_transfer(
  #'v1_0.transfer'{delivery_id = MaybeDeliveryId,
                   delivery_tag = DeliveryTag,
                   settled = MaybeSettled,
                   rcv_settle_mode = RcvSettleMode,
                   state = DeliveryState,
                   handle = Handle = ?UINT(HandleInt)},
  MsgPart,
  #incoming_link{snd_settle_mode = SndSettleMode,
                 exchange = LinkExchange,
                 routing_key = LinkRKey,
                 max_message_size = MaxMessageSize,
                 delivery_count = DeliveryCount0,
                 incoming_unconfirmed_map = U0,
                 credit = Credit0,
                 multi_transfer_msg = MultiTransfer
                } = Link0,
  State0 = #state{queue_states = QStates0,
                  permission_cache = PermCache0,
                  topic_permission_cache = TopicPermCache0,
                  cfg = #cfg{container_id = ContainerId,
                             user = User = #user{username = Username},
                             vhost = Vhost,
                             trace_state = Trace,
                             conn_name = ConnName,
                             channel_num = ChannelNum,
                             max_link_credit = MaxLinkCredit,
                             msg_interceptor_ctx = MsgIcptCtx,
                             is_jms = IsJms}}) ->

    {PayloadBin, DeliveryId, Settled, TxnId} =
    case MultiTransfer of
        undefined ->
            ?UINT(DeliveryId0) = MaybeDeliveryId,
            {MsgPart, DeliveryId0, default(MaybeSettled, false),
             transfer_txn_id(DeliveryState)};
        #multi_transfer_msg{payload_fragments_rev = PFR,
                            delivery_id = FirstDeliveryId,
                            settled = FirstSettled,
                            txn_id = FirstTxnId} ->
            MsgBin0 = list_to_binary(lists:reverse([MsgPart | PFR])),
            ok = validate_multi_transfer_delivery_id(MaybeDeliveryId, FirstDeliveryId),
            ok = validate_multi_transfer_settled(MaybeSettled, FirstSettled),
            TxnId0 = case FirstTxnId of
                         undefined -> transfer_txn_id(DeliveryState);
                         _ -> FirstTxnId
                     end,
            {MsgBin0, FirstDeliveryId, FirstSettled, TxnId0}
    end,
    ok = validate_transfer_txn(TxnId, State0),
    validate_transfer_snd_settle_mode(SndSettleMode, Settled),
    validate_transfer_rcv_settle_mode(RcvSettleMode, Settled),
    PayloadSize = iolist_size(PayloadBin),
    validate_message_size(PayloadSize, MaxMessageSize),
    rabbit_msg_size_metrics:observe(?PROTOCOL, PayloadSize),
    messages_received(Settled),
    Mc0 = try mc:init(mc_amqp, PayloadBin, #{})
          catch throw:Reason0 ->
                    link_error(?V_1_0_AMQP_ERROR_DECODE_ERROR,
                               "failed to parse message: ~tP", [Reason0, ?FORMAT_DEPTH_LIMIT])
          end,
    case lookup_target(LinkExchange, LinkRKey, Mc0, Vhost, User, IsJms, PermCache0) of
        {ok, X, RoutingKeys, Mc1, PermCache} ->
            check_user_id(Mc1, User),
            TopicPermCache = check_write_permitted_on_topics(
                               X, User, RoutingKeys, TopicPermCache0),
            Mc = rabbit_msg_interceptor:intercept_incoming(Mc1, MsgIcptCtx),
            QNames0 = rabbit_exchange:route(X, Mc, #{return_binding_keys => true}),
            QNames = drop_jms_local(IsJms, ContainerId, QNames0),
            rabbit_trace:tap_in(Mc, QNames, ConnName, ChannelNum, Username, Trace),
            Qs0 = rabbit_db_queue:get_targets(QNames),
            Qs = rabbit_amqqueue:prepend_extra_bcc(Qs0),
            Correlation = {HandleInt, DeliveryId},
            case txn_transfer(TxnId, X, Qs0, Qs, Correlation, State0) of
                {deliver, State2} ->
                    Opts0 = #{correlation => Correlation,
                              report_deleted_queues => true},
                    Opts = case TxnId of
                               undefined -> Opts0;
                               _ -> Opts0#{txn_id => TxnId}
                           end,
                    case rabbit_queue_type:deliver(Qs, Mc, Opts, QStates0) of
                        {ok, QStates, Actions} ->
                            State3 = State2#state{queue_states = QStates,
                                                  permission_cache = PermCache,
                                                  topic_permission_cache = TopicPermCache},
                            %% Confirms must be registered before processing actions
                            %% because actions may contain rejections of publishes.
                            {U, Reply0} = process_routing_confirm(
                                            Qs, Settled, DeliveryId, TxnId, U0),
                            State = handle_queue_actions(Actions, State3),
                            DeliveryCount = add(DeliveryCount0, 1),
                            Credit1 = Credit0 - 1,
                            {Credit, Reply1} = maybe_grant_link_credit(
                                                 Credit1, MaxLinkCredit,
                                                 DeliveryCount, map_size(U), Handle),
                            Reply = Reply0 ++ Reply1,
                            Link = Link0#incoming_link{
                                     delivery_count = DeliveryCount,
                                     credit = Credit,
                                     incoming_unconfirmed_map = U,
                                     multi_transfer_msg = undefined},
                            {ok, Reply, Link, State};
                        {error, Reason} ->
                            link_error(
                              ?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                              "failed to deliver message (delivery-tag=~P, delivery-id=~p): ~tP",
                              [DeliveryTag, ?FORMAT_DEPTH_LIMIT, DeliveryId, Reason, ?FORMAT_DEPTH_LIMIT])
                    end;
                {reject, Error, State1} ->
                    State = State1#state{permission_cache = PermCache,
                                         topic_permission_cache = TopicPermCache},
                    Reply0 = case Settled of
                                 true ->
                                     [];
                                 false ->
                                     [disposition(DeliveryId,
                                                  delivery_state(#'v1_0.rejected'{error = Error},
                                                                 TxnId))]
                             end,
                    DeliveryCount = add(DeliveryCount0, 1),
                    Credit1 = Credit0 - 1,
                    {Credit, Reply1} = maybe_grant_link_credit(
                                         Credit1, MaxLinkCredit,
                                         DeliveryCount, map_size(U0), Handle),
                    Link = Link0#incoming_link{
                             delivery_count = DeliveryCount,
                             credit = Credit,
                             multi_transfer_msg = undefined},
                    {ok, Reply0 ++ Reply1, Link, State}
            end;
        {error, {anonymous_terminus, false}, #'v1_0.error'{} = Err} ->
            Disposition = case Settled of
                              true -> [];
                              false -> [disposition(DeliveryId,
                                                    delivery_state(#'v1_0.released'{}, TxnId))]
                          end,
            Detach = [detach(HandleInt, Link0, Err)],
            {error, Disposition ++ Detach};
        {error, {anonymous_terminus, true}, #'v1_0.error'{} = Err} ->
            %% https://docs.oasis-open.org/amqp/anonterm/v1.0/cs01/anonterm-v1.0-cs01.html#doc-routingerrors
            case Settled of
                true ->
                    Info = {map, [{{symbol, <<"delivery-tag">>}, DeliveryTag}]},
                    Err1 = Err#'v1_0.error'{info = Info},
                    Detach = detach(HandleInt, Link0, Err1),
                    {error, [Detach]};
                false ->
                    Disposition = disposition(DeliveryId,
                                              delivery_state(#'v1_0.rejected'{error = Err}, TxnId)),
                    DeliveryCount = add(DeliveryCount0, 1),
                    Credit1 = Credit0 - 1,
                    {Credit, Reply0} = maybe_grant_link_credit(
                                         Credit1, MaxLinkCredit,
                                         DeliveryCount, map_size(U0), Handle),
                    Reply = [Disposition | Reply0],
                    Link = Link0#incoming_link{
                             delivery_count = DeliveryCount,
                             credit = Credit,
                             multi_transfer_msg = undefined},
                    {ok, Reply, Link, State0}
            end
    end.

drop_jms_local(false, _, QNames) ->
    QNames;
drop_jms_local(true, ContainerId, QNames) ->
    case jms_topic(drop_local, [QNames, ContainerId]) of
        {error, not_implemented} -> QNames;
        QNames1 -> QNames1
    end.

lookup_target(#exchange{} = X, LinkRKey, Mc, _, _, _, PermCache) ->
    lookup_routing_key(X, LinkRKey, Mc, false, PermCache);
lookup_target(#resource{} = XName, LinkRKey, Mc, _, _, _, PermCache) ->
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            lookup_routing_key(X, LinkRKey, Mc, false, PermCache);
        {error, not_found} ->
            {error, {anonymous_terminus, false}, error_not_found(XName)}
    end;
lookup_target(to, to, Mc, Vhost, User, IsJms, PermCache) ->
    case mc:property(to, Mc) of
        {utf8, String} ->
            case jms_topic_exchange(IsJms, Mc, Vhost) of
                false ->
                    case parse_target_v2_string(String) of
                        {ok, XNameBin, RKey, _} ->
                            XName = exchange_resource(Vhost, XNameBin),
                            lookup_anonymous_target(XName, RKey, Mc, User, PermCache);
                        {error, bad_address} ->
                            {error, {anonymous_terminus, true},
                             #'v1_0.error'{
                                condition = ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                                description = {utf8, <<"bad 'to' address string: ", String/binary>>}}}
                    end;
                {error, not_implemented} ->
                    {error, {anonymous_terminus, true},
                     #'v1_0.error'{
                        condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                        description = {utf8, <<"unidentified JMS message producer "
                                               "requires rabbitmq_jms plugin">>}}};
                XName ->
                    lookup_anonymous_target(XName, String, Mc, User, PermCache)
            end;
        undefined ->
            {error, {anonymous_terminus, true},
             #'v1_0.error'{
                condition = ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                description = {utf8, <<"anonymous terminus requires 'to' address to be set">>}}}
    end.

jms_topic_exchange(false, _, _) ->
    false;
jms_topic_exchange(true, Mc, Vhost) ->
    case mc:x_header(<<"x-opt-jms-dest">>, Mc) of
        {byte, Val} when Val =:= 1 orelse %% JMS Topic
                         Val =:= 3 -> %% JMS TemporaryTopic
            jms_topic(get_exchange_name, [Vhost]);
        _ ->
            false
    end.

lookup_anonymous_target(XName, RKey, Mc, User, PermCache0) ->
    PermCache = check_resource_access(XName, write, User, PermCache0),
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            check_internal_exchange(X),
            lookup_routing_key(X, RKey, Mc, true, PermCache);
        {error, not_found} ->
            {error, {anonymous_terminus, true}, error_not_found(XName)}
    end.

lookup_routing_key(X = #exchange{name = #resource{name = XNameBin}},
                   RKey, Mc0, AnonTerm, PermCache) ->
    Mc1 = mc:set_annotation(?ANN_EXCHANGE, XNameBin, Mc0),
    case mc:x_header(<<"x-cc">>, Mc0) of
        undefined ->
            RKeys = [RKey],
            Mc = mc:set_annotation(?ANN_ROUTING_KEYS, RKeys, Mc1),
            {ok, X, RKeys, Mc, PermCache};
        {list, CCs0} when length(CCs0) > ?MAX_ROUTING_HEADER_ENTRIES ->
            {error, {anonymous_terminus, AnonTerm}, too_many_x_cc(length(CCs0))};
        {list, CCs0} = L ->
            try lists:map(fun({utf8, CC}) -> CC end, CCs0) of
                CCs ->
                    RKeys = [RKey | CCs],
                    Mc = mc:set_annotation(?ANN_ROUTING_KEYS, RKeys, Mc1),
                    {ok, X, RKeys, Mc, PermCache}
            catch error:function_clause ->
                      {error, {anonymous_terminus, AnonTerm}, bad_x_cc(L)}
            end;
        BadValue ->
            {error, {anonymous_terminus, AnonTerm}, bad_x_cc(BadValue)}
    end.

bad_x_cc(Value) ->
    Desc = unicode:characters_to_binary(
             lists:flatten(
               io_lib:format(
                 "bad value for 'x-cc' message-annotation: ~tP", [Value, ?FORMAT_DEPTH_LIMIT]))),
    #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                  description = {utf8, Desc}}.

too_many_x_cc(Len) ->
    Desc = unicode:characters_to_binary(
             io_lib:format("'x-cc' message-annotation has ~b entries, the limit is ~b",
                           [Len, ?MAX_ROUTING_HEADER_ENTRIES])),
    #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                  description = {utf8, Desc}}.

process_routing_confirm([], _SenderSettles = true, _, _, U) ->
    rabbit_global_counters:messages_unroutable_dropped(?PROTOCOL, 1),
    {U, []};
process_routing_confirm([], _SenderSettles = false, DeliveryId, TxnId, U) ->
    rabbit_global_counters:messages_unroutable_returned(?PROTOCOL, 1),
    Disposition = disposition(DeliveryId, delivery_state(#'v1_0.released'{}, TxnId)),
    {U, [Disposition]};
process_routing_confirm([_|_] = Qs, SenderSettles, DeliveryId, TxnId, U0) ->
    false = maps:is_key(DeliveryId, U0),
    QNames = rabbit_amqqueue:queue_names(Qs),
    Map = maps:from_keys(QNames, ok),
    U = U0#{DeliveryId => {Map, SenderSettles, false, TxnId}},
    rabbit_global_counters:messages_routed(?PROTOCOL, map_size(Map)),
    {U, []}.

disposition(DeliveryId, DeliveryState) ->
    #'v1_0.disposition'{role = ?AMQP_ROLE_RECEIVER,
                        first = ?UINT(DeliveryId),
                        settled = true,
                        state = DeliveryState}.

delivery_state(Outcome, undefined) ->
    Outcome;
delivery_state(Outcome, TxnId) ->
    #'v1_0.transactional_state'{txn_id = {binary, TxnId},
                                outcome = Outcome}.

rejected(QNameBin, maxlen) ->
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED,
                  description = {utf8, <<"queue '", QNameBin/binary, "' exceeded maximum length">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"maxlen">>}}]}}};
rejected(QNameBin, msg_property_limit) ->
    %% Some configured message header/property limit was exceeded.
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED,
                  description = {utf8, <<"message property limit exceeded for queue '",
                                         QNameBin/binary, "'">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"property-limit-exceeded">>}}]}}};
rejected(QNameBin, down) ->
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED,
                  description = {utf8, <<"queue '", QNameBin/binary, "' is unavailable">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"unavailable">>}}]}}};
rejected(QNameBin, txn_conflict) ->
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_AMQP_ERROR_ILLEGAL_STATE,
                  description = {utf8, <<"queue '", QNameBin/binary,
                                         "' holds work of another transaction of this session">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"transaction-conflict">>}}]}}};
rejected(QNameBin, not_checked_out) ->
    %% The queue rejects all further work of a transaction once it could not
    %% record one of its settlements.
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                  description = {utf8, <<"queue '", QNameBin/binary,
                                         "' cannot apply a settlement of this transaction "
                                         "because the message is no longer acquired">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"not-acquired">>}}]}}};
rejected(QNameBin, txn_not_supported) ->
    #'v1_0.rejected'{
       error = #'v1_0.error'{
                  condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                  description = {utf8, <<"queue '", QNameBin/binary,
                                         "' does not support transactions until all its "
                                         "members have been upgraded">>},
                  info = {map,
                          [{{symbol, <<"queue">>}, {utf8, QNameBin}},
                           {{symbol, <<"reason">>}, {symbol, <<"transactions-not-supported">>}}]}}}.

maybe_grant_link_credit(Credit, MaxLinkCredit, DeliveryCount, NumUnconfirmed, Handle) ->
    case grant_link_credit(Credit, MaxLinkCredit, NumUnconfirmed) of
        true ->
            {MaxLinkCredit, [flow(Handle, DeliveryCount, MaxLinkCredit)]};
        false ->
            {Credit, []}
    end.

maybe_grant_link_credit(
  MaxLinkCredit,
  HandleInt,
  Link = #incoming_link{credit = Credit,
                        incoming_unconfirmed_map = U,
                        delivery_count = DeliveryCount},
  AccMap) ->
    case grant_link_credit(Credit, MaxLinkCredit, map_size(U)) of
        true ->
            {Link#incoming_link{credit = MaxLinkCredit},
             AccMap#{HandleInt => DeliveryCount}};
        false ->
            {Link, AccMap}
    end.

grant_link_credit(Credit, MaxLinkCredit, NumUnconfirmed) ->
    Credit =< MaxLinkCredit div 2 andalso
    NumUnconfirmed < MaxLinkCredit.

maybe_grant_mgmt_link_credit(#management_link_pair{incoming_half = Handle,
                                                   pending_responses = 0},
                             #state{incoming_management_links = Links,
                                    outgoing_pending = Pending} = State) ->
    case Links of
        #{Handle := #management_link{delivery_count = DeliveryCount,
                                     credit = Credit} = Link0}
          when Credit =< ?MAX_MANAGEMENT_LINK_CREDIT div 2 ->
            Link = Link0#management_link{credit = ?MAX_MANAGEMENT_LINK_CREDIT},
            Flow = flow(?UINT(Handle), DeliveryCount, ?MAX_MANAGEMENT_LINK_CREDIT),
            State#state{incoming_management_links = maps:update(Handle, Link, Links),
                        %% At the front so that the FLOW is not stuck behind blocked deliveries.
                        outgoing_pending = queue:in_r(Flow, Pending)};
        _ ->
            State
    end;
maybe_grant_mgmt_link_credit(#management_link_pair{}, State) ->
    State.

ensure_source(#'v1_0.source'{
                 address = undefined,
                 durable = Durable,
                 expiry_policy = ExpiryPolicy,
                 timeout = Timeout,
                 dynamic = true,
                 %% We will reply with the actual node properties.
                 dynamic_node_properties = _IgnoreDesiredProperties,
                 capabilities = {array, symbol, Caps}
                } = Source0,
              SndSettled, LinkName,
              #cfg{container_id = ContainerId,
                   reader_pid = ConnPid,
                   user = User,
                   vhost = Vhost},
              PermCache0, TopicPermCache) ->
    case maps:from_keys(Caps, true) of
        #{{symbol, ?CAP_VOLATILE_QUEUE} := true}
          when (Durable =:= undefined orelse Durable =:= ?V_1_0_TERMINUS_DURABILITY_NONE) andalso
               ExpiryPolicy =:= ?V_1_0_TERMINUS_EXPIRY_POLICY_LINK_DETACH andalso
               (Timeout =:= undefined orelse Timeout =:= {uint, 0}) andalso
               SndSettled ->
            %% create volatile queue
            QNameBin = rabbit_volatile_queue:new_name(),
            Source = #'v1_0.source'{
                        address = {utf8, queue_address(QNameBin)},
                        durable = Durable,
                        expiry_policy = ExpiryPolicy,
                        timeout = {uint, 0},
                        dynamic = true,
                        dynamic_node_properties = dynamic_node_properties(),
                        distribution_mode = ?V_1_0_STD_DIST_MODE_MOVE,
                        capabilities = amqp10_util:capabilities_from_list([?CAP_VOLATILE_QUEUE])
                       },
            QName = rabbit_misc:queue_resource(Vhost, QNameBin),
            {ok, QName, Source, PermCache0, TopicPermCache};
        #{{symbol, ?CAP_TEMPORARY_QUEUE} := true}  ->
            %% create exclusive classic queue
            {QNameBin, Address, PermCache} =
            declare_exclusive_queue(ContainerId, LinkName, Vhost, User, ConnPid, PermCache0),
            Source = #'v1_0.source'{
                        address = {utf8, Address},
                        %% While Khepri stores queue records durably, the terminus
                        %% - i.e. the existence of this receiver - is not stored durably.
                        durable = ?V_1_0_TERMINUS_DURABILITY_NONE,
                        expiry_policy = ?V_1_0_TERMINUS_EXPIRY_POLICY_LINK_DETACH,
                        timeout = {uint, 0},
                        dynamic = true,
                        dynamic_node_properties = dynamic_node_properties(),
                        distribution_mode = ?V_1_0_STD_DIST_MODE_MOVE,
                        default_outcome = ?DEFAULT_OUTCOME,
                        outcomes = outcomes(Source0),
                        capabilities = amqp10_util:capabilities_from_list([?CAP_TEMPORARY_QUEUE])
                       },
            QName = queue_resource(Vhost, QNameBin),
            {ok, QName, Source, PermCache, TopicPermCache};
        _ ->
            exit_not_implemented("Dynamic source not supported: ~tP", [Source0, ?FORMAT_DEPTH_LIMIT])
    end;
ensure_source(Source = #'v1_0.source'{dynamic = true}, _, _, _, _, _) ->
    exit_not_implemented("Dynamic source not supported: ~tP", [Source, ?FORMAT_DEPTH_LIMIT]);
ensure_source(Source0 = #'v1_0.source'{address = Address},
              _SndSettle,  LinkName,
              #cfg{container_id = ContainerId,
                   reader_pid = ConnPid,
                   user = User,
                   vhost = Vhost,
                   is_jms = IsJms},
              PermCache, TopicPermCache) ->
    case is_jms_topic_terminus(IsJms, Source0) of
        true ->
            case jms_topic(ensure_subscription,
                           [Source0, LinkName, Vhost, User, ContainerId,
                            ConnPid, PermCache, TopicPermCache]) of
                {error, not_implemented} ->
                    {error, {amqp_error, ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                             <<"JMS topic subscription requires rabbitmq_jms plugin">>}};
                Result ->
                    Result
            end;
        false ->
            Source = Source0#'v1_0.source'{default_outcome = ?DEFAULT_OUTCOME,
                                           outcomes = outcomes(Source0),
                                           capabilities = undefined},
            case Address of
                {utf8, <<"/queues/", QNameBinQuoted/binary>>} ->
                    %% The only possible v2 source address format is:
                    %%  /queues/:queue
                    try cow_uri:urldecode(QNameBinQuoted) of
                        QNameBin ->
                            QName = queue_resource(Vhost, QNameBin),
                            ok = error_if_absent(QName),
                            {ok, QName, Source, PermCache, TopicPermCache}
                    catch error:_ ->
                              {error, {bad_address, Address}}
                    end;
                _ ->
                    {error, {bad_address, Address}}
            end
    end;
ensure_source(undefined, _, LinkName,
              #cfg{container_id = ContainerId,
                   vhost = Vhost,
                   is_jms = true},
              PermCache, TopicPermCache) ->
    %% "null source lookup" [amqp-bindmap-jms-v1.0-wd10 8.8]
    case jms_topic(lookup_subscription,
                   [LinkName, Vhost, ContainerId, PermCache, TopicPermCache]) of
        {error, not_implemented} ->
            {error, {amqp_error, ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                     <<"JMS topic subscription requires rabbitmq_jms plugin">>}};
        Result ->
            Result
    end;
ensure_source(undefined, _, _, _, _, _) ->
    %% We don't support "Figure 2.36: Recovering a Link"
    {error, source_required}.

-spec ensure_target(#'v1_0.target'{}, binary(), #cfg{}, permission_cache()) ->
    {ok,
     rabbit_types:exchange() | rabbit_exchange:name() | to,
     rabbit_types:routing_key() | to,
     rabbit_misc:resource_name() | undefined,
     #'v1_0.target'{},
     permission_cache()} |
    {error, term()}.
ensure_target(#'v1_0.target'{
                 address = undefined,
                 dynamic = true,
                 %% We will reply with the actual node properties.
                 dynamic_node_properties = _IgnoreDesiredProperties,
                 capabilities = {array, symbol, Caps}
                } = Target0,
              LinkName,
              #cfg{container_id = ContainerId,
                   reader_pid = ConnPid,
                   user = User,
                   vhost = Vhost,
                   is_jms = IsJms},
              PermCache0) ->
    case maps:from_keys(Caps, ok) of
        #{{symbol, ?CAP_TEMPORARY_QUEUE} := ok} ->
            {ok, Exchange, PermCache1} = check_exchange(?DEFAULT_EXCHANGE_NAME, User, Vhost, PermCache0),
            {QNameBin, Address, PermCache} =
            declare_exclusive_queue(ContainerId, LinkName, Vhost, User, ConnPid, PermCache1),
            Target = #'v1_0.target'{
                        address = {utf8, Address},
                        %% While Khepri stores queue records durably,
                        %% the terminus - i.e. the existence of this producer - is not stored durably.
                        durable = ?V_1_0_TERMINUS_DURABILITY_NONE,
                        expiry_policy = ?V_1_0_TERMINUS_EXPIRY_POLICY_LINK_DETACH,
                        timeout = {uint, 0},
                        dynamic = true,
                        dynamic_node_properties = dynamic_node_properties(),
                        capabilities = amqp10_util:capabilities_from_list([?CAP_TEMPORARY_QUEUE])
                       },
            {ok, Exchange, QNameBin, QNameBin, Target, PermCache};
        #{{symbol, ?CAP_TEMPORARY_TOPIC} := ok} when IsJms ->
            case jms_topic(ensure_target_temporary,
                           [Target0, Vhost, User, ContainerId, PermCache0]) of
                {error, not_implemented} ->
                    exit_not_implemented(
                      "JMS temporary topics require rabbitmq_jms plugin");
                Result ->
                    Result
            end;
        _ ->
            exit_not_implemented("Dynamic target not supported: ~P", [Target0, ?FORMAT_DEPTH_LIMIT])
    end;
ensure_target(Target = #'v1_0.target'{dynamic = true}, _, _, _) ->
    exit_not_implemented("Dynamic target not supported: ~P", [Target, ?FORMAT_DEPTH_LIMIT]);
ensure_target(Target = #'v1_0.target'{address = Address},
              _LinkName,
              #cfg{user = User,
                   vhost = Vhost,
                   is_jms = IsJms},
              PermCache0) ->
    case is_jms_topic_terminus(IsJms, Target) of
        true ->
            case jms_topic(ensure_target, [Target, Vhost, User, PermCache0]) of
                {error, not_implemented} ->
                    exit_not_implemented(
                      "JMS topic target requires rabbitmq_jms plugin");
                Result ->
                    Result
            end;
        false ->
            case ensure_target_v2(Address, Vhost) of
                {ok, to, RKey, QNameBin} ->
                    {ok, to, RKey, QNameBin, Target, PermCache0};
                {ok, XNameBin, RKey, QNameBin} ->
                    {ok, Exchange, PermCache} = check_exchange(XNameBin, User,
                                                               Vhost, PermCache0),
                    {ok, Exchange, RKey, QNameBin, Target, PermCache};
                {error, _} = Err ->
                    Err
            end
    end.

check_exchange(XNameBin, User, Vhost, PermCache0) ->
    XName = exchange_resource(Vhost, XNameBin),
    PermCache = check_resource_access(XName, write, User, PermCache0),
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            check_internal_exchange(X),
            %% Pre-declared exchanges are protected against deletion and modification.
            %% Let's cache the whole #exchange{} record to save a
            %% rabbit_exchange:lookup(XName) call each time we receive a message.
            Exchange = case XNameBin of
                           ?DEFAULT_EXCHANGE_NAME -> X;
                           <<"amq.", _/binary>> -> X;
                           _ -> XName
                       end,
            {ok, Exchange, PermCache};
        {error, not_found} ->
            link_error_not_found(XName)
    end.

%% The possible v2 target address formats are:
%%  /exchanges/:exchange/:routing-key
%%  /exchanges/:exchange
%%  /queues/:queue
%%  <null>
ensure_target_v2({utf8, String}, Vhost) ->
    case parse_target_v2_string(String) of
        {ok, _XNameBin, _RKey, undefined} = Ok ->
            Ok;
        {ok, _XNameBin, _RKey, QNameBin} = Ok ->
            ok = error_if_absent(queue_resource(Vhost, QNameBin)),
            Ok;
        {error, bad_address} ->
            {error, {bad_address_string, String}}
    end;
ensure_target_v2(undefined, _) ->
    %% anonymous terminus
    %% https://docs.oasis-open.org/amqp/anonterm/v1.0/cs01/anonterm-v1.0-cs01.html#doc-anonymous-relay
    {ok, to, to, undefined};
ensure_target_v2(Address, _) ->
    {error, {bad_address, Address}}.

parse_target_v2_string(String) ->
    try parse_target_v2_string0(String)
    catch error:_ ->
              {error, bad_address}
    end.

parse_target_v2_string0(<<"/exchanges/", Rest/binary>>) ->
    Pattern = try persistent_term:get(cp_slash)
              catch error:badarg ->
                        Cp = binary:compile_pattern(<<"/">>),
                        ok = persistent_term:put(cp_slash, Cp),
                        Cp
              end,
    case binary:split(Rest, Pattern, [global]) of
        [?DEFAULT_EXCHANGE_NAME | _] ->
            {error, bad_address};
        [<<"amq.default">> | _] ->
            {error, bad_address};
        [XNameBinQuoted] ->
            XNameBin = cow_uri:urldecode(XNameBinQuoted),
            {ok, XNameBin, <<>>, undefined};
        [XNameBinQuoted, RKeyQuoted] ->
            XNameBin = cow_uri:urldecode(XNameBinQuoted),
            RKey = cow_uri:urldecode(RKeyQuoted),
            {ok, XNameBin, RKey, undefined};
        _ ->
            {error, bad_address}
    end;
parse_target_v2_string0(<<"/queues/">>) ->
    %% empty queue name is invalid
    {error, bad_address};
parse_target_v2_string0(<<"/queues/", QNameBinQuoted/binary>>) ->
    QNameBin = cow_uri:urldecode(QNameBinQuoted),
    {ok, ?DEFAULT_EXCHANGE_NAME, QNameBin, QNameBin};
parse_target_v2_string0(_) ->
    {error, bad_address}.

handle_outgoing_mgmt_link_flow_control(
  #management_link{name = Name,
                   delivery_count = DeliveryCountSnd} = Link0,
  #'v1_0.flow'{handle = ?UINT(HandleInt),
               delivery_count = MaybeDeliveryCountRcv,
               link_credit = ?UINT(LinkCreditRcv),
               drain = Drain0,
               echo = Echo0},
  #state{outgoing_management_links = Links,
         management_link_pairs = Pairs
        } = State0) ->
    Drain = boolean_field(drain, Drain0),
    Echo = boolean_field(echo, Echo0),
    DeliveryCountRcv = delivery_count_rcv(MaybeDeliveryCountRcv),
    LinkCreditSnd = amqp10_util:link_credit_snd(DeliveryCountRcv, LinkCreditRcv, DeliveryCountSnd),
    {Count, Credit} = case Drain of
                          true -> {add(DeliveryCountSnd, LinkCreditSnd), 0};
                          false -> {DeliveryCountSnd, LinkCreditSnd}
                      end,
    Link = Link0#management_link{delivery_count = Count,
                                 credit = Credit},
    #management_link_pair{flow_reply = FlowReply0} = Pair0 = maps:get(Name, Pairs),
    %% One FLOW may answer multiple requests [2.7.4]. It carries the latest drain mode.
    FlowReply = case Echo orelse Drain orelse FlowReply0 =/= none of
                    true -> Drain;
                    false -> none
                end,
    Pair = Pair0#management_link_pair{flow_reply = FlowReply},
    State = State0#state{outgoing_management_links = maps:update(HandleInt, Link, Links),
                         management_link_pairs = maps:update(Name, Pair, Pairs)},
    maybe_send_mgmt_flow_reply(Pair, State).

maybe_send_mgmt_flow_reply(#management_link_pair{outgoing_half = Handle,
                                                 pending_responses = 0,
                                                 flow_reply = Drain} = Pair,
                           #state{management_link_pairs = Pairs,
                                  outgoing_management_links = Links,
                                  outgoing_pending = Pending} = State)
  when is_boolean(Drain) ->
    #management_link{name = Name,
                     delivery_count = Count,
                     credit = Credit} = maps:get(Handle, Links),
    Flow = #'v1_0.flow'{handle = ?UINT(Handle),
                        delivery_count = ?UINT(Count),
                        link_credit = ?UINT(Credit),
                        available = ?UINT(0),
                        drain = Drain},
    State#state{management_link_pairs = maps:update(
                                          Name, Pair#management_link_pair{flow_reply = none}, Pairs),
                outgoing_pending = queue:in_r(Flow, Pending)};
maybe_send_mgmt_flow_reply(#management_link_pair{}, State) ->
    State.

%% "If the link endpoint does not support transactional acquisition,
%% the link MUST be terminated with a not-implemented error." [4.4.3]
outgoing_link_flow(Link, #'v1_0.flow'{handle = Handle,
                                      properties = Properties} = Flow, State0) ->
    case Properties of
        {map, KVs} when is_list(KVs) ->
            case lists:keymember({symbol, <<"txn-id">>}, 1, KVs) of
                true ->
                    Error = #'v1_0.error'{
                               condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED,
                               description = {utf8, <<"transactional acquisition "
                                                      "is not supported">>}},
                    Detach = #'v1_0.detach'{handle = Handle,
                                            closed = true,
                                            error = Error},
                    {ok, Frames, State} = handle_frame(Detach, State0),
                    send_frames(Frames, State),
                    State;
                false ->
                    handle_outgoing_link_flow_control(Link, Flow, State0)
            end;
        _ ->
            handle_outgoing_link_flow_control(Link, Flow, State0)
    end.

handle_outgoing_link_flow_control(
  #outgoing_link{queue_name = QName,
                 client_flow_ctl = CFC,
                 queue_flow_ctl = QFC,
                 at_least_one_credit_req_in_flight = CreditReqInFlight
                } = Link0,
  #'v1_0.flow'{handle = ?UINT(HandleInt),
               delivery_count = MaybeDeliveryCountRcv,
               link_credit = ?UINT(LinkCreditRcv),
               drain = Drain0,
               echo = Echo0,
               properties = FlowProps},
  #state{outgoing_links = OutgoingLinks,
         queue_states = QStates0
        } = State0) ->
    Ctag = handle_to_ctag(HandleInt),
    DeliveryCountRcv = delivery_count_rcv(MaybeDeliveryCountRcv),
    Drain = boolean_field(drain, Drain0),
    Echo = boolean_field(echo, Echo0),
    case CreditReqInFlight of
        false ->
            LinkCreditSnd = amqp10_util:link_credit_snd(
                              DeliveryCountRcv,
                              LinkCreditRcv,
                              CFC#client_flow_ctl.delivery_count),
            CappedCredit = cap_credit(LinkCreditSnd,
                                      State0#state.cfg#cfg.max_queue_credit),
            Link = Link0#outgoing_link{
                     client_flow_ctl = CFC#client_flow_ctl{
                                         credit = LinkCreditSnd,
                                         echo = Echo},
                     queue_flow_ctl = QFC#queue_flow_ctl{
                                        credit = CappedCredit,
                                        drain = Drain},
                     at_least_one_credit_req_in_flight = true},
            {ok, QStates, Actions} = claim_deferred_then_credit(
                                       QName, Ctag,
                                       parse_deferred_tokens(FlowProps),
                                       QFC#queue_flow_ctl.delivery_count,
                                       CappedCredit, Drain, QStates0),
            State = State0#state{
                      queue_states = QStates,
                      outgoing_links = OutgoingLinks#{HandleInt := Link}},
            handle_queue_actions(Actions, State);
        true ->
            %% A credit request is currently in-flight. Let's first process its reply
            %% before sending the next request. This ensures our outgoing_pending
            %% queue won't contain lots of credit replies for the same consumer
            %% when the client floods us with credit requests, but closed its incoming-window.
            %% Processing one credit top up at a time between us and the queue is also easier
            %% to reason about. Therefore, we stash the new request. If there is already a
            %% stashed request, we replace its flow control fields because the latest
            %% flow control state from the client applies. Deferral tokens are not flow
            %% control state though, but one-shot claim requests: any tokens from an
            %% already-stashed request are carried over rather than dropped, so a FLOW
            %% that itself gets stashed before it is popped never loses its tokens.
            %% Submitted once the stashed request is processed, see pop_credit_req/4.
            PrevTokens = case Link0#outgoing_link.stashed_credit_req of
                              none ->
                                  [];
                              #credit_req{tokens = T} ->
                                  T
                          end,
            %% Also cap the combined token count across stashed `FLOW` frames.
            Tokens = PrevTokens ++ parse_deferred_tokens(FlowProps),
            NumTokens = length(Tokens),
            NumTokens =< ?MAX_DEFERRAL_TOKENS orelse
                protocol_error(
                  ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                  "rabbitmq:deferral-tokens must contain at most ~b tokens "
                  "across FLOW frames not yet processed, got: ~b",
                  [?MAX_DEFERRAL_TOKENS, NumTokens]),
            Link = Link0#outgoing_link{
                     stashed_credit_req = #credit_req{
                                             delivery_count = DeliveryCountRcv,
                                             credit = LinkCreditRcv,
                                             drain = Drain,
                                             echo = Echo,
                                             tokens = Tokens}},
            State0#state{outgoing_links = OutgoingLinks#{HandleInt := Link}}
    end.

%% Claim any requested deferred messages before topping up the credit: the
%% queue delivers claimed messages ahead of the ready backlog, so this
%% credit reaches them rather than being spent on the backlog first.
claim_deferred_then_credit(QName, Ctag, Tokens, DeliveryCount, CappedCredit,
                           Drain, QStates0) ->
    {ok, QStates1, Actions0} = case Tokens of
                                   [] ->
                                       {ok, QStates0, []};
                                   _ ->
                                       rabbit_queue_type:assign_deferred(
                                         QName, Ctag, Tokens, QStates0)
                               end,
    {ok, QStates, Actions1} = rabbit_queue_type:credit(
                                QName, Ctag, DeliveryCount,
                                CappedCredit, Drain, QStates1),
    {ok, QStates, Actions0 ++ Actions1}.

parse_deferred_tokens(undefined) ->
    [];
parse_deferred_tokens({map, KVList}) ->
    Key = {symbol, <<"rabbitmq:deferral-tokens">>},
    case lists:keyfind(Key, 1, KVList) of
        {Key, {array, utf8, Elems}} ->
            case length(Elems) of
                Len when Len > ?MAX_DEFERRAL_TOKENS ->
                    protocol_error(
                      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
                      "rabbitmq:deferral-tokens must contain at most ~b tokens, got: ~b",
                      [?MAX_DEFERRAL_TOKENS, Len]);
                _ ->
                    [validate_deferral_token_size(T) || {utf8, T} <- Elems]
            end;
        false ->
            [];
        {Key, Other} ->
            protocol_error(
              ?V_1_0_AMQP_ERROR_INVALID_FIELD,
              "rabbitmq:deferral-tokens must be an array of AMQP type utf8, got: ~tP",
              [Other, ?FORMAT_DEPTH_LIMIT])
    end.

delivery_count_rcv(?UINT(DeliveryCount)) ->
    DeliveryCount;
delivery_count_rcv(undefined) ->
    %% "In the event that the receiver does not yet know the delivery-count,
    %% i.e., delivery-countrcv is unspecified, the sender MUST assume that the
    %% delivery-countrcv is the first delivery-countsnd sent from sender to
    %% receiver, i.e., the delivery-countsnd specified in the flow state carried
    %% by the initial attach frame from the sender to the receiver." [2.6.7]
    ?INITIAL_DELIVERY_COUNT.

boolean_field(_Field, undefined) ->
    false;
boolean_field(_Field, Bool) when is_boolean(Bool) ->
    Bool;
boolean_field(Field, Value) ->
    protocol_error(?V_1_0_AMQP_ERROR_INVALID_FIELD,
                   "invalid field '~s': ~tP", [Field, Value, ?FORMAT_DEPTH_LIMIT]).

default(undefined, Default) -> Default;
default(Thing, _Default) -> Thing.

address(undefined) -> null;
address({utf8, String}) -> String.

snd_settle_mode({ubyte, Val}) ->
    case Val of
        0 -> unsettled;
        1 -> settled;
        2 -> mixed
    end;
snd_settle_mode(undefined) ->
    mixed.

transfer_frames(Transfer, Sections, unlimited) ->
    [[Transfer, Sections]];
transfer_frames(Transfer, Sections, MaxFrameSize) ->
    PerformativeSize = iolist_size(amqp10_framing:encode_bin(Transfer)),
    MaxPayloadSize = MaxFrameSize - ?FRAME_HEADER_SIZE - PerformativeSize,
    split_msg(Transfer, Sections, MaxPayloadSize, []).

split_msg(_T, _Msg, MaxPayloadSize, _Transfers) when MaxPayloadSize =< 0 ->
    protocol_error(?V_1_0_AMQP_ERROR_FRAME_SIZE_TOO_SMALL,
                   "Frame size is too small by ~b bytes",
                   [-MaxPayloadSize]);
split_msg(T, Msg, MaxPayloadSize, Transfers) ->
    case iolist_size(Msg) > MaxPayloadSize of
        true ->
            MsgBin = iolist_to_binary(Msg),
            {Chunk, Rest} = split_binary(MsgBin, MaxPayloadSize),
            T1 = T#'v1_0.transfer'{more = true},
            split_msg(T, Rest, MaxPayloadSize, [[T1, Chunk] | Transfers]);
        false ->
            lists:reverse([[T, Msg] | Transfers])
    end.

parse_attach_properties(undefined) ->
    [];
parse_attach_properties({map, KVList}) ->
    lists:filtermap(
      fun({{symbol, <<"rabbitmq:priority">>}, {int, _} = Val}) ->
              {true, mc_amqpl:to_091(<<"x-priority">>, Val)};
         ({{symbol, <<"rabbitmq:consumer-timeout">>}, {uint, _} = Val}) ->
              {true, mc_amqpl:to_091(<<"x-consumer-timeout">>, Val)};
         (_) ->
              false
      end, KVList).

effective_dist_mode(DesiredDistMode, QType) ->
    case rabbit_queue_type:distribution_modes(QType) of
        [Mode] ->
            amqp10_util:dist_mode_from_atom(Mode);
        [DefaultMode, _] ->
            case DesiredDistMode of
                {symbol, _} ->
                    DesiredDistMode;
                undefined ->
                    amqp10_util:dist_mode_from_atom(DefaultMode)
            end
    end.

detach_resumable_link(CTag, Closed, Condition, Description,
                      #state{outgoing_links = OutgoingLinks} = State0) ->
    HandleInt = ctag_to_handle(CTag),
    case OutgoingLinks of
        #{HandleInt := _} ->
            Detach = #'v1_0.detach'{handle = ?UINT(HandleInt),
                                    closed = Closed,
                                    error = #'v1_0.error'{
                                               condition = Condition,
                                               description = {utf8, Description}}},
            {ok, Frames, State} = handle_frame(Detach, State0),
            send_frames(Frames, State),
            State;
        _ ->
            State0
    end.


asks_for_resumable_link(
  #'v1_0.attach'{role = ?AMQP_ROLE_RECEIVER,
                 source = #'v1_0.source'{
                             durable = ?V_1_0_TERMINUS_DURABILITY_UNSETTLED_STATE,
                             timeout = {uint, Timeout}}})
  when Timeout > 0 ->
    true;
asks_for_resumable_link(#'v1_0.attach'{}) ->
    false.

consume(Q, Spec, QStates0) ->
    case rabbit_queue_type:consume(Q, Spec, QStates0) of
        {ok, QStates} ->
            {ok, QStates, none};
        Other ->
            Other
    end.

resume_spec(ContainerId, LinkName, #'v1_0.source'{timeout = {uint, Secs}},
            ClientUnsettled, Spec) ->
    %% A link is identified by its name and the container ids of both ends,
    %% and the broker's container id is the cluster name.
    Id = <<(byte_size(ContainerId)):16, ContainerId/binary, LinkName/binary>>,
    Spec1 = Spec#{resume => #{id => Id,
                              timeout => Secs * 1000}},
    case ClientUnsettled of
        {map, Entries} ->
            Spec1#{recover => recover_from_unsettled(Entries)};
        _ ->
            Spec1
    end.

%% A tag of another consumer with the same resume id is left out, so that
%% both ends treat it as settled.
recover_from_unsettled(Entries) ->
    Decoded = [{Key, MsgId, amqp10_framing:decode(State)}
               || {{binary, <<Key:64, MsgId:64>>}, State} <- Entries],
    case Decoded of
        [] ->
            #{incarnation => undefined,
              outcomes => [],
              held => []};
        [{Incarnation, _, _} | _] ->
            Mine = [{MsgId, resume_outcome(State)}
                    || {Key, MsgId, State} <- Decoded, Key =:= Incarnation],
            #{incarnation => Incarnation,
              outcomes => [{MsgId, O} || {MsgId, O} <- Mine, O =/= held],
              held => [MsgId || {MsgId, held} <- Mine]}
    end.

resume_outcome(#'v1_0.accepted'{}) ->
    accepted;
resume_outcome(#'v1_0.rejected'{}) ->
    rejected;
resume_outcome(#'v1_0.released'{}) ->
    released;
resume_outcome(#'v1_0.modified'{} = Modified) ->
    {modify, DelFailed, UndelHere, Anns} = settle_op_from_outcome(Modified),
    {modified, DelFailed, UndelHere, Anns};
resume_outcome(_NoOutcome) ->
    held.

resume_source(none, Source) ->
    Source;
resume_source(#{resumable := true, resume_timeout := Timeout}, Source) ->
    Source#'v1_0.source'{durable = ?V_1_0_TERMINUS_DURABILITY_UNSETTLED_STATE,
                         timeout = {uint, Timeout div 1000}};
resume_source(#{resumable := false}, Source) ->
    Source#'v1_0.source'{durable = ?V_1_0_TERMINUS_DURABILITY_NONE,
                         expiry_policy = ?V_1_0_TERMINUS_EXPIRY_POLICY_LINK_DETACH,
                         timeout = {uint, 0}}.

%% The outcomes the client sent were applied before this reply, so the
%% broker's map lists only the deliveries it resumes.
resume_unsettled(#{resumable := true, resumed := true, key := Key,
                   resume_pending := MsgIds}) ->
    {map, [{{binary, resume_delivery_tag(Key, MsgId)}, null} || MsgId <- MsgIds]};
resume_unsettled(#{resumable := true}) ->
    {map, []};
resume_unsettled(_) ->
    undefined.

resume_capabilities(#{resumable := true}, Caps) ->
    Existing = amqp10_util:capabilities_to_list(Caps),
    amqp10_util:capabilities_from_list(Existing ++ [?CAP_RESUMABLE_LINK]);
resume_capabilities(_, Caps) ->
    Caps.

resume_link_state(#{resumable := true, key := Key} = Info) ->
    #{key => Key,
      resuming => maps:from_keys(maps:get(resume_pending, Info, []), true)};
resume_link_state(_) ->
    none.

resume_delivery_tag(Key, MsgId) ->
    <<Key:64, MsgId:64>>.

link_capabilities(QType) ->
    Caps = rabbit_queue_type:amqp_link_capabilities(QType),
    amqp10_util:capabilities_from_list(Caps).

source_capabilities(QType, ExtendedCaps0) ->
    QCaps = rabbit_queue_type:amqp_source_capabilities(QType),
    ExtendedCaps = amqp10_util:capabilities_to_list(ExtendedCaps0),
    SupportedCaps = lists:usort(QCaps ++ ExtendedCaps),
    amqp10_util:capabilities_from_list(SupportedCaps).

is_jms_topic_terminus(true, #'v1_0.source'{capabilities = {array, symbol, Caps}}) ->
    has_jms_topic_capability(Caps);
is_jms_topic_terminus(true, #'v1_0.target'{capabilities = {array, symbol, Caps}}) ->
    has_jms_topic_capability(Caps);
is_jms_topic_terminus(_, _) ->
    false.

has_jms_topic_capability(Caps) ->
    lists:member({symbol, ?CAP_TOPIC}, Caps) orelse
    lists:member({symbol, ?CAP_TEMPORARY_TOPIC}, Caps).

parse_filter(undefined, _QType) ->
    {undefined, undefined, []};
parse_filter({map, DesiredKVList}, QType) ->
    {EffectiveKVList, ConsumerFilter, ConsumerArgs} =
    lists:foldr(fun(Filter, Acc) ->
                        parse_filters(Filter, QType, Acc)
                end, {[], undefined, []}, DesiredKVList),
    {{map, EffectiveKVList}, ConsumerFilter, ConsumerArgs}.

parse_filters(Filter = {{symbol, _Key}, {described, {symbol, <<"rabbitmq:stream-offset-spec">>}, Value}},
              _QType,
              Acc = {EffectiveFilters, ConsumerFilter, ConsumerArgs}) ->
    case Value of
        {timestamp, Ts} ->
            %% 0.9.1 uses second based timestamps
            Arg = {<<"x-stream-offset">>, timestamp, Ts div 1000},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
        {Type, Spec}
          when Type =:= utf8 orelse
               Type =:= symbol ->
            %% next, last, first and "10m" etc
            Arg = {<<"x-stream-offset">>, longstr, Spec},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
        {_Type, Offset}
          when is_integer(Offset) andalso Offset >= 0 ->
            Arg = {<<"x-stream-offset">>, long, Offset},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
        _ ->
            Acc
    end;
parse_filters(Filter = {{symbol, _Key}, {described, {symbol, <<"rabbitmq:stream-filter">>}, Value}},
              _QType,
              Acc = {EffectiveFilters, ConsumerFilter, ConsumerArgs}) ->
    case Value of
        {list, Filters0} ->
            Filters = lists:filtermap(fun({utf8, Filter0}) ->
                                              {true, {longstr, Filter0}};
                                         (_) ->
                                              false
                                      end, Filters0),
            Arg = {<<"x-stream-filter">>, array, Filters},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};

        {utf8, Filter0} ->
            Arg = {<<"x-stream-filter">>, longstr, Filter0},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
        _ ->
            Acc
    end;
parse_filters(Filter = {{symbol, _Key}, {described, {symbol, <<"rabbitmq:stream-match-unfiltered">>}, Match}},
              _QType,
              {EffectiveFilters, ConsumerFilter, ConsumerArgs})
  when is_boolean(Match) ->
    Arg = {<<"x-stream-match-unfiltered">>, bool, Match},
    {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
parse_filters(Filter = {{symbol, ?FILTER_NAME_SQL}, Value},
              _QType,
              Acc = {EffectiveFilters, ConsumerFilter, ConsumerArgs}) ->
    case ConsumerFilter of
        undefined ->
            case rabbit_amqp_filter_sql:parse(Value) of
                {ok, ParsedSql} ->
                    {[Filter | EffectiveFilters], {sql, ParsedSql}, ConsumerArgs};
                error ->
                    Acc
            end;
        _ ->
            %% SQL and property filter expressions are mutually exclusive.
            Acc
    end;
parse_filters(Filter = {{symbol, ?FILTER_NAME_SELECTOR}, {described, Descriptor, {utf8, Selector}}},
              QType,
              Acc = {EffectiveFilters, ConsumerFilter, ConsumerArgs})
  when Descriptor =:= {symbol, ?DESCRIPTOR_NAME_SELECTOR_FILTER} orelse
       Descriptor =:= {ulong, ?DESCRIPTOR_CODE_SELECTOR_FILTER} ->
    case lists:member(?CAP_SELECTOR, rabbit_queue_type:amqp_source_capabilities(QType)) of
        true ->
            Arg = {<<"x-jms-selector">>, longstr, Selector},
            {[Filter | EffectiveFilters], ConsumerFilter, [Arg | ConsumerArgs]};
        false ->
            Acc
    end;
parse_filters(Filter = {{symbol, _Key}, Value},
              _QType,
              Acc = {EffectiveFilters, ConsumerFilter, ConsumerArgs}) ->
    case rabbit_amqp_filter_prop:parse(Value) of
        {ok, ParsedExpression = {Section, _}} ->
            case ConsumerFilter of
                undefined ->
                    {[Filter | EffectiveFilters],
                     {property, [ParsedExpression]},
                     ConsumerArgs};
                {property, ParsedExpressions} ->
                    case proplists:is_defined(Section, ParsedExpressions) of
                        true ->
                            %% Let's prohibit multiple top level filters of the
                            %% same section (properties or application-properties).
                            Acc;
                        false ->
                            {[Filter | EffectiveFilters],
                             {property, [ParsedExpression | ParsedExpressions]},
                             ConsumerArgs}
                    end;
                {sql, _} ->
                    %% SQL and property filter expressions are mutually exclusive.
                    Acc
            end;
        error ->
            Acc
    end.

validate_attach(#'v1_0.attach'{target = #'v1_0.coordinator'{}} = Attach) ->
    case rabbit_txn_coordinator:is_enabled() of
        true ->
            validate_attach(Attach#'v1_0.attach'{target = undefined});
        false ->
            exit_not_implemented("Transactions not supported")
    end;
validate_attach(#'v1_0.attach'{unsettled = {map, [_|_]}} = Attach) ->
    case asks_for_resumable_link(Attach) of
        true ->
            validate_attach(Attach#'v1_0.attach'{unsettled = undefined});
        false ->
            exit_not_implemented("Link recovery not supported")
    end;
validate_attach(#'v1_0.attach'{incomplete_unsettled = true}) ->
    exit_not_implemented("Link recovery not supported");
validate_attach(#'v1_0.attach'{snd_settle_mode = SndSettleMode,
                               rcv_settle_mode = ?V_1_0_RECEIVER_SETTLE_MODE_SECOND})
  when SndSettleMode =/= ?V_1_0_SENDER_SETTLE_MODE_SETTLED ->
    exit_not_implemented("rcv-settle-mode second not supported");
validate_attach(#'v1_0.attach'{}) ->
    ok.

%% "The handle MUST NOT be used for other open links. An attempt to attach
%% using a handle which is already associated with a link MUST be responded
%% to with an immediate close carrying a handle-in-use session-error." [2.7.3]
validate_handle_not_in_use(Handle, #state{incoming_links = IL,
                                          outgoing_links = OL,
                                          incoming_management_links = IML,
                                          outgoing_management_links = OML})
  when is_map_key(Handle, IL) orelse
       is_map_key(Handle, OL) orelse
       is_map_key(Handle, IML) orelse
       is_map_key(Handle, OML) ->
    error_handle_in_use(Handle);
validate_handle_not_in_use(Handle, #state{control_link = #control_link{handle = Handle}}) ->
    error_handle_in_use(Handle);
validate_handle_not_in_use(_, _) ->
    ok.

-spec error_handle_in_use(link_handle()) -> no_return().
error_handle_in_use(Handle) ->
    protocol_error(?V_1_0_SESSION_ERROR_HANDLE_IN_USE,
                   "handle ~b is already associated with a link",
                   [Handle]).

validate_multi_transfer_delivery_id(?UINT(Id), Id) ->
    ok;
validate_multi_transfer_delivery_id(undefined, _FirstDeliveryId) ->
    %% "On continuation transfers the delivery-id MAY be omitted."
    ok;
validate_multi_transfer_delivery_id(OtherId, FirstDeliveryId) ->
    %% "It is an error if the delivery-id on a continuation transfer
    %% differs from the delivery-id on the first transfer of a delivery."
    link_error(
      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
      "delivery-id of continuation transfer (~P) differs from delivery-id on first transfer (~p)",
      [OtherId, ?FORMAT_DEPTH_LIMIT, FirstDeliveryId]).

validate_multi_transfer_settled(Settled, Settled)
  when is_boolean(Settled) ->
    ok;
validate_multi_transfer_settled(undefined, Settled)
  when is_boolean(Settled) ->
    ok;
validate_multi_transfer_settled(Other, First)
  when is_boolean(First) ->
    link_error(
      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
      "field 'settled' of continuation transfer (~P) differs from "
      "(interpreted) field 'settled' on first transfer (~p)",
      [Other, ?FORMAT_DEPTH_LIMIT, First]).

validate_transfer_snd_settle_mode(mixed, _Settled) ->
    ok;
validate_transfer_snd_settle_mode(unsettled, false) ->
    %% "If the negotiated value for snd-settle-mode at attachment is unsettled,
    %% then this field MUST be false (or unset) on every transfer frame for a delivery" [2.7.5]
    ok;
validate_transfer_snd_settle_mode(settled, true) ->
    %% "If the negotiated value for snd-settle-mode at attachment is settled,
    %% then this field MUST be true on at least one transfer frame for a delivery" [2.7.5]
    ok;
validate_transfer_snd_settle_mode(SndSettleMode, Settled) ->
    link_error(
      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
      "sender settle mode is '~s' but transfer settled flag is interpreted as being '~s'",
      [SndSettleMode, Settled]).

%% "If the message is being sent settled by the sender,
%% the value of this field [rcv-settle-mode] is ignored." [2.7.5]
validate_transfer_rcv_settle_mode(?V_1_0_RECEIVER_SETTLE_MODE_SECOND, _Settled = false) ->
    exit_not_implemented("rcv-settle-mode second not supported");
validate_transfer_rcv_settle_mode(_, _) ->
    ok.

validate_message_size(_, unlimited) ->
    ok;
validate_message_size(MsgSize, MaxMsgSize)
  when is_integer(MsgSize) ->
    case MsgSize =< MaxMsgSize of
        true ->
            ok;
        false ->
            %% "Any attempt to deliver a message larger than this results in a message-size-exceeded link-error." [2.7.3]
            %% We apply that sentence to both incoming messages that are too large for us and outgoing messages that are
            %% too large for the client.
            %% This is an interesting protocol difference to MQTT where we instead discard outgoing messages that are too
            %% large to send and then behave as if we had completed sending that message [MQTT 5.0, MQTT-3.1.2-25].
            protocol_error(
              ?V_1_0_LINK_ERROR_MESSAGE_SIZE_EXCEEDED,
              "message size (~b bytes) > maximum message size (~b bytes)",
              [MsgSize, MaxMsgSize])
    end;
validate_message_size(Msg, MaxMsgSize) ->
    validate_message_size(iolist_size(Msg), MaxMsgSize).

validate_deferral_token_size(Token)
  when byte_size(Token) =< ?MAX_DEFERRAL_TOKEN_SIZE ->
    Token;
validate_deferral_token_size(Token) ->
    protocol_error(
      ?V_1_0_AMQP_ERROR_INVALID_FIELD,
      "deferral token must be at most ~b bytes, got: ~b",
      [?MAX_DEFERRAL_TOKEN_SIZE, byte_size(Token)]).

error_if_absent(#resource{kind = queue} = Name) ->
    case rabbit_amqqueue:exists(Name) of
        true -> ok;
        false -> link_error_not_found(Name)
    end.

%% "The generated name of the address SHOULD include the link name and the
%% container-id of the remote container to allow for ease of identification." [3.5.4]
%% Let's include container-id and link name if they are not very long
%% because the generated address might be sent in every message.
generate_queue_name_dynamic(ContainerId, LinkName)
  when byte_size(ContainerId) + byte_size(LinkName) < 150 ->
    Prefix = <<"amq.dyn-", ContainerId/binary, "-", LinkName/binary>>,
    rabbit_guid:binary(rabbit_guid:gen_secure(), Prefix);
generate_queue_name_dynamic(_, _) ->
    rabbit_guid:binary(rabbit_guid:gen_secure(), "amq.dyn.gen").

declare_exclusive_queue(ContainerId, LinkName, Vhost,
                        User = #user{username = Username}, ConnPid, PermCache0) ->
    QNameBin = generate_queue_name_dynamic(ContainerId, LinkName),
    Address = queue_address(QNameBin),
    QName = queue_resource(Vhost, QNameBin),
    PermCache = check_resource_access(QName, configure, User, PermCache0),
    rabbit_core_metrics:queue_declared(QName),
    Q0 = amqqueue:new(QName,
                      _Pid = none,
                      _Durable = true,
                      _AutoDelete = false,
                      ConnPid,
                      _QArgs = [],
                      Vhost,
                      #{user => Username},
                      rabbit_classic_queue),
    case rabbit_queue_type:declare(Q0, node()) of
        {new, _Q}  ->
            rabbit_core_metrics:queue_created(QName);
        {existing, _Q} ->
            ok;
        {error, queue_limit_exceeded, Reason, ReasonArgs} ->
            link_error(?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED,
                       Reason,
                       ReasonArgs);
        Other ->
            link_error(?V_1_0_AMQP_ERROR_INTERNAL_ERROR,
                       "Failed to declare ~s: ~P",
                       [rabbit_misc:rs(QName), Other, ?FORMAT_DEPTH_LIMIT])
    end,
    {QNameBin, Address, PermCache}.

-spec queue_address(unicode:unicode_binary()) ->
    unicode:unicode_binary().
queue_address(QueueName) ->
    QueueNameQuoted = uri_string:quote(QueueName),
    <<"/queues/", QueueNameQuoted/binary>>.

dynamic_node_properties() ->
    {map, [{{symbol, <<"lifetime-policy">>},
            {described, ?V_1_0_SYMBOL_DELETE_ON_CLOSE, {list, []}}},
           {{symbol, <<"supported-dist-modes">>},
            {array, symbol, [?V_1_0_STD_DIST_MODE_MOVE]}}]}.

maybe_delete_dynamic_classic_queue(#incoming_link{dynamic = true,
                                                  queue_name_bin = QNameBin},
                                   Cfg = #cfg{vhost = Vhost})
  when is_binary(QNameBin) ->
    QName = queue_resource(Vhost, QNameBin),
    delete_dynamic_classic_queue(QName, Cfg);
maybe_delete_dynamic_classic_queue(#outgoing_link{dynamic = true,
                                                  queue_type = rabbit_classic_queue,
                                                  queue_name = QName},
                                   Cfg) ->
    delete_dynamic_classic_queue(QName, Cfg);
maybe_delete_dynamic_classic_queue(_, _) ->
    ok.

delete_dynamic_classic_queue(QName, #cfg{user = #user{username = Username}}) ->
    %% No real need to check for 'configure' access again since this queue is owned by
    %% this connection and the user had 'configure' access when the queue got declared.
    _ = rabbit_amqqueue:with(
          QName,
          fun(Q) ->
                  rabbit_queue_type:delete(Q, false, false, Username)
          end),
    ok.

outcomes(#'v1_0.source'{outcomes = undefined}) ->
    {array, symbol, ?OUTCOMES};
outcomes(#'v1_0.source'{outcomes = {array, symbol, Syms} = Outcomes}) ->
    case lists:filter(fun(O) -> not lists:member(O, ?OUTCOMES) end, Syms) of
        [] ->
            Outcomes;
        Unsupported ->
            exit_not_implemented("Outcomes not supported: ~tP", [Unsupported, ?FORMAT_DEPTH_LIMIT])
    end;
outcomes(#'v1_0.source'{outcomes = Unsupported}) ->
    exit_not_implemented("Outcomes not supported: ~tP", [Unsupported, ?FORMAT_DEPTH_LIMIT]);
outcomes(_) ->
    {array, symbol, ?OUTCOMES}.

-spec handle_to_ctag(link_handle()) -> rabbit_types:ctag().
handle_to_ctag(Handle) ->
    integer_to_binary(Handle).

-spec ctag_to_handle(rabbit_types:ctag()) -> link_handle().
ctag_to_handle(Ctag) ->
    binary_to_integer(Ctag).

-spec remove_outgoing_link(link_handle() | rabbit_types:ctag(), Map, queue:queue()) ->
    {Map, queue:queue()}
      when Map :: #{delivery_number() => #outgoing_unsettled{}}.
remove_outgoing_link(Handle, Map, Queue)
  when is_integer(Handle) ->
    Ctag = handle_to_ctag(Handle),
    remove_outgoing_link(Ctag, Map, Queue);
remove_outgoing_link(Ctag, OutgoingUnsettledMap0, OutgoingPending0)
  when is_binary(Ctag) ->
    OutgoingUnsettledMap = maps:filter(
                             fun(_DeliveryId, #outgoing_unsettled{consumer_tag = Tag}) ->
                                     Tag =/= Ctag
                             end, OutgoingUnsettledMap0),
    OutgoingPending = queue:filter(
                        fun(#pending_delivery{outgoing_unsettled = #outgoing_unsettled{consumer_tag = Tag}}) ->
                                Tag =/= Ctag;
                           (#credit_reply{ctag = Tag}) ->
                                Tag =/= Ctag;
                           (#pending_management_delivery{}) ->
                                true;
                           (#'v1_0.flow'{}) ->
                                true
                        end, OutgoingPending0),
    {OutgoingUnsettledMap, OutgoingPending}.

messages_received(Settled) ->
    rabbit_global_counters:messages_received(?PROTOCOL, 1),
    case Settled of
        true -> ok;
        false -> rabbit_global_counters:messages_received_confirm(?PROTOCOL, 1)
    end.

messages_delivered(Redelivered, QueueType) ->
    rabbit_global_counters:messages_delivered(?PROTOCOL, QueueType, 1),
    case Redelivered of
        true -> rabbit_global_counters:messages_redelivered(?PROTOCOL, QueueType, 1);
        false -> ok
    end.

messages_acknowledged(complete, QName, QS, MsgIds) ->
    case rabbit_queue_type:module(QName, QS) of
        {ok, QType} ->
            rabbit_global_counters:messages_acknowledged(?PROTOCOL, QType, length(MsgIds));
        _ ->
            ok
    end;
messages_acknowledged(_, _, _, _) ->
    ok.

publisher_or_consumer_deleted(#incoming_link{}) ->
    rabbit_global_counters:publisher_deleted(?PROTOCOL);
publisher_or_consumer_deleted(#outgoing_link{}) ->
    rabbit_global_counters:consumer_deleted(?PROTOCOL).

publisher_or_consumer_deleted(
  #state{incoming_links = NewIncomingLinks,
         outgoing_links = NewOutgoingLinks},
  #state{incoming_links = OldIncomingLinks,
         outgoing_links = OldOutgoingLinks}) ->
    if map_size(NewIncomingLinks) < map_size(OldIncomingLinks) ->
           rabbit_global_counters:publisher_deleted(?PROTOCOL);
       map_size(NewOutgoingLinks) < map_size(OldOutgoingLinks) ->
           rabbit_global_counters:consumer_deleted(?PROTOCOL);
       true ->
           ok
    end.

%% If we previously already sent a detach with an error condition, and the Detach we
%% receive here is therefore the client's reply, do not reply again with a 3rd detach.
detach_reply(Detach,
             #state{incoming_links = NewIncomingLinks,
                    outgoing_links = NewOutgoingLinks,
                    incoming_management_links = NewIncomingMgmtLinks,
                    outgoing_management_links = NewOutgoingMgmtLinks},
             #state{incoming_links = OldIncomingLinks,
                    outgoing_links = OldOutgoingLinks,
                    incoming_management_links = OldIncomingMgmtLinks,
                    outgoing_management_links = OldOutgoingMgmtLinks})
  when map_size(NewIncomingLinks) < map_size(OldIncomingLinks) orelse
       map_size(NewOutgoingLinks) < map_size(OldOutgoingLinks) orelse
       map_size(NewIncomingMgmtLinks) < map_size(OldIncomingMgmtLinks) orelse
       map_size(NewOutgoingMgmtLinks) < map_size(OldOutgoingMgmtLinks) ->
    [Detach];
detach_reply(_, _, _) ->
    [].

-spec maybe_detach_mgmt_link(link_handle(), state()) -> state().
maybe_detach_mgmt_link(
  HandleInt,
  State = #state{management_link_pairs = LinkPairs0,
                 incoming_management_links = IncomingLinks0,
                 outgoing_management_links = OutgoingLinks0,
                 outgoing_pending = Pending0}) ->
    case maps:take(HandleInt, IncomingLinks0) of
        {#management_link{name = Name}, IncomingLinks} ->
            Pair = #management_link_pair{outgoing_half = OutgoingHalf} = maps:get(Name, LinkPairs0),
            LinkPairs = case OutgoingHalf of
                            unattached ->
                                maps:remove(Name, LinkPairs0);
                            _ ->
                                maps:update(Name,
                                            Pair#management_link_pair{incoming_half = unattached},
                                            LinkPairs0)
                        end,
            State#state{incoming_management_links = IncomingLinks,
                        management_link_pairs = LinkPairs};
        error ->
            case maps:take(HandleInt, OutgoingLinks0) of
                {#management_link{name = Name}, OutgoingLinks} ->
                    Pair0 = #management_link_pair{incoming_half = IncomingHalf} = maps:get(Name, LinkPairs0),
                    Pair = Pair0#management_link_pair{outgoing_half = unattached,
                                                      pending_responses = 0,
                                                      flow_reply = none},
                    LinkPairs = case IncomingHalf of
                                    unattached ->
                                        maps:remove(Name, LinkPairs0);
                                    _ ->
                                        maps:update(Name, Pair, LinkPairs0)
                                end,
                    Pending = case Pair0 of
                                  #management_link_pair{pending_responses = 0} ->
                                      Pending0;
                                  #management_link_pair{} ->
                                      queue:filter(fun(#pending_management_delivery{link_name = N}) ->
                                                           N =/= Name;
                                                      (_) ->
                                                           true
                                                   end, Pending0)
                              end,
                    maybe_grant_mgmt_link_credit(
                      Pair, State#state{outgoing_management_links = OutgoingLinks,
                                        management_link_pairs = LinkPairs,
                                        outgoing_pending = Pending});
                error ->
                    State
            end
    end.

check_internal_exchange(#exchange{internal = true,
                                  name = XName}) ->
    link_error(?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS,
               "forbidden to publish to internal ~ts",
               [rabbit_misc:rs(XName)]);
check_internal_exchange(_) ->
    ok.

-spec check_resource_access(rabbit_types:r(exchange | queue),
                            rabbit_types:permission_atom(),
                            rabbit_types:user(),
                            permission_cache()) ->
    permission_cache().
check_resource_access(Resource, Perm, User, Cache) ->
    CacheElem = {Resource, Perm},
    case lists:member(CacheElem, Cache) of
        true ->
            Cache;
        false ->
            Context = #{},
            try rabbit_access_control:check_resource_access(User, Resource, Perm, Context) of
                ok ->
                    CacheTail = lists:sublist(Cache, ?MAX_PERMISSION_CACHE_SIZE - 1),
                    [CacheElem | CacheTail]
            catch
                exit:#amqp_error{name = access_refused,
                                 explanation = Msg} ->
                    protocol_error(?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS, "~ts", [Msg])
            end
    end.

-spec check_write_permitted_on_topics(
        rabbit_types:exchange(),
        rabbit_types:user(),
        [rabbit_types:routing_key(),...],
        topic_permission_cache()) ->
    topic_permission_cache().
check_write_permitted_on_topics(#exchange{type = topic} = Resource,
                                User, RoutingKeys, TopicPermCache) ->
    lists:foldl(
      fun(RoutingKey, Cache) ->
              check_topic_authorisation(Resource, User, RoutingKey, write, Cache)
      end, TopicPermCache, RoutingKeys);
check_write_permitted_on_topics(_, _, _, TopicPermCache) ->
    TopicPermCache.

-spec check_read_permitted_on_topic(
        rabbit_types:exchange(),
        rabbit_types:user(),
        rabbit_types:routing_key(),
        topic_permission_cache()) ->
    topic_permission_cache().
check_read_permitted_on_topic(Resource, User, RoutingKey, TopicPermCache) ->
    check_topic_authorisation(Resource, User, RoutingKey, read, TopicPermCache).

check_topic_authorisation(#exchange{type = topic,
                                    name = XName = #resource{virtual_host = VHost}},
                          User = #user{username = Username},
                          RoutingKey,
                          Permission,
                          Cache) ->
    Resource = XName#resource{kind = topic},
    CacheElem = {Resource, RoutingKey, Permission},
    case lists:member(CacheElem, Cache) of
        true ->
            Cache;
        false ->
            VariableMap = #{<<"vhost">> => VHost,
                            <<"username">> => Username},
            Context = #{routing_key => RoutingKey,
                        variable_map => VariableMap},
            try rabbit_access_control:check_topic_access(User, Resource, Permission, Context) of
                ok ->
                    CacheTail = lists:sublist(Cache, ?MAX_PERMISSION_CACHE_SIZE - 1),
                    [CacheElem | CacheTail]
            catch
                exit:#amqp_error{name = access_refused,
                                 explanation = Msg} ->
                    protocol_error(?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS, "~ts", [Msg])
            end
    end;
check_topic_authorisation(_, _, _, _, Cache) ->
    Cache.

recheck_authz(#state{incoming_links = IncomingLinks,
                     outgoing_links = OutgoingLinks,
                     permission_cache = Cache0,
                     cfg = #cfg{user = User}
                    } = State) ->
    ?LOG_DEBUG("rechecking link authorizations", []),
    Cache1 = maps:fold(
               fun(_Handle, #incoming_link{exchange = X}, Cache) ->
                       case X of
                           #exchange{name = XName} ->
                               check_resource_access(XName, write, User, Cache);
                           #resource{} = XName ->
                               check_resource_access(XName, write, User, Cache);
                           to ->
                               Cache
                       end
               end, Cache0, IncomingLinks),
    Cache2 = maps:fold(
               fun(_Handle, #outgoing_link{queue_name = QName}, Cache) ->
                       check_resource_access(QName, read, User, Cache)
               end, Cache1, OutgoingLinks),
    State#state{permission_cache = Cache2}.

check_user_id(Mc, User) ->
    case rabbit_access_control:check_user_id(Mc, User) of
        ok ->
            ok;
        {refused, Reason, Args} ->
            link_error(?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS, Reason, Args)
    end.

maps_update_with(Key, Fun, Init, Map) ->
    case Map of
        #{Key := Value} ->
            Map#{Key := Fun(Value)};
        _ ->
            Map#{Key => Init}
    end.

max_message_size({ulong, Size})
  when Size > 0 ->
    Size;
max_message_size(_) ->
    %% "If this field is zero or unset, there is no
    %% maximum size imposed by the link endpoint."
    unlimited.

check_paired({map, Properties}) ->
    case lists:any(fun({{symbol, <<"paired">>}, true}) ->
                           true;
                      (_) ->
                           false
                   end, Properties) of
        true ->
            ok;
        false ->
            error_property_paired_not_set()
    end;
check_paired(_) ->
    error_property_paired_not_set().

-spec error_property_paired_not_set() -> no_return().
error_property_paired_not_set() ->
    link_error(?V_1_0_AMQP_ERROR_INVALID_FIELD,
               "Link property 'paired' is not set to boolean value 'true'", []).

-spec exit_not_implemented(io:format()) -> no_return().
exit_not_implemented(Format) ->
    exit_not_implemented(Format, []).

-spec exit_not_implemented(io:format(), [term()]) -> no_return().
exit_not_implemented(Format, Args) ->
    link_error(?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED, Format, Args).

-spec error_not_found(rabbit_types:r(exchange | queue)) -> #'v1_0.error'{}.
error_not_found(Resource) ->
    Description = unicode:characters_to_binary("no " ++ rabbit_misc:rs(Resource)),
    #'v1_0.error'{
       condition = ?V_1_0_AMQP_ERROR_NOT_FOUND,
       description = {utf8, Description}}.

-spec link_error_not_found(rabbit_types:r(exchange | queue)) -> no_return().
link_error_not_found(Resource) ->
    link_error(?V_1_0_AMQP_ERROR_NOT_FOUND,
               "no ~ts",
               [rabbit_misc:rs(Resource)]).

is_valid_max(Val) ->
    is_integer(Val) andalso
    Val > 0 andalso
    Val =< ?UINT_MAX.

-spec list_local() -> [pid()].
list_local() ->
    pg:which_groups(pg_scope()).

%% Returns true if Pid is a local AMQP session process.
-spec is_local(pid()) -> boolean().
is_local(Pid) ->
    pg:get_local_members(pg_scope(), Pid) =/= [].

-spec pg_scope() -> atom().
pg_scope() ->
    Key = pg_scope_amqp_session,
    case persistent_term:get(Key, undefined) of
        undefined ->
            Val = rabbit:pg_local_scope(amqp_session),
            persistent_term:put(Key, Val),
            Val;
        Val ->
            Val
    end.

-spec cap_credit(rabbit_queue_type:credit(), pos_integer()) ->
    rabbit_queue_type:credit().
cap_credit(DesiredCredit, MaxCredit) ->
    min(DesiredCredit, MaxCredit).

format_status(
  #{state := #state{cfg = Cfg,
                    outgoing_pending = OutgoingPending,
                    remote_incoming_window = RemoteIncomingWindow,
                    remote_outgoing_window = RemoteOutgoingWindow,
                    next_incoming_id = NextIncomingId,
                    incoming_window = IncomingWindow,
                    next_outgoing_id = NextOutgoingId,
                    outgoing_delivery_id = OutgoingDeliveryId,
                    incoming_links = IncomingLinks,
                    outgoing_links = OutgoingLinks,
                    management_link_pairs = ManagementLinks,
                    incoming_management_links = IncomingManagementLinks,
                    outgoing_management_links = OutgoingManagementLinks,
                    control_link = ControlLink,
                    txn = Txn,
                    outgoing_unsettled_map = OutgoingUnsettledMap,
                    stashed_rejected = StashedRejected,
                    stashed_settled = StashedSettled,
                    stashed_down = StashedDown,
                    stashed_eol = StashedEol,
                    stashed_consumer_timeout = StashedConsumerTimeout,
                    queue_states = QueueStates,
                    permission_cache = PermissionCache,
                    topic_permission_cache = TopicPermissionCache}} = Status) ->
    State = #{cfg => Cfg,
              outgoing_pending => queue:len(OutgoingPending),
              remote_incoming_window => RemoteIncomingWindow,
              remote_outgoing_window => RemoteOutgoingWindow,
              next_incoming_id => NextIncomingId,
              incoming_window => IncomingWindow,
              next_outgoing_id => NextOutgoingId,
              outgoing_delivery_id => OutgoingDeliveryId,
              incoming_links => IncomingLinks,
              outgoing_links => OutgoingLinks,
              management_link_pairs => ManagementLinks,
              incoming_management_links => IncomingManagementLinks,
              outgoing_management_links => OutgoingManagementLinks,
              control_link => ControlLink,
              txn => Txn,
              outgoing_unsettled_map => OutgoingUnsettledMap,
              stashed_rejected => StashedRejected,
              stashed_settled => StashedSettled,
              stashed_down => StashedDown,
              stashed_eol => StashedEol,
              stashed_consumer_timeout => StashedConsumerTimeout,
              queue_states => rabbit_queue_type:format_status(QueueStates),
              permission_cache => PermissionCache,
              topic_permission_cache => TopicPermissionCache},
    maps:update(state, State, Status).

-spec info(pid()) ->
    {ok, rabbit_types:infos()} | {error, term()}.
info(Pid) ->
    try gen_server:call(Pid, infos) of
        Infos ->
            {ok, Infos}
    catch _:Reason ->
              {error, Reason}
    end.

%% Returns the pid of the connection the session belongs to.
-spec connection_pid(pid()) ->
    {ok, pid()} | {error, term()}.
connection_pid(Pid) ->
    try gen_server:call(Pid, connection_pid, ?CONNECTION_PID_TIMEOUT) of
        ReaderPid ->
            {ok, ReaderPid}
    catch _:Reason ->
              {error, Reason}
    end.

infos(#state{cfg = #cfg{channel_num = ChannelNum,
                        max_handle = MaxHandle},
             next_incoming_id = NextIncomingId,
             incoming_window = IncomingWindow,
             next_outgoing_id = NextOutgoingId,
             remote_incoming_window = RemoteIncomingWindow,
             remote_outgoing_window = RemoteOutgoingWindow,
             outgoing_unsettled_map = OutgoingUnsettledMap,
             incoming_links = IncomingLinks,
             outgoing_links = OutgoingLinks,
             incoming_management_links = IncomingManagementLinks,
             outgoing_management_links = OutgoingManagementLinks
            }) ->
    [
     {channel_number, ChannelNum},
     {handle_max, MaxHandle},
     {next_incoming_id, NextIncomingId},
     {incoming_window, IncomingWindow},
     {next_outgoing_id, NextOutgoingId},
     {remote_incoming_window, RemoteIncomingWindow},
     {remote_outgoing_window, RemoteOutgoingWindow},
     {outgoing_unsettled_deliveries, maps:size(OutgoingUnsettledMap)},
     {incoming_links,
      info_incoming_management_links(IncomingManagementLinks) ++
      info_incoming_links(IncomingLinks)},
     {outgoing_links,
      info_outgoing_management_links(OutgoingManagementLinks) ++
      info_outgoing_links(OutgoingLinks)}
    ].

info_incoming_management_links(Links) ->
    [info_incoming_link(Handle, Name, settled, ?MANAGEMENT_NODE_ADDRESS,
                        MaxMessageSize, DeliveryCount, Credit, 0)
     || Handle := #management_link{
                     name = Name,
                     max_message_size = MaxMessageSize,
                     delivery_count = DeliveryCount,
                     credit = Credit} <- Links].

info_incoming_links(Links) ->
    [info_incoming_link(Handle, Name, SndSettleMode, TargetAddress, MaxMessageSize,
                        DeliveryCount, Credit, maps:size(IncomingUnconfirmedMap))
     || Handle := #incoming_link{
                     name = Name,
                     snd_settle_mode = SndSettleMode,
                     target_address = TargetAddress,
                     max_message_size = MaxMessageSize,
                     delivery_count = DeliveryCount,
                     credit = Credit,
                     incoming_unconfirmed_map = IncomingUnconfirmedMap} <- Links].

info_incoming_link(Handle, LinkName, SndSettleMode, TargetAddress,
                   MaxMessageSize, DeliveryCount, Credit, UnconfirmedMessages) ->
    [{handle, Handle},
     {link_name, LinkName},
     {snd_settle_mode, SndSettleMode},
     {target_address, TargetAddress},
     {max_message_size, MaxMessageSize},
     {delivery_count, DeliveryCount},
     {credit, Credit},
     {unconfirmed_messages, UnconfirmedMessages}].

info_outgoing_management_links(Links) ->
    [info_outgoing_link(Handle, Name, ?MANAGEMENT_NODE_ADDRESS, <<>>,
                        true, MaxMessageSize, [], DeliveryCount, Credit, false)
     || Handle := #management_link{
                     name = Name,
                     max_message_size = MaxMessageSize,
                     delivery_count = DeliveryCount,
                     credit = Credit} <- Links].

info_outgoing_links(Links) ->
    [begin
         ConsumerTimeout = case ConsumerTimeoutLogLevel of
                               warning -> false;
                               debug -> true
                           end,
         info_outgoing_link(Handle, Name, SourceAddress, QueueNameBin,
                            SendSettled, MaxMessageSize, Filter,
                            DeliveryCount, Credit, ConsumerTimeout)
     end
     || Handle := #outgoing_link{
                     name = Name,
                     source_address = SourceAddress,
                     queue_name = #resource{name = QueueNameBin},
                     send_settled = SendSettled,
                     max_message_size = MaxMessageSize,
                     filter = Filter,
                     client_flow_ctl = #client_flow_ctl{
                                          delivery_count = DeliveryCount,
                                          credit = Credit},
                     timeout_log_level = ConsumerTimeoutLogLevel}
        <- Links].

info_outgoing_link(Handle, LinkName, SourceAddress, QueueNameBin, SendSettled,
                   MaxMessageSize, Filter, DeliveryCount, Credit,
                   ConsumerTimeout) ->
    [{handle, Handle},
     {link_name, LinkName},
     {source_address, SourceAddress},
     {queue_name, QueueNameBin},
     {send_settled, SendSettled},
     {max_message_size, MaxMessageSize},
     {filter, Filter},
     {delivery_count, DeliveryCount},
     {credit, Credit},
     {consumer_timeout, ConsumerTimeout}].

format_filter(undefined) ->
    [];
format_filter({map, KVList}) ->
    [[{name, Name},
      {descriptor, Descriptor},
      {value, format_filter_value(Value)}]
     || {{symbol, Name}, {described, {_Type, Descriptor}, Value}} <- KVList].

format_filter_value({list, List}) ->
    lists:map(fun format_filter_value/1, List);
format_filter_value({map, KVList}) ->
    [[{key, Key},
      {value, format_filter_value(Val)}]
     || {{_T, Key}, Val} <- KVList, is_binary(Key)];
format_filter_value({_Type, Val}) ->
    Val;
format_filter_value(Val) ->
    Val.

unwrap_simple_type(V = {list, _}) ->
    V;
unwrap_simple_type(V = {map, _}) ->
    V;
unwrap_simple_type(V = {array, _, _}) ->
    V;
unwrap_simple_type({_SimpleType, V}) ->
    V;
unwrap_simple_type(V) ->
    V.

%% rabbit_jms_topic is provided by the commercial rabbitmq_jms plugin
jms_topic(Function, Args) ->
    try apply(rabbit_jms_topic, Function, Args)
    catch error:undef -> {error, not_implemented}
    end.
