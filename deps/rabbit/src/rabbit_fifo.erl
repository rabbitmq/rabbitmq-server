%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved.
%% The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.
%% All rights reserved.
-module(rabbit_fifo).

-behaviour(ra_machine).

-compile(inline_list_funcs).
-compile(inline).
-compile({no_auto_import, [apply/3]}).
% elp:ignore W0048 (no_dialyzer_attribute)
-dialyzer({nowarn_function, convert_v9_to_v10/2}).
% elp:ignore W0048 (no_dialyzer_attribute)
-dialyzer(no_improper_lists).

-include("rabbit_queue_type.hrl").
-include("rabbit_fifo.hrl").
-include("mc.hrl").

-include_lib("kernel/include/logger.hrl").

-define(STATE, rabbit_fifo).
-define(DLX, rabbit_fifo_dlx).

-define(CONSUMER_PID(Pid), #consumer{cfg = #consumer_cfg{pid = Pid}}).
-define(CONSUMER_PRIORITY(P), #consumer{cfg = #consumer_cfg{priority = P}}).
-define(CONSUMER_TAG_PID(Tag, Pid),
        #consumer{cfg = #consumer_cfg{tag = Tag,
                                      pid = Pid}}).

-define(ENQ_OVERHEAD_B, 256).
-ifdef(TEST).
-define(SIZE(Msg),
        case mc:is(Msg) of
            true ->
                mc:size(Msg);
            false when is_binary(Msg) ->
                {0, byte_size(Msg)};
            false ->
                {0, erts_debug:size(Msg)}
        end).

-else.
-define(SIZE(Msg), mc:size(Msg)).
-endif.

-define(DEFAULT_PRIORITY, 4).
-define(MAX_PRIORITY, 31).
-define(DEFAULT_CONSUMER_TIMEOUT_MS, 1_800_000).
%% Maximum number of distinct annotation keys accepted into a message
%% header's `anns' from client-supplied `modified' disposition annotations.
%% Anns are merged into the replicated Ra machine state, so an unbounded
%% number of keys would let a consumer grow that state without limit.
-define(MAX_MSG_ANNS_SIZE, 32).
-define(MAX_TIMER_MS, 31_536_000_000).
%% The deferral token is exempt from ?MAX_MSG_ANNS_SIZE: should_delay/5
%% records it in #delayed.deferred from the raw, client-supplied Anns
%% regardless of the cap, and that entry can only be cleaned up by reading
%% the same token back from the stored header via get_deferral_token/1. If
%% the cap dropped the token, the #delayed.deferred entry it created would
%% never be found and removed, leaking without bound.
-define(DEFERRAL_TOKEN_ANN_KEY, <<"x-opt-deferral-token">>).
%% x-opt-delivery-time is the standard AMQP 1.0 annotation used alongside
%% the deferral token in the `modified' outcome, so it is also exempt from
%% the cap to keep being echoed back to the consumer on redelivery.
-define(DELIVERY_TIME_ANN_KEY, <<"x-opt-delivery-time">>).
-define(RESERVED_ANN_KEYS, [?DEFERRAL_TOKEN_ANN_KEY, ?DELIVERY_TIME_ANN_KEY]).

-export([
         %% ra_machine callbacks
         init/1,
         apply/3,
         live_indexes/1,
         snapshot_installed/4,
         state_enter/2,
         tick/2,
         overview/1,

         get_checked_out/4,
         %% versioning
         version/0,
         which_module/1,
         %% aux
         init_aux/1,
         handle_aux/5,
         %% exported for testability, the aux ingress state is otherwise opaque
         update_ingress/3,
         compute_ingress_rates/1,
         % queries
         query_messages_ready/1,
         query_messages_checked_out/1,
         query_messages_total/1,
         query_processes/1,
         query_waiting_consumers/1,
         query_consumer_count/1,
         query_consumers/1,
         query_stat/1,
         query_stat_dlx/1,
         query_single_active_consumer/1,
         query_in_memory_usage/1,
         query_peek/2,
         query_notify_decorators_info/1,
         usage/1,

         %% misc
         get_msg_header/1,
         get_header/2,
         annotate_msg/2,
         get_msg_from_cmd/1,

         %% protocol helpers
         make_enqueue/3,
         make_enqueue_old/3,
         make_register_enqueuer/1,
         make_checkout/3,
         make_settle/2,
         make_return/2,
         is_return/1,
         make_discard/2,
         make_credit/4,
         make_modify/5,
         make_purge/0,
         make_purge_nodes/1,
         make_update_config/1,
         make_garbage_collection/0,
         make_delayed/1,
         make_tx/2,
         make_tx_discharge/2,
         make_tx_prepare/1,
         query_txn_pending/2,
         query_txn_info/2,
         is_enqueue/1,
         txn_command/1,

         exec_read/3

        ]).

-ifdef(TEST).
-export([update_header/4,
         chunk_disk_msgs/3,
         smallest_raft_index/1,
         make_requeue/4]).
-endif.

-import(serial_number, [add/2, diff/2]).
-define(ENQ_V2, e).
%% A command for a resumable consumer from a process that is no longer the
%% consumer's, after another connection took the consumer over.
-define(IS_STALE_SENDER(Meta, Con),
        (is_map_key(resume, Con#consumer.cfg#consumer_cfg.meta) andalso
         element(1, map_get(reply_mode, Meta)) =:= notify andalso
         element(3, map_get(reply_mode, Meta)) =/= Con#consumer.cfg#consumer_cfg.pid)).

%% command records representing all the protocol actions that are supported
-record(enqueue, {pid :: option(pid()),
                  seq :: option(msg_seqno()),
                  msg :: raw_msg()}).
-record(?ENQ_V2, {seq :: option(msg_seqno()),
                  msg :: raw_msg(),
                  size :: {MetadataSize :: non_neg_integer(),
                           PayloadSize :: non_neg_integer()}}).
-record(requeue, {consumer_key :: consumer_key(),
                  msg_id :: msg_id(),
                  index :: ra:index(),
                  header :: msg_header(),
                  msg :: raw_msg()}).
-record(register_enqueuer, {pid :: pid()}).
-record(checkout, {consumer_id :: consumer_id(),
                   spec :: checkout_spec(),
                   meta :: consumer_meta()}).
-record(settle, {consumer_key :: consumer_key(),
                 msg_ids :: [msg_id()]}).
-record(return, {consumer_key :: consumer_key(),
                 msg_ids :: [msg_id()]}).
-record(discard, {consumer_key :: consumer_key(),
                  msg_ids :: [msg_id()]}).
-record(credit, {consumer_key :: consumer_key(),
                 credit :: non_neg_integer(),
                 delivery_count :: rabbit_queue_type:delivery_count(),
                 drain :: boolean()}).
-record(modify, {consumer_key :: consumer_key(),
                 msg_ids :: [msg_id()],
                 delivery_failed :: boolean(),
                 undeliverable_here :: boolean(),
                 annotations :: mc:annotations()}).
-record(purge, {}).
-record(purge_nodes, {nodes :: [node()]}).
-record(update_config, {config :: config()}).
-record(garbage_collection, {}).
-type delayed_op() :: {retry, all | non_neg_integer()}
                    | {assign_deferred, consumer_key(), [binary()]}.
-record(delayed_cmd, {op :: delayed_op()}).
%% A transactional enqueue or settlement of AMQP 1.0 transactions, wrapping
%% the unchanged command.
-record(tx, {txn_id :: rabbit_txn_log:txn_id(),
             cmd :: protocol()}).
-record(tx_discharge, {txn_id :: rabbit_txn_log:txn_id(),
                       outcome :: rabbit_queue_type:txn_outcome()}).
%% Detaches the pending work of a prepared XA branch from its owner.
-record(tx_prepare, {txn_id :: rabbit_txn_log:txn_id()}).

-opaque protocol() ::
    #enqueue{} |
    #?ENQ_V2{} |
    #requeue{} |
    #register_enqueuer{} |
    #checkout{} |
    #settle{} |
    #return{} |
    #discard{} |
    #credit{} |
    #modify{} |
    #purge{} |
    #purge_nodes{} |
    #update_config{} |
    #garbage_collection{} |
    #delayed_cmd{} |
    #tx{} |
    #tx_discharge{} |
    #tx_prepare{}.

-type command() :: protocol() |
                   rabbit_fifo_dlx:protocol() |
                   ra_machine:builtin_command().
%% all the command types supported by ra fifo

-type client_msg() :: delivery().
%% the messages `rabbit_fifo' can send to consumers.

-opaque state() :: #?STATE{}.

-export_type([protocol/0,
              delivery/0,
              command/0,
              credit_mode/0,
              consumer_meta/0,
              consumer_id/0,
              consumer_key/0,
              client_msg/0,
              msg/0,
              msg_id/0,
              msg_seqno/0,
              delivery_msg/0,
              state/0,
              config/0,
              delayed_op/0]).

-spec init(config()) -> state().
init(#{name := Name, queue_resource := Resource} = Conf) ->
    update_config(Conf, #?STATE{cfg = #cfg{name = Name,
                                           resource = Resource}}).

update_config(Conf, State) ->
    DLH = maps:get(dead_letter_handler, Conf, undefined),
    % BLH = maps:get(become_leader_handler, Conf, undefined),
    Overflow = maps:get(overflow_strategy, Conf, drop_head),
    MaxLength = maps:get(max_length, Conf, undefined),
    MaxBytes = maps:get(max_bytes, Conf, undefined),
    DeliveryLimit = case maps:get(delivery_limit, Conf, undefined) of
                        DL when is_number(DL) andalso
                                DL < 0 ->
                            undefined;
                        DL ->
                            DL
                    end,

    AcquiredLimit = maps:get(acquired_limit, Conf, undefined),
    Expires = maps:get(expires, Conf, undefined),
    MsgTTL = maps:get(msg_ttl, Conf, undefined),
    ConsumerStrategy = case maps:get(single_active_consumer_on, Conf, false) of
                           true ->
                               single_active;
                           false ->
                               competing
                       end,
    DisconnectedTimeout = maps:get(consumer_disconnected_timeout, Conf, 60_000),
    DelayedRetry = maps:get(delayed_retry, Conf, disabled),
    ResumeMax = maps:get(consumer_resume_timeout_max, Conf, 0),
    Cfg = State#?STATE.cfg,
    Resume = State#?STATE.resume,

    %% Only set last_active from 'created' during init, not during config updates.
    %% If last_active is already set, preserve it to avoid resetting queue TTL.
    LastActive = case State#?STATE.last_active of
                     undefined ->
                         maps:get(created, Conf, undefined);
                     Existing ->
                         Existing
                 end,
    State#?STATE{cfg = Cfg#cfg{dead_letter_handler = DLH,
                               overflow_strategy = Overflow,
                               max_length = MaxLength,
                               max_bytes = MaxBytes,
                               consumer_strategy = ConsumerStrategy,
                               delivery_limit = DeliveryLimit,
                               acquired_limit = AcquiredLimit,
                               expires = Expires,
                               msg_ttl = MsgTTL,
                               consumer_disconnected_timeout = DisconnectedTimeout,
                               delayed_retry = DelayedRetry},
                 last_active = LastActive,
                 resume = Resume#resume{timeout_max = ResumeMax}}.

% msg_ids are scoped per consumer
-spec apply(ra_machine:command_meta_data(), command(), state()) ->
    {state(), ra_machine:reply(), ra_machine:effects() | ra_machine:effect()} |
    {state(), ra_machine:reply()}.
apply(Meta, {machine_version, FromVersion, ToVersion}, VXState) ->
    %% machine version upgrades cant be done in apply_
    State = convert(Meta, FromVersion, ToVersion, VXState),
    {State, ok, [{aux, {dlx, setup}}]};
apply(#{system_time := Ts} = Meta, Cmd,
      #?STATE{reclaimable_bytes = ReclBytes} = State) ->
    %% Add estimated reclaimable bytes.
    %% This is the simplest way to record the reclaimable bytes for most
    %% commands but it is a bit more garbage-y as almost always creates a
    %% new state copy before even processing the command.
    Bytes = estimate_reclaimable_size(Cmd),
    apply_(Meta, Cmd, State#?STATE{reclaimable_bytes = ReclBytes + Bytes,
                                   last_command_time = Ts}).

apply_(Meta, #enqueue{pid = From, seq = Seq,
                      msg = RawMsg}, State00) ->
    apply_enqueue(Meta, From, Seq, RawMsg, message_size(RawMsg), State00);
apply_(#{reply_mode := {notify, _Corr, EnqPid}} = Meta,
      #?ENQ_V2{seq = Seq, msg = RawMsg, size = Size}, State00) ->
    apply_enqueue(Meta, EnqPid, Seq, RawMsg, Size, State00);
apply_(Meta, #?ENQ_V2{seq = Seq, msg = RawMsg, size = Size}, State00) ->
    %% untracked
    apply_enqueue(Meta, undefined, Seq, RawMsg, Size, State00);
apply_(_Meta, #register_enqueuer{pid = Pid},
      #?STATE{enqueuers = Enqueuers0,
              cfg = #cfg{overflow_strategy = Overflow}} = State0) ->
    State = case maps:is_key(Pid, Enqueuers0) of
                true ->
                    %% if the enqueuer exits just echo the overflow state
                    State0;
                false ->
                    State0#?STATE{enqueuers = Enqueuers0#{Pid => #enqueuer{}}}
            end,
    Res = case is_over_limit(State) of
              true when Overflow == reject_publish ->
                  reject_publish;
              _ ->
                  ok
          end,
    {State, Res, [{monitor, process, Pid}]};
apply_(Meta, #settle{msg_ids = MsgIds,
                     consumer_key = Key},
      #?STATE{consumers = Consumers} = State0) ->
    case find_consumer(Key, Consumers) of
        {_, Con0} when ?IS_STALE_SENDER(Meta, Con0) ->
            {State0, ok};
        {ConsumerKey, Con0} ->
            %% find_consumer/2 returns the actual consumer key even if
            %% if id was passed instead for example
            complete_and_checkout(Meta, MsgIds, ConsumerKey,
                                  Con0, [], State0);
        _ ->
            handle_waiting_timedout_consumers(Meta, Key, MsgIds, State0)
    end;
apply_(Meta, #discard{consumer_key = ConsumerKey,
                      msg_ids = MsgIds},
      #?STATE{consumers = Consumers } = State0) ->
    case find_consumer(ConsumerKey, Consumers) of
        {_, Con} when ?IS_STALE_SENDER(Meta, Con) ->
            {State0, ok};
        {ActualConsumerKey, #consumer{} = Con} ->
            discard(Meta, MsgIds, ActualConsumerKey, Con, true, #{}, State0);
        _ ->
            handle_waiting_timedout_consumers(Meta, ConsumerKey,
                                              MsgIds, State0)
    end;
apply_(Meta, #return{consumer_key = ConsumerKey,
                     msg_ids = MsgIds},
       #?STATE{consumers = Cons} = State) ->
    case find_consumer(ConsumerKey, Cons) of
        {_, Consumer} when ?IS_STALE_SENDER(Meta, Consumer) ->
            {State, ok};
        {ActualConsumerKey, Consumer} ->
            return(Meta, ActualConsumerKey, Consumer, MsgIds, false,
                   #{}, [], State);
        _ ->
            handle_waiting_timedout_consumers(Meta, ConsumerKey, MsgIds, State)
    end;
apply_(Meta, #modify{consumer_key = ConsumerKey,
                     delivery_failed = DeliveryFailed,
                     undeliverable_here = UndelHere,
                     annotations = Anns,
                     msg_ids = MsgIds},
       #?STATE{consumers = Cons} = State) ->
    case find_consumer(ConsumerKey, Cons) of
        {_, Consumer} when ?IS_STALE_SENDER(Meta, Consumer) ->
            {State, ok};
        {ActualConsumerKey, Consumer}
          when UndelHere == false ->
            return(Meta, ActualConsumerKey, Consumer, MsgIds, DeliveryFailed,
                   Anns, [], State);
        {ActualConsumerKey, Consumer}
          when UndelHere == true ->
            discard(Meta, MsgIds, ActualConsumerKey,
                    Consumer, DeliveryFailed, Anns, State);
        _ ->
            handle_waiting_timedout_consumers(Meta, ConsumerKey, MsgIds, State)
    end;
apply_(#{index := Idx} = Meta,
      #requeue{consumer_key = ConsumerKey,
               msg_id = MsgId,
               header = Header0},
      #?STATE{consumers = Cons,
              messages = Messages} = State00) ->
    %% the actual consumer key was looked up in the aux handler so we
    %% dont need to use find_consumer/2 here
    case Cons of
        #{ConsumerKey := #consumer{checked_out = Checked0} = Con0}
          when is_map_key(MsgId, Checked0) ->
            %% construct a message with the current raft index
            %% and update acquired count before adding it to the message queue
            Header = update_header(acquired_count, fun incr/1, 1, Header0),
            State0 = add_bytes_return(Header, State00),
            Con = Con0#consumer{checked_out = maps:remove(MsgId, Checked0),
                                credit = increase_credit(Con0, 1)},
            State1 = State0#?STATE{messages = rabbit_fifo_pq:in(?DEFAULT_PRIORITY,
                                                                ?MSG(Idx, Header),
                                                                Messages)},
            State2 = update_or_remove_con(Meta, ConsumerKey, Con, State1),
            {State3, Effects} = activate_next_consumer({State2, []}),
            checkout(Meta, State0, State3, Effects);
        _ ->
            {State00, ok, []}
    end;
apply_(Meta, #credit{consumer_key = ConsumerKey} = Credit,
      #?STATE{consumers = Cons} = State) ->
    case Cons of
        #{ConsumerKey := #consumer{status = {detached, _, _}}} ->
            {State, ok};
        #{ConsumerKey := Con} when ?IS_STALE_SENDER(Meta, Con) ->
            {State, ok};
        #{ConsumerKey := Con} ->
            credit_active_consumer(Meta, Credit, Con, State);
        _ ->
            case lists:keytake(ConsumerKey, 1, State#?STATE.waiting_consumers) of
                {value, {_, Con}, Waiting} ->
                    credit_inactive_consumer(Credit, Con, Waiting, State);
                false ->
                    %% credit for unknown consumer - just ignore
                    {State, ok}
            end
    end;
apply_(_, #checkout{spec = {dequeue, _}},
      #?STATE{cfg = #cfg{consumer_strategy = single_active}} = State0) ->
    {State0, {error, {unsupported, single_active_consumer}}};
apply_(#{index := Index,
         system_time := Ts,
         from := From} = Meta,
       #checkout{spec = {dequeue, Settlement},
                 meta = ConsumerMeta,
                 consumer_id = ConsumerId},
       #?STATE{consumers = Consumers} = State00) ->
    %% dequeue always updates last_active
    State0 = State00#?STATE{last_active = Ts},
    %% all dequeue operations result in keeping the queue from expiring
    Exists = find_consumer(ConsumerId, Consumers) /= undefined,
    case messages_ready(State0) of
        0 ->
            {State0, {dequeue, empty}, []};
        _ when Exists ->
            %% a dequeue using the same consumer_id isn't possible at this point
            {State0, {dequeue, empty}};
        _ ->
            Timeout = get_consumer_timeout(ConsumerMeta, State00),
            {_, State1} = update_consumer(Meta, ConsumerId, ConsumerId,
                                          ConsumerMeta,
                                          {once, {simple_prefetch, 1}}, 0,
                                          Timeout, State0),
            case checkout_one(Meta, false, State1, []) of
                {success, _, MsgId, Msg, _ExpiredMsg, State2, Effects0} ->
                    RaftIdx = get_msg_idx(Msg),
                    Header = get_msg_header(Msg),
                    {State4, Effects1} =
                        case Settlement of
                            unsettled ->
                                {_, Pid} = ConsumerId,
                                {State2, [{monitor, process, Pid} | Effects0]};
                            settled ->
                                %% immediately settle the checkout
                                {State3, _, SettleEffects} =
                                    apply(Meta,
                                          make_settle(ConsumerId, [MsgId]),
                                          State2),
                                {State3, SettleEffects ++ Effects0}
                        end,
                    Effects2 = [reply_log_effect(RaftIdx, MsgId, Header,
                                                 messages_ready(State4), From)
                                | Effects1],
                    {State, Effects} = evaluate_limit(Index, State0,
                                                      State4, Effects2),
                    {State,  '$ra_no_reply', Effects};
                {nochange, _ExpiredMsg = true, State2, Effects0} ->
                    %% All ready messages expired.
                    State3 = State2#?STATE{consumers =
                                           maps:remove(ConsumerId,
                                                       State2#?STATE.consumers)},
                    {State, Effects} = evaluate_limit(Index, State0,
                                                      State3, Effects0),
                    {State, {dequeue, empty}, Effects}
            end
    end;
apply_(Meta, #checkout{spec = detach,
                       consumer_id = ConsumerId} = Cmd, State0) ->
    case consumer_key_from_id(ConsumerId, State0) of
        {ok, ConsumerKey} ->
            case State0#?STATE.consumers of
                #{ConsumerKey := #consumer{} = Con} ->
                    case is_resumable(Con) of
                        true ->
                            {State, Effects} = detach_consumer(Meta, ConsumerKey,
                                                               Con, State0, []),
                            {State, {ok, consumer_cancel_info(ConsumerKey, State)},
                             Effects};
                        false ->
                            apply_(Meta, Cmd#checkout{spec = remove}, State0)
                    end;
                _ ->
                    apply_(Meta, Cmd#checkout{spec = remove}, State0)
            end;
        error ->
            {State0, {error, consumer_not_found}, []}
    end;
apply_(Meta, #checkout{spec = Spec,
                       consumer_id = ConsumerId}, State0)
  when Spec == cancel orelse
       Spec == remove ->
    case consumer_key_from_id(ConsumerId, State0) of
        {ok, ConsumerKey} ->
            {State1, Effects1} = activate_next_consumer(
                                   cancel_consumer(Meta, ConsumerKey,
                                                   State0, [], Spec)),
            Reply = {ok, consumer_cancel_info(ConsumerKey, State1)},
            {State, _, Effects} = checkout(Meta, State0, State1, Effects1),

            {State, Reply, Effects};
        error ->
            {State0, {error, consumer_not_found}, []}
    end;
apply_(#{index := Idx} = Meta,
       #checkout{spec = Spec0,
                 meta = ConsumerMeta0,
                 consumer_id = {_, Pid} = ConsumerId}, State0) ->
    %% might be better to check machine_version
    IsV4 = tuple_size(Spec0) == 2,
    %% normalise spec format
    Spec = case Spec0 of
               {_, _} ->
                   Spec0;
               {Life, Prefetch, simple_prefetch} ->
                   {Life, {simple_prefetch, Prefetch}};
               {Life, _Credit, credited} ->
                   {Life, credited}
           end,
    Recover = maps:get(recover, ConsumerMeta0, undefined),
    ConsumerMeta1 = maps:remove(recover, ConsumerMeta0),
    Priority = get_consumer_priority(ConsumerMeta1),
    Timeout = get_consumer_timeout(ConsumerMeta1, State0),
    ConsumerMeta = accept_resume(ConsumerMeta1, Timeout, State0),
    case find_resumable(ConsumerMeta, State0) of
        {ok, ResumeKey} ->
            resume_consumer(Meta, ResumeKey, ConsumerId, ConsumerMeta, Spec,
                            Priority, Timeout, Recover, State0);
        error ->
            ConsumerKey = case consumer_key_from_id(ConsumerId, State0) of
                              {ok, K} ->
                                  K;
                              error when IsV4 ->
                                  %% if the consumer does not already exist use
                                  %% the raft index as it's unique identifier in
                                  %% future settle, credit, return and discard
                                  %% operations
                                  Idx;
                              error ->
                                  ConsumerId
                          end,
            {Consumer, State1} = update_consumer(Meta, ConsumerKey, ConsumerId,
                                                 ConsumerMeta, Spec, Priority,
                                                 Timeout, State0),
            {State2, Effs} = activate_next_consumer(
                               register_resume_id(ConsumerKey, ConsumerMeta,
                                                  State1), []),

            %% reply with a consumer infos
            Reply = {ok, resume_info(ConsumerMeta,
                                     consumer_info(ConsumerKey, Consumer, State2))},
            checkout(Meta, State0, State2, [{monitor, process, Pid} | Effs], Reply)
    end;
apply_(#{index := Index}, #purge{},
       #?STATE{messages_total = Total,
               delayed = #delayed{tree = Tree},
               consumers = Consumers,
               waiting_consumers = Waiting,
               dlx = DlxState} = State0) ->
    NumReady = messages_ready(State0),
    {NumDlx, _} = dlx_stat(DlxState),
    DelayedLen = gb_trees:size(Tree),
    NumPurged = NumReady + DelayedLen + NumDlx,
    State1 = State0#?STATE{messages = rabbit_fifo_pq:new(),
                           messages_total = Total - NumReady - DelayedLen,
                           returns = lqueue:new(),
                           delayed = #delayed{},
                           %% the parked messages the claims pointed at are
                           %% gone, so drop the claims with them
                           consumers = maps:map(
                                         fun(_, C) ->
                                                 C#consumer{deferred_claims = #{}}
                                         end, Consumers),
                           waiting_consumers =
                               [{K, C#consumer{deferred_claims = #{}}}
                                || {K, C} <- Waiting],
                           dlx = dlx_purge(DlxState),
                           msg_bytes_enqueue = 0,
                           claimed_consumers = #{}
                          },
    Effects0 = [{aux, force_checkpoint}, garbage_collection],
    Reply = {purge, NumPurged},
    {State, Effects} = evaluate_limit(Index, State0, State1, Effects0),
    {State, Reply, Effects};
apply_(#{index := _Idx}, #garbage_collection{}, State) ->
    {State, ok, [{aux, garbage_collection}]};
apply_(#{system_time := Ts} = Meta, #delayed_cmd{op = {retry, Mode}},
       #?STATE{delayed = Delayed0, returns = Returns0} = State0) ->
    {Msgs, Delayed} = take_delayed_for_retry(Mode, Ts, Delayed0),
    NumRetried = length(Msgs),
    Returns = lists:foldl(fun lqueue:in/2, Returns0, Msgs),
    State1 = State0#?STATE{delayed = Delayed, returns = Returns},
    checkout(Meta, State0, State1, [], {ok, NumRetried});
apply_(Meta, #delayed_cmd{op = {assign_deferred, ConsumerKey, Tokens}},
       #?STATE{delayed = Delayed0,
               consumers = Consumers0,
               waiting_consumers = Waiting0} = State0) ->
    %% Claiming only moves the tokens' keys out of the shared deferred map
    %% and onto the consumer. The messages stay parked in #delayed.tree and
    %% are delivered from the claim by checkout/4 as credit allows, which is
    %% why this command does not need to know anything about link credit.
    case Consumers0 of
        #{ConsumerKey := Con0} ->
            {Claims, Delayed} = claim_deferred(Tokens, Delayed0),
            Con = add_deferred_claims(Claims, Con0),
            State1 = State0#?STATE{delayed = Delayed,
                                   consumers = maps:update(ConsumerKey, Con,
                                                           Consumers0),
                                   claimed_consumers =
                                     note_claimed(ConsumerKey, Con, State0)},
            checkout(Meta, State0, State1, []);
        _ ->
            case lists:keytake(ConsumerKey, 1, Waiting0) of
                {value, {_, Con0}, Waiting1} ->
                    %% An inactive single active consumer keeps its claims
                    %% until it is activated.
                    {Claims, Delayed} = claim_deferred(Tokens, Delayed0),
                    Con = add_deferred_claims(Claims, Con0),
                    Waiting = add_waiting({ConsumerKey, Con}, Waiting1),
                    {State0#?STATE{delayed = Delayed,
                                   waiting_consumers = Waiting,
                                   claimed_consumers =
                                     note_claimed(ConsumerKey, Con, State0)},
                     ok, []};
                false ->
                    %% Claim for an unknown consumer, just ignore.
                    {State0, ok, []}
            end
    end;
apply_(Meta, {timeout, expire_msgs}, State) ->
    apply_(Meta, {timeout, {expire_msgs, shallow}}, State);
apply_(#{system_time := Ts} = Meta,
       {timeout, {expire_msgs, shallow}}, State0) ->
    {State, Effects} = expire_shallow(Ts, State0),
    checkout(Meta, State0, State, Effects);
apply_(#{system_time := Ts} = Meta,
       {down, Pid, noconnection},
       #?STATE{consumers = Cons0,
               enqueuers = Enqs0} = State0) ->

    %% A node has been disconnected. This doesn't necessarily mean that
    %% any processes on this node are down, they _may_ come back so here
    %% we just mark them as suspected (effectively deactivated)
    %% and return all checked out messages to the main queue for delivery to any
    %% live consumers

    Node = node(Pid),

    DisconnectedTimeout = State0#?STATE.cfg#cfg.consumer_disconnected_timeout,
    {Cons, Effects1} =
        maps:fold(
          fun(CKey, #consumer{cfg = #consumer_cfg{pid = P}} = C0,
              {Cns0, Eff}) when P =:= Pid ->
                  case is_resumable(C0) of
                      true ->
                          %% detached below, like after any other down
                          {Cns0, Eff};
                      false ->
                          C = update_consumer_status(suspected_down, C0),
                          Eff0 = [{timer, {consumer_disconnected_timeout, CKey},
                                   DisconnectedTimeout} | Eff],
                          Eff1 = consumer_update_active_effects(State0, C, false,
                                                                suspected_down,
                                                                Eff0),
                          {Cns0#{CKey => C}, Eff1}
                  end;
             (_, _, St) ->
                  St
          end, {Cons0, []}, maps:iterator(Cons0, ordered)),
    Enqs = case Enqs0 of
               #{Pid := E} ->
                   Enqs0#{Pid := E#enqueuer{status = suspected_down}};
               _ ->
                   Enqs0
           end,

    WaitingConsumers = update_waiting_consumer_status(Pid, State0,
                                                      suspected_down),
    %% The owner may have committed before it got disconnected.
    {State1, TxnEffects} = txn_owner_down(Pid, suspected_down,
                                          State0#?STATE{enqueuers = Enqs,
                                                        waiting_consumers = WaitingConsumers,
                                                        consumers = Cons,
                                                        last_active = Ts}),
    {State, DetachEffects} =
        lists:foldl(fun(CKey, {S, E}) ->
                            case S#?STATE.consumers of
                                #{CKey := #consumer{status = {detached, _, _}}} ->
                                    {S, E};
                                #{CKey := Con} ->
                                    detach_consumer(Meta, CKey, Con, S, E)
                            end
                    end, {State1, []},
                    [K || K := #consumer{cfg = #consumer_cfg{pid = P}} = C
                              <- Cons0, P =:= Pid, is_resumable(C)]),
    % Monitor the node so that we can "unsuspect" these processes when the node
    % comes back, then re-issue all monitors and discover the final fate of
    % these processes
    Effects = [{monitor, node, Node} | TxnEffects ++ Effects1 ++ DetachEffects],
    checkout(Meta, State0, State, Effects);
apply_(#{system_time := Ts} = Meta, {timeout, {consumer_resume_timeout, CKey}},
       #?STATE{consumers = Consumers} = State0) ->
    case Consumers of
        #{CKey := #consumer{status = {detached, ExpiresAt, _}}}
          when Ts >= ExpiresAt ->
            {State1, Effects1} = cancel_consumer(Meta, CKey, State0, [], down),
            checkout(Meta, State0, State1, Effects1);
        #{CKey := #consumer{status = {detached, ExpiresAt, _}}} ->
            {State0, ok, [resume_timer(CKey, ExpiresAt)]};
        _ ->
            {State0, ok}
    end;
apply_(Meta, {timeout, {consumer_disconnected_timeout, CKey}},
       #?STATE{cfg = #cfg{consumer_strategy = competing},
               consumers = Consumers} = State0) ->

    case find_consumer(CKey, Consumers) of
        {_CKey, #consumer{status = {suspected_down, _}} = Consumer} ->
            %% the consumer is still suspected and has timed out
            %% return all messages
            {State1, Effects0} = return_all(Meta, State0, [], CKey,
                                            Consumer, false),
            %% also release any deferred claims this consumer is holding:
            %% otherwise a token stays stuck on this entry until a genuine
            %% down arrives, which may never happen if the client
            %% reconnects as a new consumer instead
            %%
            %% `return_all/6' can already have removed the consumer here: a
            %% `once' lifetime consumer with no credit left and nothing else
            %% checked out is dropped by `update_or_remove_con/4', which
            %% already releases its deferred claims
            State2 = case State1#?STATE.consumers of
                        #{CKey := Con1} ->
                            release_deferred_claims(CKey, Con1, State1);
                        _ ->
                            State1
                    end,

            checkout(Meta, State0, State2, Effects0);
        _ ->
            {State0, []}
    end;
apply_(#{system_time := Ts} = Meta,
       {timeout, {consumer_disconnected_timeout, CKey}},
       #?STATE{cfg = #cfg{consumer_strategy = single_active},
               waiting_consumers = Waiting0,
               consumers = Consumers} = State0) ->

    case find_consumer(CKey, Consumers) of
        {_CKey, #consumer{status = {suspected_down, Status}} = Consumer0} ->
            %% the consumer is still suspected and has timed out
            %% return all messages
            %% A waiting consumer holds no messages, so the messages with a
            %% pending settlement move into their transactions.
            {Consumer, State01} = orphan_settling(CKey, Consumer0, false, State0),
            {State1, Effects0} = return_all(Meta, State01, [], CKey,
                                            Consumer, false),
            {Waiting, State1b} =
                case State1#?STATE.consumers of
                    #{CKey := C} when Status =/= cancelled ->
                        {Waiting0 ++
                         [{CKey, C#consumer{status = {suspected_down, up}}}],
                         State1};
                    #{CKey := C} ->
                        %% the consumer is dropped rather than moved to
                        %% waiting, so any deferral claims it still holds
                        %% must go back to the shared deferred map
                        {Waiting0, release_deferred_claims(CKey, C, State1)};
                    _ ->
                        {Waiting0, State1}
                end,
            State2 = State1b#?STATE{consumers =
                                        maps:remove(CKey,
                                                    State1b#?STATE.consumers),
                                    waiting_consumers = Waiting,
                                    last_active = Ts},
            {State, Effects1} = activate_next_consumer(State2, Effects0),
            checkout(Meta, State0, State, Effects1);
        _ ->
            {State0, []}
    end;
apply_(Meta, {down, Pid, _Info}, State0) ->
    {State1, Effects1} = activate_next_consumer(handle_down(Meta, Pid, State0)),
    checkout(Meta, State0, State1, Effects1);
apply_(Meta, {nodeup, Node}, #?STATE{consumers = Cons0,
                                     enqueuers = Enqs0} = State0) ->
    %% A node we are monitoring has come back.
    %% If we have suspected any processes of being
    %% down we should now re-issue the monitors for them to detect if they're
    %% actually down or not
    %% send leader change events to all disconnected enqueuers to prompt them
    %% to resend any messages stuck during disconnection,
    %% ofc it may not be a leader change per se but it has the same effect
    Effects00 = lists:flatten([[{monitor, process, P},
                                {send_msg, P, leader_change, ra_event}]
                               || P <- suspected_pids_for(Node, State0)]),
    %% The session of a consumer that was detached on `noconnection' may still
    %% be running. It resumes the link like after any other detach.
    #?STATE{cfg = #cfg{resource = QName}} = State0,
    Effects0 = [{send_msg, P, {consumer_detached, QName, Tag}, ra_event}
                || _ := #consumer{cfg = #consumer_cfg{pid = P, tag = Tag},
                                  status = {detached, _, _}} <- Cons0,
                   node(P) =:= Node] ++ Effects00,

    Enqs1 = maps:map(fun(P, E) when node(P) =:= Node ->
                             E#enqueuer{status = up};
                        (_, E) -> E
                     end, Enqs0),

    ConsumerUpdateActiveFun = consumer_active_flag_update_function(State0),
    %% mark all consumers as up
    {State1, Effects1} =
        maps:fold(
          fun(ConsumerKey,
              #consumer{cfg = #consumer_cfg{pid = P},
                        status = {suspected_down, _}} = C0,
              {SAcc, EAcc0})
                when node(P) =:= Node ->
                  #consumer{status = NextStatus} = C =
                      update_consumer_status(up, C0),
                  EAcc1 = ConsumerUpdateActiveFun(SAcc, ConsumerKey,
                                                  C0, true, NextStatus, EAcc0),
                  %% cancel timers
                  EAcc = [{timer,
                           {consumer_disconnected_timeout, ConsumerKey},
                           infinity} | EAcc1],

                  {update_or_remove_con(Meta, ConsumerKey, C, SAcc), EAcc};
             (_, _, Acc) ->
                  Acc
          end, {State0, Effects0}, maps:iterator(Cons0, ordered)),
    Waiting = update_waiting_consumer_status(Node, State1, up),
    {State2, TxnEffects} = txn_owners_up(Node, State1#?STATE{enqueuers = Enqs1,
                                                             waiting_consumers = Waiting}),
    {State, Effects} = activate_next_consumer(State2, TxnEffects ++ Effects1),
    checkout(Meta, State0, State, Effects);
apply_(_, {nodedown, _Node}, State) ->
    {State, ok};
apply_(Meta, #purge_nodes{nodes = Nodes}, State0) ->
    {State1, Effects} = lists:foldl(fun(Node, {S, E}) ->
                                           purge_node(Meta, Node, S, E)
                                   end, {State0, []}, Nodes),
    State = State1#?STATE{
        ingress_bytes_by_node =
            maps:without(Nodes, State1#?STATE.ingress_bytes_by_node)},
    {State, ok, Effects};
apply_(Meta,
       #update_config{config = #{} = Conf},
       #?STATE{cfg = #cfg{dead_letter_handler = OldDLH,
                          resource = QRes},
               dlx = DlxState0} = State0) ->
    NewDLH = maps:get(dead_letter_handler, Conf, OldDLH),
    {DlxState, Effects0} = update_config(OldDLH, NewDLH, QRes,
                                         DlxState0),
    State1 = update_config(Conf, State0#?STATE{dlx = DlxState}),
    checkout(Meta, State0, State1, Effects0);
apply_(Meta, {dlx, _} = Cmd,
       #?STATE{cfg = #cfg{dead_letter_handler = DLH},
               reclaimable_bytes = ReclaimableBytes0,
               dlx = DlxState0} = State0) ->
    {DlxState, ReclaimableBytes, Effects0} =
        dlx_apply(Meta, Cmd, DLH, DlxState0),
    State1 = State0#?STATE{dlx = DlxState,
                           reclaimable_bytes =
                               ReclaimableBytes0 + ReclaimableBytes},
    checkout(Meta, State0, State1, Effects0);
apply_(#{system_time := Ts} = Meta,
       {timeout, evaluate_consumer_timeout},
       #?STATE{cfg = #cfg{resource = QName,
                          consumer_strategy = ConsumerStrat},
               consumers = Cons0} = State0) ->
    %% if any consumer message times out the consumer enters timeout state and
    %% all messages are returned
    {State1, Effects0} =
        maps:fold(
          fun (CKey, #consumer{checked_out = Checked,
                               timed_out_msg_ids = TimedOutMsgIds0} = Con0,
               {S0, E0} = Acc) ->
                  %% TODO: consumers with suspected_down status should not expire
                  %% messages as messages will be returned shortly anyway
                  %% or we could return expored messages but not change the status
                  Settling = settling_msg_ids(CKey, S0),
                  case maps:filter(fun (MsgId, ?C_MSG(T, _)) ->
                                           Ts >= T andalso
                                           not is_map_key(MsgId, Settling)
                                   end, Checked) of
                      M when map_size(M) == 0 ->
                          Acc;
                      TimedOut ->
                          MsgIds = maps:keys(TimedOut),
                          MsgIdsSorted = lists:sort(MsgIds),
                          %% TODO if SAC move to quiescing??
                          TimedOutMsgIds = lists:sort(TimedOutMsgIds0 ++ MsgIds),
                          Con = update_consumer_status(
                                  timeout,
                                  Con0#consumer{timed_out_msg_ids = TimedOutMsgIds}),
                          ?CONSUMER_TAG_PID(Tag, Pid) = Con,
                          E = [{send_msg, Pid,
                                {released, QName, Tag, MsgIdsSorted, timeout},
                                ra_event} | E0],
                          return_multiple(Meta, CKey, Con, MsgIdsSorted, true,
                                          #{}, E, S0)
                  end
          end, {State0, []}, maps:iterator(Cons0, ordered)),

    %% Check if single_active consumer is in timeout or suspected_down state
    %% with no checked out messages
    %% and move it back to waiting_consumers if so
    {State2, Effects1} =
        case ConsumerStrat of
            single_active ->
                maps:fold(
                  fun (CKey, #consumer{status = {_, _},
                                       checked_out = Checked} = Con, {S, E})
                        when map_size(Checked) == 0 ->
                          %% Remove from active consumers and add to waiting
                          %% if the consumer has timed out _and_ it has no
                          %% remaining messages checked out
                          Consumers = maps:remove(CKey, S#?STATE.consumers),
                          Waiting0 = S#?STATE.waiting_consumers,
                          Waiting = add_waiting({CKey, Con}, Waiting0),
                          S1 = S#?STATE{consumers = Consumers,
                                        waiting_consumers = Waiting},
                          E1 = consumer_update_active_effects(
                                 S1, Con, false, waiting, E),
                          {S1, E1};
                     (_, _, Acc) ->
                          Acc
                  end, {State1, Effects0},
                  maps:iterator(State1#?STATE.consumers, ordered));
            _ ->
                {State1, Effects0}
        end,

    %% activate SAC
    NextConsumerTimeout = next_consumer_timeout(State2),
    {State, Effects} =
        activate_next_consumer({State2#?STATE{next_consumer_timeout =
                                              NextConsumerTimeout},
                                Effects1}),
    checkout(Meta, State0, State, Effects);
apply_(#{reply_mode := {notify, _Corr, Owner}} = Meta,
       #tx{txn_id = TxnId,
           cmd = #?ENQ_V2{seq = Seq, msg = RawMsg, size = Size}},
       State) ->
    apply_txn_enqueue(Meta, Owner, TxnId, Seq, RawMsg, Size, State);
apply_(#{reply_mode := {notify, _Corr, Owner},
         system_time := Ts},
       #tx{txn_id = TxnId,
           cmd = Cmd},
       State)
  when is_record(Cmd, settle) orelse
       is_record(Cmd, return) orelse
       is_record(Cmd, discard) orelse
       is_record(Cmd, modify) ->
    apply_txn_settlement(Owner, TxnId, Ts, Cmd, State);
apply_(_Meta, #tx_prepare{txn_id = TxnId},
       #?STATE{txns = #txns{by_owner = ByOwner0,
                            owners = Owners0} = Txns} = State) ->
    case Owners0 of
        #{TxnId := Owner} when is_pid(Owner) ->
            %% The pending work no longer belongs to the owner, which can start
            %% a new transaction. It is resolved through the log only.
            Key = {prepared, TxnId},
            {Pending, ByOwner1} = maps:take(Owner, ByOwner0),
            {State#?STATE{txns = Txns#txns{
                                   by_owner = ByOwner1#{Key => Pending#pending_txn{
                                                                 owner_status = prepared}},
                                   owners = Owners0#{TxnId := Key}}},
             ok, []};
        _ ->
            %% Nothing pending, or prepared before. Prepares are idempotent.
            {State, ok, []}
    end;
apply_(#{system_time := Ts} = Meta,
       #tx_discharge{txn_id = TxnId, outcome = Outcome},
       #?STATE{txns = Txns0} = State0) ->
    case take_pending_txn(TxnId, Txns0) of
        {#pending_txn{enqueues = Enqueues,
                      settlements = Settlements,
                      owner_status = OwnerStatus,
                      orphans = Orphans}, Txns1} ->
            Txns = remove_settling(Settlements, Txns1),
            State1 = State0#?STATE{txns = Txns},
            {State2, Effects0} =
            case Outcome of
                commit ->
                    %% Oldest first, so that the work is applied in the
                    %% order in which it arrived.
                    Acc0 = lists:foldr(fun(Cmd, Acc) ->
                                               commit_settlement(Meta, Cmd, Acc)
                                       end, {State1, []}, Settlements),
                    {S1, E1} = lists:foldr(fun(Orphan, Acc) ->
                                                   commit_orphan(Meta, Orphan, Acc)
                                           end, Acc0, Orphans),
                    {lists:foldr(fun(Enq, S) ->
                                         commit_enqueue(Ts, Enq, S)
                                 end, S1, Enqueues), lists:append(lists:reverse(E1))};
                abort when OwnerStatus =:= prepared ->
                    %% The session has forgotten the deliveries of a prepared
                    %% branch, so the client cannot settle them again.
                    %% We return the messages as failed deliveries, so that
                    %% the redelivery is visible and the delivery limit applies.
                    Returns = [make_failed_return(Cmd) || Cmd <- Settlements],
                    Acc0 = lists:foldr(fun(Cmd, Acc) ->
                                               commit_settlement(Meta, Cmd, Acc)
                                       end, {State1, []}, Returns),
                    {S1, E1} = lists:foldr(fun({_Kind, _DeliveryFailed, Msg}, Acc) ->
                                                   return_orphan(Meta, Msg, true, #{}, Acc)
                                           end, Acc0, Orphans),
                    {lists:foldl(fun abort_enqueue/2, S1, Enqueues),
                     lists:append(lists:reverse(E1))};
                abort ->
                    %% The messages with a pending settlement stay checked out.
                    {S1, E1} = lists:foldr(fun(Orphan, Acc) ->
                                                   abort_orphan(Meta, Orphan, Acc)
                                           end, {State1, []}, Orphans),
                    {lists:foldl(fun abort_enqueue/2, S1, Enqueues),
                     disconnected_timers(Settlements, S1) ++
                     lists:append(lists:reverse(E1))}
            end,
            {State, Effects} = case Settlements of
                                   [] ->
                                       {State2, Effects0};
                                   _ ->
                                       %% These messages can time out again.
                                       reset_consumer_timeout(State2, Effects0)
                               end,
            checkout(Meta, State0, State, Effects);
        error ->
            %% Nothing pending, for example because the discharge was
            %% applied before. Discharges are idempotent.
            {State0, ok, []}
    end;
apply_(_Meta, #tx{}, State) ->
    %% Transactional work needs an owner, which the notify reply mode provides.
    {State, {txn_rejected, no_owner}, []};
apply_(_Meta, Cmd, State) ->
    %% handle unhandled commands gracefully
    ?LOG_DEBUG("rabbit_fifo: unhandled command ~W", [Cmd, 10]),
    {State, ok, []}.

apply_txn_enqueue(#{index := Idx,
                    system_time := Ts}, Owner, TxnId, Seq, RawMsg,
                  {MetaSize, BodySize}, State0) ->
    Size = MetaSize + BodySize,
    %% Transactional and non-transactional enqueues share the sequence of
    %% the owner, so that resends are deduplicated and gaps are detected.
    case enqueue_seq(Owner, Seq, State0) of
        {ok, State1, Effects} ->
            case pending_txn(Owner, TxnId, Ts, State1) of
                {ok, #pending_txn{owner_status = prepared}} ->
                    {add_reclaimable(Size, State1), {txn_rejected, txn_conflict}, Effects};
                {ok, #pending_txn{rejected = undefined} = Pending} ->
                    case is_over_limit(State1) andalso
                         State1#?STATE.cfg#cfg.overflow_strategy =:= reject_publish of
                        true ->
                            %% A committed enqueue cannot be refused, so the
                            %% limit is checked before the provisional outcome.
                            reject_txn(Owner, Pending, maxlen, Size, State1, Effects);
                        false ->
                            State2 = add_txn_enqueue(Owner, Pending,
                                                     txn_enqueue(Idx, Size, RawMsg),
                                                     State1),
                            IngressByNode = State2#?STATE.ingress_bytes_by_node,
                            State = State2#?STATE{
                                      ingress_bytes_by_node =
                                          bump_ingress(node_of(Owner), Size,
                                                       IngressByNode)},
                            {State, ok, Effects}
                    end;
                {ok, #pending_txn{rejected = Reason}} ->
                    {add_reclaimable(Size, State1), {txn_rejected, Reason}, Effects};
                {error, conflict} ->
                    {add_reclaimable(Size, State1), {txn_rejected, txn_conflict}, Effects}
            end;
        {duplicate, State1, Effects} ->
            %% A resend of an enqueue that was applied before.
            Reply = case pending_txn(Owner, TxnId, Ts, State1) of
                        {ok, #pending_txn{rejected = Reason}}
                          when Reason =/= undefined ->
                            {txn_rejected, Reason};
                        {error, conflict} ->
                            {txn_rejected, txn_conflict};
                        _ ->
                            ok
                    end,
            {add_reclaimable(Size, State1), Reply, Effects};
        {out_of_sequence, State1, Effects} ->
            {add_reclaimable(Size, State1), not_enqueued, Effects}
    end.

apply_txn_settlement(Owner, TxnId, Ts, Cmd0, State0) ->
    case pending_txn(Owner, TxnId, Ts, State0) of
        {ok, #pending_txn{rejected = undefined,
                          settled = Settled0} = Pending} ->
            {Key, MsgIds} = settlement_msg_ids(Cmd0),
            case lists:all(fun(MsgId) -> is_map_key({Key, MsgId}, Settled0) end, MsgIds) of
                true ->
                    %% A resend of a settlement that we recorded before.
                    {State0, ok, []};
                false when Pending#pending_txn.owner_status =:= prepared ->
                    {State0, {txn_rejected, txn_conflict}, []};
                false ->
                    apply_txn_settlement(Owner, Cmd0, Key, MsgIds, Pending, State0)
            end;
        {ok, #pending_txn{rejected = Reason}} ->
            {State0, {txn_rejected, Reason}, []};
        {error, conflict} ->
            {State0, {txn_rejected, txn_conflict}, []}
    end.

apply_txn_settlement(Owner, Cmd0, Key, MsgIds,
                     #pending_txn{settlements = Settlements,
                                  settled = Settled0} = Pending, State0) ->
    case checked_out_consumer(Cmd0, State0) of
        {ok, ConsumerKey} ->
            Cmd = set_settlement_key(Cmd0, ConsumerKey),
            State1 = add_settling(ConsumerKey, MsgIds, Pending#pending_txn.txn_id, State0),
            Settled = lists:foldl(fun(MsgId, S) -> S#{{Key, MsgId} => ok} end,
                                  Settled0, MsgIds),
            State = put_pending_txn(
                      Owner, Pending#pending_txn{settlements = [Cmd | Settlements],
                                                 settled = Settled},
                      State1),
            %% Resolution of pending work depends on the monitor of
            %% the owner, which might not be an enqueuer.
            {State, ok, [{monitor, process, Owner}]};
        error ->
            %% The settlement could not be applied at commit.
            State = put_pending_txn(
                      Owner, Pending#pending_txn{rejected = not_checked_out},
                      State0),
            {State, {txn_rejected, not_checked_out}, [{monitor, process, Owner}]}
    end.

%% Returns the actual consumer key if the messages are checked out to it.
checked_out_consumer(Cmd, #?STATE{consumers = Consumers}) ->
    {Key, MsgIds} = settlement_msg_ids(Cmd),
    case find_consumer(Key, Consumers) of
        {ConsumerKey, #consumer{checked_out = Checked}} ->
            case lists:all(fun(MsgId) -> is_map_key(MsgId, Checked) end, MsgIds) of
                true -> {ok, ConsumerKey};
                false -> error
            end;
        _ ->
            error
    end.

set_settlement_key(#settle{} = Cmd, Key) ->
    Cmd#settle{consumer_key = Key};
set_settlement_key(#return{} = Cmd, Key) ->
    Cmd#return{consumer_key = Key};
set_settlement_key(#discard{} = Cmd, Key) ->
    Cmd#discard{consumer_key = Key};
set_settlement_key(#modify{} = Cmd, Key) ->
    Cmd#modify{consumer_key = Key}.

settlement_kind(#settle{}) ->
    complete;
settlement_kind(#return{}) ->
    requeue;
settlement_kind(#discard{}) ->
    discard;
settlement_kind(#modify{delivery_failed = DelFailed,
                        undeliverable_here = Undel,
                        annotations = Anns}) ->
    {modify, DelFailed, Undel, Anns}.

add_settling(ConsumerKey, MsgIds, TxnId,
             #?STATE{txns = #txns{settling = Settling0} = Txns} = State) ->
    MsgIdTxns0 = maps:get(ConsumerKey, Settling0, #{}),
    MsgIdTxns = lists:foldl(fun(MsgId, M) -> M#{MsgId => TxnId} end,
                            MsgIdTxns0, MsgIds),
    State#?STATE{txns = Txns#txns{settling = Settling0#{ConsumerKey => MsgIdTxns}}}.

remove_settling(Settlements, #txns{settling = Settling0} = Txns) ->
    Settling = lists:foldl(
                 fun(Cmd, S) ->
                         {ConsumerKey, MsgIds} = settlement_msg_ids(Cmd),
                         case S of
                             #{ConsumerKey := MsgIdOwners0} ->
                                 case maps:without(MsgIds, MsgIdOwners0) of
                                     MsgIdOwners when map_size(MsgIdOwners) =:= 0 ->
                                         maps:remove(ConsumerKey, S);
                                     MsgIdOwners ->
                                         S#{ConsumerKey := MsgIdOwners}
                                 end;
                             _ ->
                                 S
                         end
                 end, Settling0, Settlements),
    Txns#txns{settling = Settling}.

settling_msg_ids(ConsumerKey, #?STATE{txns = #txns{settling = Settling}}) ->
    maps:get(ConsumerKey, Settling, #{}).

%% The disconnected timeout of a suspected down consumer might already have
%% returned its other messages but not those with a pending settlement.
disconnected_timers(Settlements, #?STATE{cfg = #cfg{consumer_disconnected_timeout = Timeout},
                                         consumers = Consumers}) ->
    CKeys = lists:usort([element(1, settlement_msg_ids(Cmd)) || Cmd <- Settlements]),
    [{timer, {consumer_disconnected_timeout, CKey}, Timeout}
     || CKey0 <- CKeys,
        {CKey, #consumer{status = {suspected_down, _}}} <- [find_consumer(CKey0, Consumers)]].

%% A removed consumer's messages that have a pending settlement are not
%% returned. They move into the pending transaction, which applies the
%% settlement on commit and returns them as the removal would have on abort.
orphan_settling(ConsumerKey, #consumer{checked_out = Checked0} = Con, DeliveryFailed,
                #?STATE{txns = #txns{settling = Settling0,
                                     by_owner = ByOwner0,
                                     owners = Owners} = Txns} = State) ->
    case maps:take(ConsumerKey, Settling0) of
        {MsgIdTxns, Settling} ->
            Keys = lists:usort([maps:get(TxnId, Owners) || TxnId <- maps:values(MsgIdTxns)]),
            {Checked, ByOwner} =
            lists:foldl(
              fun(Key, {Ch0, BO0}) ->
                      #{Key := #pending_txn{settlements = Settlements0,
                                            orphans = Orphans0} = Pending} = BO0,
                      {Mine, Settlements} =
                      lists:partition(fun(Cmd) ->
                                              element(1, settlement_msg_ids(Cmd)) =:= ConsumerKey
                                      end, Settlements0),
                      {Ch, Orphans} = lists:foldr(
                                        fun(Cmd, Acc) ->
                                                orphan_msgs(Cmd, DeliveryFailed, Acc)
                                        end, {Ch0, Orphans0}, Mine),
                      {Ch, BO0#{Key := Pending#pending_txn{settlements = Settlements,
                                                           orphans = Orphans}}}
              end, {Checked0, ByOwner0}, Keys),
            {Con#consumer{checked_out = Checked},
             State#?STATE{txns = Txns#txns{settling = Settling,
                                           by_owner = ByOwner}}};
        error ->
            {Con, State}
    end.

orphan_msgs(Cmd, DeliveryFailed, {Checked0, Orphans0}) ->
    {_Key, MsgIds} = settlement_msg_ids(Cmd),
    Kind = settlement_kind(Cmd),
    lists:foldl(fun(MsgId, {Checked, Orphans} = Acc) ->
                        case maps:take(MsgId, Checked) of
                            {?C_MSG(Msg), Checked1} ->
                                {Checked1, [{Kind, DeliveryFailed, Msg} | Orphans]};
                            error ->
                                Acc
                        end
                end, {Checked0, Orphans0}, MsgIds).

%% Applies the settlement of an orphaned message on commit.
commit_orphan(_Meta, {complete, _, Msg}, {State, Effects}) ->
    {drop_checked_out(Msg, State), Effects};
commit_orphan(Meta, {requeue, _, Msg}, Acc) ->
    return_orphan(Meta, Msg, false, #{}, Acc);
commit_orphan(_Meta, {discard, _, Msg}, Acc) ->
    discard_orphan(Msg, true, #{}, Acc);
commit_orphan(Meta, {{modify, DelFailed, false, Anns}, _, Msg}, Acc) ->
    return_orphan(Meta, Msg, DelFailed, Anns, Acc);
commit_orphan(_Meta, {{modify, DelFailed, true, Anns}, _, Msg}, Acc) ->
    discard_orphan(Msg, DelFailed, Anns, Acc).

%% Returns an orphaned message on abort, as the removal of its consumer would have.
abort_orphan(Meta, {_Kind, DeliveryFailed, Msg}, Acc) ->
    return_orphan(Meta, Msg, DeliveryFailed, #{}, Acc).

%% Like complete/6 for a message that is no longer checked out to a consumer.
drop_checked_out(Msg, #?STATE{msg_bytes_checkout = BytesCheckout,
                              reclaimable_bytes = ReclBytes,
                              messages_total = Tot} = State) ->
    Size = get_header(size, get_msg_header(Msg)),
    State#?STATE{msg_bytes_checkout = BytesCheckout - Size,
                 reclaimable_bytes = ReclBytes + Size + ?ENQ_OVERHEAD_B,
                 messages_total = Tot - 1}.

%% Like discard/7 for a message that is no longer checked out to a consumer.
discard_orphan(Msg0, DelFailed, Anns,
               {#?STATE{cfg = #cfg{dead_letter_handler = DLH},
                        reclaimable_bytes = ReclBytes,
                        dlx = DlxState0} = State0, Effects0}) ->
    Msg = incr_msg_headers(Msg0, DelFailed, Anns),
    {DlxState, RetainedBytes, Effects} =
        discard_or_dead_letter([Msg], rejected, DLH, DlxState0),
    State = State0#?STATE{dlx = DlxState,
                          reclaimable_bytes = ReclBytes - RetainedBytes},
    {drop_checked_out(Msg, State), [Effects | Effects0]}.

%% Like return_one/8 for a message that is no longer checked out to a consumer.
return_orphan(#{system_time := Ts}, Msg0, DeliveryFailed, Anns,
              {#?STATE{returns = Returns,
                       delayed = Delayed,
                       dlx = DlxState0,
                       reclaimable_bytes = ReclaimableBytes0,
                       last_command_time = LastTs,
                       cfg = #cfg{delayed_retry = DelayedRetry,
                                  dead_letter_handler = DLH} = Cfg} = State0,
               Effects0}) ->
    MonotonicTs = max(LastTs, Ts),
    Msg = incr_msg_headers(Msg0, DeliveryFailed, Anns),
    Header = get_msg_header(Msg),
    case is_limit_exceeded(Header, Cfg) of
        true ->
            {DlxState, RetainedBytes, DlxEffects} =
                discard_or_dead_letter([Msg], delivery_limit, DLH, DlxState0),
            State = State0#?STATE{dlx = DlxState,
                                  reclaimable_bytes =
                                      ReclaimableBytes0 - RetainedBytes},
            {drop_checked_out(Msg, State), [DlxEffects | Effects0]};
        false ->
            State = case should_delay(DeliveryFailed, DelayedRetry,
                                      MonotonicTs, Header, Anns) of
                        {true, ReadyAt, DeferralToken} ->
                            Idx = get_msg_idx(Msg),
                            State0#?STATE{delayed = delayed_in(ReadyAt, Idx, Msg,
                                                               DeferralToken, Delayed)};
                        false ->
                            State0#?STATE{returns = lqueue:in(Msg, Returns)}
                    end,
            {add_bytes_return(Header, State), Effects0}
    end.

make_failed_return(Cmd) ->
    {Key, MsgIds} = settlement_msg_ids(Cmd),
    make_modify(Key, MsgIds, true, false, #{}).

settlement_msg_ids(#settle{consumer_key = Key, msg_ids = MsgIds}) ->
    {Key, MsgIds};
settlement_msg_ids(#return{consumer_key = Key, msg_ids = MsgIds}) ->
    {Key, MsgIds};
settlement_msg_ids(#discard{consumer_key = Key, msg_ids = MsgIds}) ->
    {Key, MsgIds};
settlement_msg_ids(#modify{consumer_key = Key, msg_ids = MsgIds}) ->
    {Key, MsgIds}.

%% Messages that are no longer checked out are skipped, as for any settlement.
commit_settlement(Meta, Cmd, {State0, Effects0}) ->
    case apply_(Meta, Cmd, State0) of
        {State, _Reply} ->
            {State, Effects0};
        {State, _Reply, Effects} ->
            {State, [Effects | Effects0]}
    end.

enqueue_seq(From, Seq, #?STATE{enqueuers = Enqs0} = State0) ->
    case Enqs0 of
        #{From := #enqueuer{next_seqno = Seq} = Enq} ->
            {ok, State0#?STATE{enqueuers = Enqs0#{From := Enq#enqueuer{next_seqno = Seq + 1}}}, []};
        #{From := #enqueuer{next_seqno = Next}}
          when Seq > Next ->
            {out_of_sequence, State0, []};
        #{From := #enqueuer{}} ->
            {duplicate, State0, []};
        _ ->
            %% Resolution of pending work depends on this monitor.
            State1 = State0#?STATE{enqueuers = Enqs0#{From => #enqueuer{}}},
            {Res, State, Effects} = enqueue_seq(From, Seq, State1),
            {Res, State, [{monitor, process, From} | Effects]}
    end.

%% Returns the pending transaction of Owner, creating it if needed.
%% An owner holds at most one unprepared transaction.
pending_txn(Owner, TxnId, Ts, #?STATE{txns = #txns{by_owner = ByOwner}}) ->
    case ByOwner of
        #{{prepared, TxnId} := Pending} ->
            {ok, Pending};
        #{Owner := #pending_txn{txn_id = TxnId} = Pending} ->
            {ok, Pending};
        #{Owner := #pending_txn{}} ->
            {error, conflict};
        _ ->
            {ok, #pending_txn{txn_id = TxnId,
                              started_at = Ts}}
    end.

put_pending_txn(Owner, #pending_txn{txn_id = TxnId} = Pending,
                #?STATE{txns = #txns{by_owner = ByOwner,
                                     owners = Owners} = Txns} = State) ->
    State#?STATE{txns = Txns#txns{by_owner = ByOwner#{Owner => Pending},
                                  owners = Owners#{TxnId => Owner}}}.

add_txn_enqueue(Owner, #pending_txn{enqueues = Enqs,
                                    num_enqueues = Num,
                                    enqueue_bytes = Bytes} = Pending0,
                {_, Size, _, _, _, _} = Enq,
                #?STATE{txns = Txns0} = State0) ->
    Pending = Pending0#pending_txn{enqueues = [Enq | Enqs],
                                   num_enqueues = Num + 1,
                                   enqueue_bytes = Bytes + Size},
    #txns{num_enqueues = TotalNum,
          enqueue_bytes = TotalBytes} = Txns0,
    State = State0#?STATE{txns = Txns0#txns{num_enqueues = TotalNum + 1,
                                            enqueue_bytes = TotalBytes + Size}},
    put_pending_txn(Owner, Pending, State).

reject_txn(Owner, Pending, Reason, Size, State0, Effects) ->
    State = put_pending_txn(Owner, Pending#pending_txn{rejected = Reason}, State0),
    {add_reclaimable(Size, State), {txn_rejected, Reason}, Effects}.

take_pending_txn(TxnId, #txns{by_owner = ByOwner0,
                              owners = Owners0,
                              num_enqueues = TotalNum,
                              enqueue_bytes = TotalBytes} = Txns) ->
    case maps:take(TxnId, Owners0) of
        {Owner, Owners} ->
            {#pending_txn{num_enqueues = Num,
                          enqueue_bytes = Bytes} = Pending, ByOwner} =
                maps:take(Owner, ByOwner0),
            {Pending, Txns#txns{by_owner = ByOwner,
                                owners = Owners,
                                num_enqueues = TotalNum - Num,
                                enqueue_bytes = TotalBytes - Bytes}};
        error ->
            error
    end.

%% Takes what the message needs when it becomes ready at commit.
txn_enqueue(Idx, Size, RawMsg) ->
    case mc:is(RawMsg) of
        true ->
            {Idx, Size, mc:ttl(RawMsg),
             mc:get_annotation(delivery_count, RawMsg),
             msg_priority(RawMsg),
             mc:get_annotation(?ANN_DELIVERY_TIME, RawMsg)};
        false ->
            {Idx, Size, undefined, undefined, ?DEFAULT_PRIORITY, undefined}
    end.

%% The message becomes available now, so TTL and the delivery time are
%% evaluated with the time of the commit.
commit_enqueue(Ts, {Idx, Size, Ttl, DeliveryCount, Priority, DeliveryTime},
               #?STATE{cfg = #cfg{msg_ttl = QueueTtl},
                       messages = Messages,
                       delayed = Delayed,
                       msg_bytes_enqueue = BytesEnqueued,
                       messages_total = Total,
                       txns = Txns} = State) ->
    Header0 = update_expiry_header(Ts, min(QueueTtl, Ttl), Size),
    Header = case DeliveryCount of
                 undefined ->
                     Header0;
                 _ ->
                     update_header(delivery_count, fun(_) -> DeliveryCount end,
                                   DeliveryCount, Header0)
             end,
    Msg = make_msg(Idx, Header),
    State1 = State#?STATE{msg_bytes_enqueue = BytesEnqueued + Size,
                          messages_total = Total + 1},
    case DeliveryTime of
        _ when is_integer(DeliveryTime) andalso
               DeliveryTime > Ts ->
            State1#?STATE{delayed = delayed_in(DeliveryTime, Idx, Msg,
                                               undefined, Delayed)};
        _ ->
            State1#?STATE{messages = rabbit_fifo_pq:in(Priority, Msg, Messages),
                          txns = Txns#txns{unsorted_pq = true}}
    end.

abort_enqueue({_Idx, Size, _, _, _, _}, State) ->
    add_reclaimable(Size, State).

add_reclaimable(Size, #?STATE{reclaimable_bytes = ReclaimableBytes} = State) ->
    State#?STATE{reclaimable_bytes = ReclaimableBytes + Size + ?ENQ_OVERHEAD_B}.

next_consumer_timeout(#?STATE{consumers = Cons} = State) ->
    maps:fold(fun (CKey, #consumer{checked_out = Ch}, Acc) ->
                      %% Messages with a pending settlement do not time out.
                      Settling = settling_msg_ids(CKey, State),
                      Min = maps:fold(fun (MsgId, ?C_MSG(T, _), A)
                                            when not is_map_key(MsgId, Settling) ->
                                              min(T, A);
                                          (_, _, A) ->
                                              A
                                      end, infinity, Ch),
                      min(Min, Acc)
              end, infinity, Cons).


-spec live_indexes(state()) -> {ra_seq, ra_seq:state()}.
live_indexes(#?STATE{cfg = #cfg{},
                     returns = Returns,
                     messages = Messages0,
                     consumers = Consumers,
                     delayed = Delayed,
                     dlx = DLX,
                     txns = Txns}) ->
    ExtraBuckets0 = prepare_extra_buckets(Returns, Consumers, Delayed, DLX),
    %% Bucket 37 holds the message bodies of pending transactions.
    ExtraBuckets1 = case txn_indexes(Txns) of
                        [] ->
                            ExtraBuckets0;
                        TxnIdxs ->
                            ExtraBuckets0#{37 => sorted_index_bucket(TxnIdxs)}
                    end,
    %% The merge requires each bucket to be sorted by Raft index. A commit
    %% appends messages whose Raft indexes are lower than those of messages
    %% that were enqueued in the meantime, so the priority queue buckets
    %% need sorting until they have been empty once.
    {Messages, ExtraBuckets} =
        case Txns of
            #txns{unsorted_pq = true} ->
                case rabbit_fifo_pq:indexes(Messages0) of
                    [] ->
                        {Messages0, ExtraBuckets1};
                    PqIdxs ->
                        %% Bucket 38 holds all messages of the priority queue.
                        {rabbit_fifo_pq:new(),
                         ExtraBuckets1#{38 => sorted_index_bucket(PqIdxs)}}
                end;
            _ ->
                {Messages0, ExtraBuckets1}
        end,
    Seq = rabbit_fifo_pq:fold_by_index(fun build_ra_seq/2,
                                       {[], undefined, undefined},
                                       Messages,
                                       ExtraBuckets),
    {ra_seq, finalize_ra_seq(Seq)}.

num_txn_retirements(#txns{by_owner = ByOwner}) ->
    maps:fold(fun(_Owner, #pending_txn{settlements = Settlements,
                                       orphans = Orphans}, Acc0) ->
                      lists:foldl(fun(Cmd, Acc) ->
                                          {_Key, MsgIds} = settlement_msg_ids(Cmd),
                                          Acc + length(MsgIds)
                                  end, Acc0 + length(Orphans), Settlements)
              end, 0, ByOwner).

%% The Raft indexes of the message bodies that pending transactions hold.
txn_indexes(#txns{by_owner = ByOwner})
  when map_size(ByOwner) =:= 0 ->
    [];
txn_indexes(#txns{by_owner = ByOwner}) ->
    maps:fold(fun(_Owner, #pending_txn{enqueues = Enqs,
                                       orphans = Orphans}, Acc0) ->
                      Acc = lists:foldl(fun({Idx, _, _, _, _, _}, A) ->
                                                [Idx | A]
                                        end, Acc0, Enqs),
                      lists:foldl(fun({_, _, Msg}, A) ->
                                          [get_msg_idx(Msg) | A]
                                  end, Acc, Orphans)
              end, [], ByOwner).

%% A Raft index is also a valid packed message without a body size, so a
%% list of indexes can be used as a bucket.
sorted_index_bucket(Idxs) ->
    Sorted = lists:sort(Idxs),
    {length(Sorted), [], Sorted}.

%% Prepare extra buckets for fold_by_index (keys > 31 to avoid priority
%% collision)
prepare_extra_buckets(Returns, Consumers, #delayed{tree = Tree},
                      #?DLX{discards = Discards, consumer = DlxConsumer}) ->
    %% Bucket 32: returns (sorted by index)
    B0 = case lqueue:len(Returns) of
             0 -> #{};
             _ -> #{32 => lqueue_to_sorted_queue(Returns)}
         end,
    %% Bucket 33: consumers checked_out (sorted by index)
    B1 = case maps:size(Consumers) of
             0 -> B0;
             _ -> B0#{33 => consumers_to_sorted_queue(Consumers)}
         end,
    %% Bucket 34: dlx discards (sorted by index)
    B2 = case lqueue:len(Discards) of
             0 -> B1;
             _ -> B1#{34 => dlx_discards_to_sorted_queue(Discards)}
         end,
    %% Bucket 35: dlx consumer checked_out (sorted by index)
    B3 = case DlxConsumer of
             undefined -> B2;
             #dlx_consumer{checked_out = DlxCheckedOut}
               when map_size(DlxCheckedOut) == 0 ->
                 B2;
             #dlx_consumer{checked_out = DlxCheckedOut} ->
                 B2#{35 => dlx_consumer_to_sorted_queue(DlxCheckedOut)}
         end,
    %% Bucket 36: delayed messages (sorted by index)
    case gb_trees:is_empty(Tree) of
        true -> B3;
        false ->
            B3#{36 => delayed_to_sorted_queue(Tree)}
    end.

msg_idx_less_than(A, B) ->
    get_msg_idx(A) =< get_msg_idx(B).

lqueue_to_sorted_queue(LQ) ->
    Msgs = lqueue:to_list(LQ),
    Sorted = lists:sort(fun msg_idx_less_than/2, Msgs),
    {length(Sorted), [], Sorted}.

consumers_to_sorted_queue(Consumers) ->
    Msgs = maps:fold(
             fun (_Cid, #consumer{checked_out = Ch}, Acc) ->
                     maps:fold(fun (_MsgId, ?C_MSG(Msg), A) ->
                                       [Msg | A]
                               end, Acc, Ch)
             end, [], Consumers),
    Sorted = lists:sort(fun msg_idx_less_than/2, Msgs),
    {length(Sorted), [], Sorted}.

dlx_discards_to_sorted_queue(Discards) ->
    Msgs = lqueue:fold(fun (?TUPLE(_, Msg), Acc) ->
                               [Msg | Acc]
                       end, [], Discards),
    Sorted = lists:sort(fun msg_idx_less_than/2, Msgs),
    {length(Sorted), [], Sorted}.

dlx_consumer_to_sorted_queue(DlxCheckedOut) ->
    Msgs = maps:fold(fun (_MsgId, ?TUPLE(_, Msg), Acc) ->
                             [Msg | Acc]
                     end, [], DlxCheckedOut),
    Sorted = lists:sort(fun msg_idx_less_than/2, Msgs),
    {length(Sorted), [], Sorted}.

delayed_to_sorted_queue(Tree) ->
    Msgs = gb_trees:values(Tree),
    Sorted = lists:sort(fun msg_idx_less_than/2, Msgs),
    {length(Sorted), [], Sorted}.

%% Build ra_seq with Start/End as separate tuple elements to avoid allocations
build_ra_seq(Idx, {SeqAcc, undefined, undefined}) ->
    {SeqAcc, Idx, Idx};
build_ra_seq(Idx, {SeqAcc, Start, End}) when Idx == End + 1 ->
    {SeqAcc, Start, Idx};
build_ra_seq(Idx, {SeqAcc, Start, End}) ->
    {emit_range(Start, End, SeqAcc), Idx, Idx}.

emit_range(S, S, Seq) -> [S | Seq];
emit_range(S, E, Seq) when E == S + 1 -> [E, S | Seq];
emit_range(S, E, Seq) -> [{S, E} | Seq].

finalize_ra_seq({SeqAcc, undefined, undefined}) ->
    SeqAcc;
finalize_ra_seq({SeqAcc, Start, End}) ->
    emit_range(Start, End, SeqAcc).

-spec snapshot_installed(Meta, State, OldMeta, OldState) ->
    ra_machine:effects() when
      Meta :: ra_snapshot:meta(),
      State :: state(),
      OldMeta :: ra_snapshot:meta(),
      OldState :: state().
snapshot_installed(_Meta, #?STATE{cfg = #cfg{},
                                  consumers = Consumers} = State,
                   _OldMeta, _OldState) ->
    %% here we need to redliver all pending consumer messages
    %% to local consumers
    %% TODO: with some additional state (raft indexes assigned to consumer)
    %% we could reduce the number of resends but it is questionable if this
    %% complexity is worth the effort. rabbit_fifo_client will de-duplicate
    %% deliveries anyway
    SendAcc = maps:fold(
                fun (_ConsumerKey, #consumer{cfg = #consumer_cfg{tag = Tag,
                                                                 pid = Pid},
                                             checked_out = Checked},
                     Acc) ->
                        case node(Pid) == node() of
                            true ->
                                Iter = maps:iterator(Checked, ordered),
                                Msgs = maps:fold(fun (K, ?C_MSG(M), Ac0) ->
                                                         [{K, M} | Ac0]
                                                 end, [], Iter),
                                Acc#{{Tag, Pid} => Msgs};
                            false ->
                                Acc
                        end
                end, #{}, Consumers),
    delivery_effects(SendAcc, State) ++
    credit_reply_resend_effect(State).

credit_reply_resend_effect(#?STATE{waiting_consumers = Waiting,
                                   consumers = Consumers} = State) ->
    Available = messages_ready(State),
    maps:fold(
      fun(ConsumerKey,
          #consumer{cfg = #consumer_cfg{meta = CMeta,
                                        tag = CTag,
                                        credit_mode = {credited, _},
                                        pid = CPid},
                    drain = Drain,
                    credit = Credit,
                    delivery_count = DeliveryCount},
          Acc) ->
              {Avail, Props} = case is_map_key(ConsumerKey, Consumers) of
                                   true ->
                                       {Available, #{active => true}};
                                   false ->
                                       {0, #{active => false}}
                               end,
              Reply = case maps:get(link_state_properties, CMeta, false) of
                          true ->
                              #credit_reply{ctag = CTag,
                                            delivery_count = DeliveryCount,
                                            credit = Credit,
                                            available = Avail,
                                            drain = Drain,
                                            properties = Props};
                          false ->
                              {credit_reply, CTag, DeliveryCount,
                               Credit, Avail, Drain}
                      end,
              [{send_msg, CPid, Reply, ?DELIVERY_SEND_MSG_OPTS} | Acc];
         (_, _, Acc) ->
              Acc
      end, [], maps:merge(Consumers, maps:from_list(Waiting))).

convert_v9_to_v10(#{} = _Meta, StateV9) ->
    %% Version 10 added the txns and resume fields, and `acquired_limit' in
    %% place of an unused `cfg' field.
    #?STATE{cfg = Cfg} = State =
        erlang:append_element(erlang:append_element(StateV9, #txns{}),
                              #resume{}),
    State#?STATE{cfg = Cfg#cfg{acquired_limit = undefined}}.

purge_node(Meta, Node, State, Effects) ->
    lists:foldl(fun(Pid, {S0, E0}) ->
                        {S, E} = handle_down(Meta, Pid, S0),
                        {S, E0 ++ E}
                end, {State, Effects},
                all_pids_for(Node, State)).

%% any downs that are not noconnection
handle_down(Meta, Pid, #?STATE{consumers = Cons0,
                               enqueuers = Enqs0} = State00) ->
    {State0, TxnEffects} = txn_owner_down(Pid, down, State00),
    % Remove any enqueuer for the down pid
    State1 = State0#?STATE{enqueuers = maps:remove(Pid, Enqs0)},
    {Effects0, State2} = handle_waiting_consumer_down(Pid, State1),
    Effects1 = TxnEffects ++ Effects0,
    % return checked out messages to main queue
    % Find the consumers for the down pid
    DownConsumers = maps:filter(fun(_CKey, ?CONSUMER_PID(P)) ->
                                        P =:= Pid
                                end, Cons0),
    DownConsumerKeys = maps_ordered_keys(DownConsumers),
    lists:foldl(fun(ConsumerKey, {S, E}) ->
                        case S#?STATE.consumers of
                            #{ConsumerKey := #consumer{status = {detached, _, _}}} ->
                                {S, E};
                            #{ConsumerKey := #consumer{} = Con} ->
                                case is_resumable(Con) of
                                    true ->
                                        detach_consumer(Meta, ConsumerKey, Con,
                                                        S, E);
                                    false ->
                                        cancel_consumer(Meta, ConsumerKey, S, E,
                                                        down)
                                end;
                            _ ->
                                cancel_consumer(Meta, ConsumerKey, S, E, down)
                        end
                end, {State2, Effects1}, DownConsumerKeys).

consumer_active_flag_update_function(
  #?STATE{cfg = #cfg{consumer_strategy = competing}}) ->
    fun(State, _ConsumerKey, Consumer, Active, ActivityStatus, Effects) ->
            consumer_update_active_effects(State, Consumer, Active,
                                           ActivityStatus, Effects)
    end;
consumer_active_flag_update_function(
  #?STATE{cfg = #cfg{consumer_strategy = single_active}}) ->
    fun(_, _, _, _, _, Effects) ->
            Effects
    end.

handle_waiting_consumer_down(_Pid,
                             #?STATE{cfg = #cfg{consumer_strategy = competing}}
                             = State) ->
    {[], State};
handle_waiting_consumer_down(_Pid,
                             #?STATE{cfg = #cfg{consumer_strategy = single_active},
                                     waiting_consumers = []} = State) ->
    {[], State};
handle_waiting_consumer_down(Pid,
                             #?STATE{cfg = #cfg{consumer_strategy = single_active},
                                     waiting_consumers = WaitingConsumers0}
                             = State0) ->
    % get cancel effects for down waiting consumers
    Down = lists:filter(fun({_, ?CONSUMER_PID(P)}) -> P =:= Pid end,
                        WaitingConsumers0),
    Effects = lists:foldl(fun ({_ConsumerKey, Consumer}, Effects) ->
                                  ConsumerId = consumer_id(Consumer),
                                  cancel_consumer_effects(ConsumerId, State0,
                                                          Effects)
                          end, [], Down),
    %% a down waiting consumer's outstanding deferral claims go back to the
    %% shared deferred map, same as an explicitly cancelled one
    State1 = lists:foldl(fun ({ConsumerKey, Consumer}, S) ->
                                  release_deferred_claims(ConsumerKey, Consumer, S)
                          end, State0, Down),
    % update state to have only up waiting consumers
    StillUp = lists:filter(fun({_CKey, ?CONSUMER_PID(P)}) ->
                                   P =/= Pid
                           end,
                           WaitingConsumers0),
    State = State1#?STATE{waiting_consumers = StillUp},
    {Effects, State}.

update_waiting_consumer_status(DownPidOrNode,
                               #?STATE{waiting_consumers = WaitingConsumers},
                               Status) ->
    sort_waiting(
      [if is_pid(DownPidOrNode) andalso DownPidOrNode == Pid ->
              {ConsumerKey, update_consumer_status(Status, Consumer)};
          is_atom(DownPidOrNode) andalso DownPidOrNode == node(Pid) ->
              {ConsumerKey, update_consumer_status(Status, Consumer)};
          true ->
              {ConsumerKey, Consumer}
       end || {ConsumerKey, ?CONSUMER_PID(Pid) = Consumer}
              <- WaitingConsumers, Consumer#consumer.status =/= cancelled]).

-spec state_enter(ra_server:ra_state() | eol, state()) ->
    ra_machine:effects().
state_enter(leader,
            #?STATE{consumers = Cons,
                    enqueuers = Enqs,
                    waiting_consumers = WaitingConsumers,
                    cfg = #cfg{resource = QRes,
                               dead_letter_handler = DLH},
                    dlx = DlxState,
                    txns = #txns{by_owner = TxnOwners}}) ->
    % return effects to monitor all current consumers and enqueuers,
    % and the owners of pending transactions
    %% The process of a detached consumer is gone or, after a partition, is
    %% told to resume on `nodeup', so only its node is monitored.
    Detached = [{K, P, ExpiresAt}
                || K := #consumer{cfg = #consumer_cfg{pid = P},
                                  status = {detached, ExpiresAt, _}} <- Cons],
    Pids = lists:usort(maps:keys(Enqs)
                       ++ [P || #consumer{cfg = #consumer_cfg{pid = P},
                                          status = Status} <- maps:values(Cons),
                                not is_detached(Status)]
                       ++ [P || {_, ?CONSUMER_PID(P)} <- WaitingConsumers]
                       ++ [P || P <- maps:keys(TxnOwners), is_pid(P)]),
    Mons = [{monitor, process, P} || P <- Pids],
    Nots = [{send_msg, P, leader_change, ra_event} || P <- Pids],
    NodeMons = lists:usort([{monitor, node, node(P)}
                            || P <- Pids ++ [P || {_, P, _} <- Detached]]),
    ResumeTimers = [resume_timer(K, ExpiresAt) || {K, _, ExpiresAt} <- Detached],
    NotifyDecs = notify_decorators_startup(QRes),
    %% A previous leader might not have resolved these yet.
    TxnEffects = case [TxnId || _ := #pending_txn{txn_id = TxnId,
                                                  owner_status = Status} <- TxnOwners,
                                Status =/= up] of
                     [] -> [];
                     TxnIds -> [{aux, {resolve_txns, TxnIds}}]
                 end,
    Effects = Mons ++ Nots ++ NodeMons ++ ResumeTimers ++
              [NotifyDecs | TxnEffects],

    case DLH of
        at_least_once ->
            ensure_worker_started(QRes, DlxState);
        _ ->
            ok
    end,
    Effects;
state_enter(eol, #?STATE{enqueuers = Enqs,
                         consumers = Cons0,
                         waiting_consumers = WaitingConsumers0}) ->
    Custs = maps:fold(fun(_K, ?CONSUMER_PID(P) = V, S) ->
                              S#{P => V}
                      end, #{}, Cons0),
    WaitingConsumers1 = lists:foldl(fun({_, ?CONSUMER_PID(P) = V}, Acc) ->
                                            Acc#{P => V}
                                    end, #{}, WaitingConsumers0),
    AllConsumers = maps:merge(Custs, WaitingConsumers1),
    [{send_msg, P, eol, ra_event}
     || P <- maps:keys(maps:merge(Enqs, AllConsumers))] ++
    [{aux, eol}];
state_enter(_, #?STATE{cfg = #cfg{dead_letter_handler = DLH,
                                  resource = _QRes},
                       dlx = DlxState}) ->
    case DLH of
        at_least_once ->
            ensure_worker_terminated(DlxState);
        _ ->
            ok
    end,
    %% catch all as not handling all states
    [].

-spec tick(non_neg_integer(), state()) -> ra_machine:effects().
tick(Ts, #?STATE{cfg = #cfg{resource = QName},
                  txns = Txns} = State) ->
    case is_expired(Ts, State) of
        true ->
            [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}];
        false ->
            [{aux, {handle_tick, [QName, overview(State), all_nodes(State)]}}
             | txn_resolve_effects(Ts, Txns)]
    end.

%% We ask the coordinator about the transactions whose owner has had a down,
%% because the coordinator might not have processed its own down for the owner
%% when we last asked. We also ask about the transactions that are older than
%% the transaction timeout, because the coordinator might have aborted them
%% while their owner is alive.
txn_resolve_effects(_Ts, #txns{by_owner = ByOwner})
  when map_size(ByOwner) =:= 0 ->
    [];
txn_resolve_effects(Ts, #txns{by_owner = ByOwner}) ->
    Timeout = rabbit_txn_coordinator:timeout(),
    Open = [TxnId || _ := #pending_txn{txn_id = TxnId,
                                       owner_status = Status,
                                       started_at = StartedAt} <- ByOwner,
                     Status =/= prepared andalso
                     (Status =/= up orelse Ts - StartedAt >= Timeout)],
    Prepared = [TxnId || _ := #pending_txn{txn_id = TxnId,
                                           owner_status = prepared} <- ByOwner],
    [{aux, {resolve_txns, Open, Prepared}} || Open =/= [] orelse Prepared =/= []].

txn_owner_down(Pid, Status, #?STATE{txns = #txns{by_owner = ByOwner} = Txns} = State) ->
    case ByOwner of
        #{Pid := #pending_txn{txn_id = TxnId} = Pending} ->
            {State#?STATE{txns = Txns#txns{by_owner = ByOwner#{Pid := Pending#pending_txn{
                                                                           owner_status = Status}}}},
             [{aux, {resolve_txns, [TxnId]}}]};
        _ ->
            {State, []}
    end.

%% We monitor the owners on the node again, which gives us
%% a real down if they have exited.
txn_owners_up(Node, #?STATE{txns = #txns{by_owner = ByOwner0} = Txns} = State) ->
    {ByOwner, Effects} =
    maps:fold(fun(Pid, #pending_txn{owner_status = suspected_down} = Pending, {B, E})
                    when node(Pid) =:= Node ->
                      {B#{Pid := Pending#pending_txn{owner_status = up}},
                       [{monitor, process, Pid} | E]};
                 (_, _, Acc) ->
                      Acc
              end, {ByOwner0, []}, ByOwner0),
    {State#?STATE{txns = Txns#txns{by_owner = ByOwner}}, Effects}.

%% Must be run as a consistent query: a lagging member might not have
%% applied the transactional work yet.
-spec query_txn_pending(rabbit_txn_log:txn_id(), state()) -> boolean().
query_txn_pending(TxnId, #?STATE{txns = #txns{owners = Owners}}) ->
    is_map_key(TxnId, Owners).

%% Must be run as a consistent query, as query_txn_pending/2.
-spec query_txn_info(rabbit_txn_log:txn_id(), state()) -> map().
query_txn_info(TxnId, #?STATE{txns = #txns{owners = Owners, by_owner = ByOwner}}) ->
    case Owners of
        #{TxnId := Owner} ->
            #pending_txn{num_enqueues = NumEnqueues,
                         enqueue_bytes = EnqueueBytes,
                         settled = Settled} = maps:get(Owner, ByOwner),
            #{held => true,
              prepared => not is_pid(Owner),
              enqueues => NumEnqueues,
              enqueue_bytes => EnqueueBytes,
              settlements => map_size(Settled)};
        _ ->
            #{held => false}
    end.

-spec overview(state()) -> map().
overview(#?STATE{consumers = Cons,
                 enqueuers = Enqs,
                 msg_bytes_enqueue = EnqueueBytes,
                 msg_bytes_checkout = CheckoutBytes,
                 cfg = Cfg,
                 dlx = DlxState,
                 delayed = Delayed,
                 reclaimable_bytes = ReclaimableBytes,
                 messages = Messages,
                 returns = Returns,
                 waiting_consumers = WaitingConsumers} = State) ->
    Conf = #{name => Cfg#cfg.name,
             resource => Cfg#cfg.resource,
             dead_lettering_enabled => undefined =/= Cfg#cfg.dead_letter_handler,
             dead_letter_handler => Cfg#cfg.dead_letter_handler,
             overflow_strategy => Cfg#cfg.overflow_strategy,
             max_length => Cfg#cfg.max_length,
             max_bytes => Cfg#cfg.max_bytes,
             consumer_strategy => Cfg#cfg.consumer_strategy,
             expires => Cfg#cfg.expires,
             msg_ttl => Cfg#cfg.msg_ttl,
             delivery_limit => Cfg#cfg.delivery_limit,
             acquired_limit => Cfg#cfg.acquired_limit,
             consumer_resume_timeout_max =>
                 State#?STATE.resume#resume.timeout_max,
             consumer_disconnected_timeout => Cfg#cfg.consumer_disconnected_timeout,
             delayed_retry => Cfg#cfg.delayed_retry},
    SacOverview = case active_consumer(Cons) of
                      {SacConsumerKey, SacCon} ->
                          SacConsumerId = consumer_id(SacCon),
                          NumWaiting = length(WaitingConsumers),
                          #{single_active_consumer_id => SacConsumerId,
                            single_active_consumer_key => SacConsumerKey,
                            single_active_num_waiting_consumers => NumWaiting};
                      _ ->
                          #{}
                  end,
    MsgsRet = lqueue:len(Returns),

    #{num_active_priorities := NumActivePriorities,
      detail := Detail} = rabbit_fifo_pq:overview(Messages),

    {DelayedLen, NextDelayedAt, LastDelayedAt} =
        case Delayed of
            #delayed{next = undefined} ->
                {0, undefined, undefined};
            #delayed{next = {NextTs, _, _}, tree = Tree} ->
                {?TUPLE(LastTs, _), _} = gb_trees:largest(Tree),
                {gb_trees:size(Tree), NextTs, LastTs}
        end,
    Overview = #{type => ?STATE,
                 config => Conf,
                 num_consumers => map_size(Cons),
                 num_active_consumers => query_consumer_count(State),
                 num_detached_consumers =>
                     maps:size(maps:filter(fun (_, #consumer{status = S}) ->
                                                   is_tuple(S) andalso
                                                   element(1, S) == detached
                                           end, Cons)),
                 num_checked_out => num_checked_out(State),
                 num_enqueuers => maps:size(Enqs),
                 num_ready_messages => messages_ready(State),
                 num_ready_messages_return => MsgsRet,
                 num_delayed_messages => DelayedLen,
                 next_delayed_at => NextDelayedAt,
                 last_delayed_at => LastDelayedAt,
                 num_messages => messages_total(State),
                 enqueue_message_bytes => EnqueueBytes,
                 checkout_message_bytes => CheckoutBytes,
                 reclaimable_bytes_count => ReclaimableBytes,
                 %% The tick computes the overview, so an estimate has to do.
                 smallest_raft_index => smallest_raft_index(estimate, State),
                 num_active_priorities => NumActivePriorities,
                 messages_by_priority => Detail,
                 ingress_bytes_by_node => State#?STATE.ingress_bytes_by_node,
                 num_pending_txns => map_size(State#?STATE.txns#txns.by_owner),
                 num_pending_txn_posts => State#?STATE.txns#txns.num_enqueues,
                 num_pending_txn_retirements => num_txn_retirements(State#?STATE.txns)
                 },
    DlxOverview = dlx_overview(DlxState),
    maps:merge(maps:merge(Overview, DlxOverview), SacOverview).

-spec get_checked_out(consumer_key(), msg_id(), msg_id(), state()) ->
    [{msg_id(), {ra:index(), msg_header()}}].
get_checked_out(CKey, From, To, #?STATE{consumers = Consumers}) ->
    case find_consumer(CKey, Consumers) of
        {_CKey, #consumer{checked_out = Checked}} ->
            [begin
                 ?C_MSG(Msg) = maps:get(K, Checked),
                 I = get_msg_idx(Msg),
                 H = get_msg_header(Msg),
                 {K, {I, H}}
             end || K <- lists:seq(From, To), maps:is_key(K, Checked)];
        _ ->
            []
    end.

-spec version() -> pos_integer().
version() -> 10.

which_module(0) -> rabbit_fifo_v0;
which_module(1) -> rabbit_fifo_v1;
which_module(2) -> rabbit_fifo_v3;
which_module(3) -> rabbit_fifo_v3;
which_module(4) -> rabbit_fifo_v7;
which_module(5) -> rabbit_fifo_v7;
which_module(6) -> rabbit_fifo_v7;
which_module(7) -> rabbit_fifo_v7;
which_module(8) -> rabbit_fifo_v8;
which_module(9) -> rabbit_fifo_v9;
which_module(10) -> ?MODULE.

-define(AUX, aux_v5).
-define(DEFAULT_INGRESS_DECAY_MS, 60_000).

-record(ingress_aux,
        {last_totals = #{} :: #{node() | undefined => non_neg_integer()},
         estimators = #{} :: #{node() | undefined => ra_li:state()},
         decay_ms = ?DEFAULT_INGRESS_DECAY_MS :: pos_integer()}).

-record(snapshot, {index :: ra:index(),
                   timestamp :: milliseconds(),
                   messages_total = 0 :: non_neg_integer(),
                   reclaimable_bytes = 0 :: non_neg_integer(),
                   min_reclaimable = ?SNAP_MIN_RECLAIMABLE_B :: non_neg_integer()}).
-record(aux_gc, {last_raft_idx = 0 :: ra:index()}).
-record(?AUX, {name :: atom(),
               last_decorators_state :: term(),
               last_consumer_timeout =
                   infinity :: infinity | non_neg_integer(),
               gc = #aux_gc{} :: #aux_gc{},
               tick_pid :: undefined | pid(),
               cache = #{} :: map(),
               last_checkpoint :: tuple() | #snapshot{},
               ingress = #ingress_aux{} :: #ingress_aux{},
               has_decorators = unknown :: unknown | boolean()
              }).

init_aux(Name) when is_atom(Name) ->
    %% TODO: catch specific exception throw if table already exists
    ok = ra_machine_ets:create_table(rabbit_fifo_usage,
                                     [named_table, set, public,
                                      {write_concurrency, true}]),
    {_, SnapMinReclaimable} =
        persistent_term:get(quorum_queue_snapshot_config,
                            {?CHECK_MIN_INTERVAL_MS,
                             ?SNAP_MIN_RECLAIMABLE_B}),
    Range = max(1, SnapMinReclaimable - ?SNAP_MIN_RECLAIMABLE_LOW_B),
    MinReclaimable = ?SNAP_MIN_RECLAIMABLE_LOW_B + rand:uniform(Range),
    DecayMs = persistent_term:get(rabbit_fifo_ingress_decay_ms,
                                  ?DEFAULT_INGRESS_DECAY_MS),
    #?AUX{name = Name,
          last_checkpoint = #snapshot{index = 0,
                                      timestamp = erlang:system_time(millisecond),
                                      messages_total = 0,
                                      min_reclaimable = MinReclaimable},
          ingress = #ingress_aux{decay_ms = DecayMs}}.

update_ingress(Overview, Nodes, #ingress_aux{last_totals = LastTotals,
                                              estimators = Estimators0,
                                              decay_ms = DecayMs} = Ingress) ->
    NewTotals = maps:get(ingress_bytes_by_node, Overview, #{}),
    Ts = erlang:monotonic_time(millisecond),
    Estimators1 =
        maps:fold(fun(Node, NewTotal, Est) ->
                      case maps:find(Node, LastTotals) of
                          error ->
                              %% first observation of this node: totals are
                              %% cumulative since queue creation, so seed
                              %% the baseline only, don't feed the whole
                              %% lifetime total in as if it were this
                              %% tick's delta
                              Est;
                          {ok, LastTotal} ->
                              Delta = NewTotal - LastTotal,
                              Li0 = maps:get(Node, Est, ra_li:new(DecayMs)),
                              Li1 = ra_li:update(Delta, Ts, Li0),
                              Est#{Node => Li1}
                      end
                  end, Estimators0, NewTotals),
    ActiveNodes = sets:from_list(Nodes, [{version, 2}]),
    Estimators = maps:filter(fun(Node, _) ->
                                  Node =:= undefined orelse
                                  sets:is_element(Node, ActiveNodes)
                             end, Estimators1),
    Ingress#ingress_aux{last_totals = NewTotals,
                        estimators = Estimators}.

compute_ingress_rates(#ingress_aux{estimators = Estimators}) ->
    Ts = erlang:monotonic_time(millisecond),
    maps:map(fun(_Node, Li) -> ra_li:rate(Ts, Li) end, Estimators).

handle_aux(RaftState, Tag, Cmd, AuxPre, RaAux)
  when element(1, AuxPre) == aux_v2 orelse
       element(1, AuxPre) == aux ->
    Name = element(2, AuxPre),
    Aux = init_aux(Name),
    handle_aux(RaftState, Tag, Cmd, Aux, RaAux);
handle_aux(RaftState, Tag, Cmd, AuxV3, RaAux)
  when element(1, AuxV3) == aux_v3 ->
    AuxV4 = #?AUX{name = element(2, AuxV3),
                  last_decorators_state = element(3, AuxV3),
                  last_consumer_timeout = infinity,
                  gc = element(5, AuxV3),
                  tick_pid  = element(6, AuxV3),
                  cache = element(7, AuxV3),
                  last_checkpoint = element(8, AuxV3)
                 },
    handle_aux(RaftState, Tag, Cmd, AuxV4, RaAux);
handle_aux(RaftState, Tag, Cmd, AuxV4, RaAux)
  when element(1, AuxV4) == aux_v4 ->
    DecayMs = persistent_term:get(rabbit_fifo_ingress_decay_ms,
                                  ?DEFAULT_INGRESS_DECAY_MS),
    AuxV5 = #?AUX{name = element(2, AuxV4),
                  last_decorators_state = element(3, AuxV4),
                  last_consumer_timeout = element(4, AuxV4),
                  gc = element(5, AuxV4),
                  tick_pid = element(6, AuxV4),
                  cache = element(7, AuxV4),
                  last_checkpoint = element(8, AuxV4),
                  ingress = #ingress_aux{decay_ms = DecayMs}},
    handle_aux(RaftState, Tag, Cmd, AuxV5, RaAux);
handle_aux(leader, cast, eval,
           #?AUX{last_decorators_state = LastDec0,
                 last_consumer_timeout = LastConTimeout0,
                 last_checkpoint = Check0,
                 has_decorators = HasDecs0} = Aux0,
           RaAux) ->

    #?STATE{cfg = #cfg{resource = QName},
            next_consumer_timeout = NextConTimeout,
            reclaimable_bytes = ReclaimableBytes} = MacState =
        ra_aux:machine_state(RaAux),

    Ts = erlang:system_time(millisecond),
    EffMacVer = try ra_aux:effective_machine_version(RaAux) of
                    V -> V
                catch _:_ ->
                          %% this function is not available in older aux states.
                          %% this is a guess
                          undefined
                end,
    {Check, Effects0} = do_snapshot(EffMacVer, Ts, Check0, RaAux,
                                    ReclaimableBytes, false),

    %% this is called after each batch of commands have been applied
    %% set timer for message expire
    Effects1 = timer_effect(MacState, Effects0),
    %% if the timer has already elapsed (stale time from a prior leadership term)
    %% then set infinity to ensure a timer is started
    LastConTimeout = if LastConTimeout0 < Ts ->
                            infinity;
                        true ->
                            LastConTimeout0
                     end,

    Effects2 = maybe_add_consumer_timeout_effect(NextConTimeout,
                                                 LastConTimeout,
                                                 Effects1),
    HasDecs = has_decorators(QName, HasDecs0),
    {LastDec, Effects} = decorators_effects(HasDecs, MacState, LastDec0,
                                            Effects2),
    {no_reply, Aux0#?AUX{last_checkpoint = Check,
                         last_consumer_timeout = NextConTimeout,
                         last_decorators_state = LastDec,
                         has_decorators = HasDecs}, RaAux, Effects};
handle_aux(_RaftState, cast, eval,
           #?AUX{last_checkpoint = Check0} = Aux0, RaAux) ->

    Ts = erlang:system_time(millisecond),

    EffMacVer = ra_aux:effective_machine_version(RaAux),
    #?STATE{reclaimable_bytes = ReclaimableBytes} = ra_aux:machine_state(RaAux),
    {Check, Effects} = do_snapshot(EffMacVer, Ts, Check0, RaAux,
                                   ReclaimableBytes, false),
    {no_reply, Aux0#?AUX{last_checkpoint = Check}, RaAux, Effects};
handle_aux(_RaftState, cast, {#return{msg_ids = MsgIds,
                                      consumer_key = Key} = Ret, Corr, Pid},
           Aux0, RaAux0) ->
    case ra_aux:machine_state(RaAux0) of
        #?STATE{cfg = #cfg{delivery_limit = undefined,
                           acquired_limit = undefined},
                consumers = Consumers} ->
            case find_consumer(Key, Consumers) of
                {ConsumerKey, #consumer{checked_out = Checked}} ->
                    {RaAux, ToReturn} =
                        maps:fold(
                          fun (MsgId, ?C_MSG(Msg), {RA0, Acc}) ->
                                  Idx = get_msg_idx(Msg),
                                  Header = get_msg_header(Msg),
                                  %% it is possible this is not found if the consumer
                                  %% crashed and the message got removed
                                  case ra_aux:log_fetch(Idx, RA0) of
                                      {{_Term, _Meta, Cmd}, RA} ->
                                          RawMsg = get_msg_from_cmd(Cmd),
                                          {RA, [{MsgId, Idx, Header, RawMsg} | Acc]};
                                      {undefined, RA} ->
                                          {RA, Acc}
                                  end
                          end, {RaAux0, []}, maps:with(MsgIds, Checked)),

                    Appends = make_requeue(ConsumerKey, {notify, Corr, Pid},
                                           lists:sort(ToReturn), []),
                    {no_reply, Aux0, RaAux, Appends};
                _ ->
                    {no_reply, Aux0, RaAux0}
            end;
        _ ->
            %% for returns with a delivery or acquired limit set we can just
            %% return as before
            {no_reply, Aux0, RaAux0, [{append, Ret, {notify, Corr, Pid}}]}
    end;

handle_aux(RaftState, _, {handle_tick, [QName, Overview0, Nodes]},
           #?AUX{tick_pid = Pid, ingress = Ingress0,
                 last_decorators_state = LastDec0} = Aux, RaAux) ->
    Overview = Overview0#{members_info => ra_aux:members_info(RaAux)},
    Ingress = update_ingress(Overview0, Nodes, Ingress0),
    Aux1 = Aux#?AUX{ingress = Ingress},
    case RaftState of
        leader ->
            NewPid =
                case process_is_alive(Pid) of
                    false ->
                        rabbit_quorum_queue:handle_tick(QName, Overview, Nodes);
                    true ->
                        Pid
                end,
            %% Decorators can be added by a policy change or a plugin while
            %% the queue is idle and no `eval` follows.
            HasDecs = rabbit_quorum_queue:has_decorators(QName),
            {LastDec, Effects} = decorators_effects(HasDecs,
                                                    ra_aux:machine_state(RaAux),
                                                    LastDec0, []),
            {no_reply, Aux1#?AUX{tick_pid = NewPid,
                                 has_decorators = HasDecs,
                                 last_decorators_state = LastDec},
             RaAux, Effects};
        _ ->
            {no_reply, Aux1#?AUX{has_decorators = unknown}, RaAux, []}
    end;
handle_aux(_, _, {get_checked_out, ConsumerKey, MsgIds}, Aux0, RaAux0) ->
    #?STATE{cfg = #cfg{},
            consumers = Consumers} = ra_aux:machine_state(RaAux0),
    case Consumers of
        #{ConsumerKey := #consumer{checked_out = Checked}} ->
            {RaState, IdMsgs} =
                maps:fold(
                  fun (MsgId, ?C_MSG(Msg), {S0, Acc}) ->
                          Idx = get_msg_idx(Msg),
                          Header = get_msg_header(Msg),
                          %% it is possible this is not found if the consumer
                          %% crashed and the message got removed
                          case ra_aux:log_fetch(Idx, S0) of
                              {{_Term, _Meta, Cmd}, S} ->
                                  {S, [{MsgId, {Header, get_msg_from_cmd(Cmd)}} | Acc]};
                              {undefined, S} ->
                                  {S, Acc}
                          end
                  end, {RaAux0, []}, maps:with(MsgIds, Checked)),
            {reply, {ok, lists:keysort(1, IdMsgs)}, Aux0, RaState};
        _ ->
            {reply, {error, consumer_not_found}, Aux0, RaAux0}
    end;
handle_aux(RaState, Type, {resolve_txns, TxnIds}, Aux, RaAux) ->
    handle_aux(RaState, Type, {resolve_txns, TxnIds, []}, Aux, RaAux);
handle_aux(leader, _, {resolve_txns, Open, Prepared},
           #?AUX{name = Name, cache = Cache} = Aux, RaAux) ->
    {no_reply, Aux#?AUX{cache = rabbit_txn_resolver:resolve({Name, node()}, ?MODULE,
                                                         Open, Prepared, Cache)},
     RaAux};
handle_aux(_RaState, _, {resolve_txns, _Open, _Prepared}, Aux, RaAux) ->
    {no_reply, Aux, RaAux};
handle_aux(_RaState, cast, tick, #?AUX{name = _Name} = State0,
           RaAux) ->
    Aux = eval_gc(RaAux, ra_aux:machine_state(RaAux), State0),
    {no_reply, Aux, RaAux, []};
handle_aux(_RaState, cast, eol, #?AUX{name = Name} = Aux, RaAux) ->
    ets:delete(rabbit_fifo_usage, Name),
    {no_reply, Aux, RaAux};
handle_aux(_RaState, {call, _From}, oldest_entry_timestamp,
           #?AUX{cache = Cache} = Aux0, RaAux0) ->
    {CachedIdx, CachedTs} = maps:get(oldest_entry, Cache,
                                     {undefined, undefined}),
    case smallest_raft_index(ra_aux:machine_state(RaAux0)) of
        %% if there are no entries, we return current timestamp
        %% so that any previously obtained entries are considered
        %% older than this
        undefined ->
            Aux1 = Aux0#?AUX{cache = maps:remove(oldest_entry, Cache)},
            {reply, {ok, erlang:system_time(millisecond)}, Aux1, RaAux0};
        CachedIdx ->
            %% cache hit
            {reply, {ok, CachedTs}, Aux0, RaAux0};
        Idx when is_integer(Idx) ->
            case ra_aux:log_fetch(Idx, RaAux0) of
                {{_Term, #{ts := Timestamp}, _Cmd}, RaAux} ->
                    Aux1 = Aux0#?AUX{cache = Cache#{oldest_entry =>
                                                    {Idx, Timestamp}}},
                    {reply, {ok, Timestamp}, Aux1, RaAux};
                {undefined, RaAux} ->
                    %% fetch failed
                    {reply, {error, failed_to_get_timestamp}, Aux0, RaAux}
            end
    end;
handle_aux(_RaState, {call, _From}, {peek, Pos}, Aux0,
           RaAux0) ->
    MacState = ra_aux:machine_state(RaAux0),
    case query_peek(Pos, MacState) of
        {ok, Msg} ->
            Idx = get_msg_idx(Msg),
            Header = get_msg_header(Msg),
            %% need to re-hydrate from the log
            {{_, _, Cmd}, RaAux} = ra_aux:log_fetch(Idx, RaAux0),
            ActualMsg = get_msg_from_cmd(Cmd),
            {reply, {ok, {Header, ActualMsg}}, Aux0, RaAux};
        Err ->
            {reply, Err, Aux0, RaAux0}
    end;
handle_aux(_, _, garbage_collection, Aux, RaAux) ->
    {no_reply, force_eval_gc(RaAux, Aux), RaAux};
handle_aux(_RaState, _, force_checkpoint,
           #?AUX{last_checkpoint  = Check0} = Aux, RaAux) ->
    Ts = erlang:system_time(millisecond),
    #?STATE{cfg = #cfg{resource = QR},
            reclaimable_bytes = ReclaimableBytes} = ra_aux:machine_state(RaAux),
    ?LOG_DEBUG("~ts: rabbit_fifo: forcing snapshot at ~b",
               [rabbit_misc:rs(QR), ra_aux:last_applied(RaAux)]),
    EffMacVer = ra_aux:effective_machine_version(RaAux),
    {Check, Effects} = do_snapshot(EffMacVer, Ts, Check0, RaAux,
                                   ReclaimableBytes, true),
    {no_reply, Aux#?AUX{last_checkpoint = Check}, RaAux, Effects};
handle_aux(leader, _, {dlx, setup}, Aux, RaAux) ->
    #?STATE{dlx = DlxState,
            cfg = #cfg{dead_letter_handler = DLH,
                       resource = QRes}} = ra_aux:machine_state(RaAux),
    case DLH of
        at_least_once ->
            ensure_worker_started(QRes, DlxState);
        _ ->
            ok
    end,
    {no_reply, Aux, RaAux};
handle_aux(_, _, {dlx, teardown, Pid}, Aux, RaAux) ->
    terminate_dlx_worker(Pid),
    {no_reply, Aux, RaAux};
handle_aux(_, {call, _From}, get_ingress_rates,
           #?AUX{ingress = Ingress} = Aux, RaAux) ->
    Rates = compute_ingress_rates(Ingress),
    {reply, {ok, Rates}, Aux, RaAux};
handle_aux(_, _, Unhandled, Aux, RaAux) ->
    #?STATE{cfg = #cfg{resource = QR}} = ra_aux:machine_state(RaAux),
    ?LOG_DEBUG("~ts: rabbit_fifo: unhandled aux command ~P",
               [rabbit_misc:rs(QR), Unhandled, 10]),
    {no_reply, Aux, RaAux}.


eval_gc(RaAux, MacState,
        #?AUX{gc = #aux_gc{last_raft_idx = LastGcIdx} = Gc} = AuxState) ->
    {Idx, _} = ra_aux:log_last_index_term(RaAux),
    #?STATE{cfg = #cfg{resource = QR}} = ra_aux:machine_state(RaAux),
    {memory, Mem} = erlang:process_info(self(), memory),
    case messages_total(MacState) of
        0 when Idx > LastGcIdx andalso
               Mem > ?GC_MEM_LIMIT_B ->
            % elp:ignore W0047 (no_garbage_collect)
            garbage_collect(),
            {memory, MemAfter} = erlang:process_info(self(), memory),
            ?LOG_DEBUG("~ts: full GC sweep complete. "
                            "Process memory changed from ~.2fMB to ~.2fMB.",
                            [rabbit_misc:rs(QR), Mem/?MB, MemAfter/?MB]),
            AuxState#?AUX{gc = Gc#aux_gc{last_raft_idx = Idx}};
        _ ->
            AuxState
    end.

force_eval_gc(RaAux,
              #?AUX{gc = #aux_gc{last_raft_idx = LastGcIdx} = Gc} = AuxState) ->
    {Idx, _} = ra_aux:log_last_index_term(RaAux),
    #?STATE{cfg = #cfg{resource = QR}} = ra_aux:machine_state(RaAux),
    {memory, Mem} = erlang:process_info(self(), memory),
    case Idx > LastGcIdx of
        true ->
            % elp:ignore W0047 (no_garbage_collect)
            garbage_collect(),
            {memory, MemAfter} = erlang:process_info(self(), memory),
            ?LOG_DEBUG("~ts: full GC sweep complete. "
                            "Process memory changed from ~.2fMB to ~.2fMB.",
                             [rabbit_misc:rs(QR), Mem/?MB, MemAfter/?MB]),
            AuxState#?AUX{gc = Gc#aux_gc{last_raft_idx = Idx}};
        false ->
            AuxState
    end.

process_is_alive(Pid) when is_pid(Pid) ->
    is_process_alive(Pid);
process_is_alive(_) ->
    false.
%%% Queries

query_messages_ready(State) ->
    messages_ready(State).

query_messages_checked_out(#?STATE{consumers = Consumers}) ->
    maps:fold(fun (_, #consumer{checked_out = C}, S) ->
                      maps:size(C) + S
              end, 0, Consumers).

query_messages_total(State) ->
    messages_total(State).

query_processes(#?STATE{enqueuers = Enqs, consumers = Cons0}) ->
    Cons = maps:fold(fun(_, ?CONSUMER_PID(P) = V, S) ->
                             S#{P => V}
                     end, #{}, Cons0),
    maps:keys(maps:merge(Enqs, Cons)).


query_waiting_consumers(#?STATE{waiting_consumers = WaitingConsumers}) ->
    WaitingConsumers.

query_consumer_count(#?STATE{consumers = Consumers,
                             waiting_consumers = WaitingConsumers}) ->
    Up = maps:filter(fun(_ConsumerKey, #consumer{status = Status}) ->
                             %% TODO: should this really not include suspected
                             %% consumers?
                             is_atom(Status)
                     end, Consumers),
    maps:size(Up) + length(WaitingConsumers).

query_consumers(#?STATE{consumers = Consumers,
                        waiting_consumers = WaitingConsumers,
                        cfg = #cfg{consumer_strategy = ConsumerStrategy}}
                = State) ->
    ActiveActivityStatusFun =
    case ConsumerStrategy of
            competing ->
                fun(_ConsumerKey, #consumer{status = Status}) ->
                        case Status of
                            {suspected_down, _}  ->
                                {false, suspected_down};
                            {detached, _, _}  ->
                                {false, detached};
                            _ ->
                                {true, Status}
                        end
                end;
            single_active ->
                SingleActiveConsumer = query_single_active_consumer(State),
                fun(_, ?CONSUMER_TAG_PID(Tag, Pid)) ->
                        case SingleActiveConsumer of
                            {value, {Tag, Pid}} ->
                                {true, single_active};
                            _ ->
                                {false, waiting}
                        end
                end
        end,
    FromConsumers =
        maps:fold(fun (_, #consumer{status = cancelled}, Acc) ->
                          Acc;
                      (Key,
                       #consumer{cfg = #consumer_cfg{tag = Tag,
                                                     pid = Pid,
                                                     meta = Meta}} = Consumer,
                       Acc) ->
                          {Active, ActivityStatus} =
                              ActiveActivityStatusFun(Key, Consumer),
                          maps:put(Key,
                                   {Pid, Tag,
                                    maps:get(ack, Meta, undefined),
                                    maps:get(prefetch, Meta, undefined),
                                    Active,
                                    ActivityStatus,
                                    maps:get(args, Meta, []),
                                    maps:get(username, Meta, undefined)},
                                   Acc)
                  end, #{}, Consumers),
        FromWaitingConsumers =
            lists:foldl(
              fun ({_, #consumer{status = cancelled}},
                   Acc) ->
                      Acc;
                  ({Key,
                    #consumer{cfg = #consumer_cfg{tag = Tag,
                                                  pid = Pid,
                                                  meta = Meta}} = Consumer},
                   Acc) ->
                      {Active, ActivityStatus} =
                          ActiveActivityStatusFun(Key, Consumer),
                      maps:put(Key,
                               {Pid, Tag,
                                maps:get(ack, Meta, undefined),
                                maps:get(prefetch, Meta, undefined),
                                Active,
                                ActivityStatus,
                                maps:get(args, Meta, []),
                                maps:get(username, Meta, undefined)},
                               Acc)
              end, #{}, WaitingConsumers),
        maps:merge(FromConsumers, FromWaitingConsumers).


query_single_active_consumer(#?STATE{cfg = #cfg{consumer_strategy = single_active},
                                     consumers = Consumers} = State) ->
    try active_consumer(Consumers) of
        undefined ->
            {error, no_value};
        {_CKey, ?CONSUMER_TAG_PID(Tag, Pid)} ->
            {value, {Tag, Pid}}
    catch error:function_clause:_ ->
              %% the state may be v7, try that
              rabbit_fifo_v7:query_single_active_consumer(State)
    end;
query_single_active_consumer(MaybeV7)
  when is_tuple(MaybeV7) ->
    rabbit_fifo_v7:query_single_active_consumer(MaybeV7);
query_single_active_consumer(_) ->
    disabled.

query_stat(#?STATE{consumers = Consumers} = State) ->
    {messages_ready(State), maps:size(Consumers)}.

query_in_memory_usage(#?STATE{ }) ->
    {0, 0}.

query_stat_dlx(#?STATE{dlx = DlxState}) ->
    dlx_stat(DlxState).

query_peek(Pos, State0) when Pos > 0 ->
    case take_next_msg(State0) of
        empty ->
            {error, no_message_at_pos};
        {Msg, _State}
          when Pos == 1 ->
            {ok, unpack(Msg)};
        {_Msg, State} ->
            query_peek(Pos-1, State)
    end.

unpack(Packed) when ?IS_PACKED(Packed) ->
    ?MSG(?PACKED_IDX(Packed), ?PACKED_SZ(Packed));
unpack(Msg) ->
    Msg.

query_notify_decorators_info(#?STATE{consumers = Consumers} = State) ->
    MaxActivePriority = maps:fold(
                          fun(_, #consumer{credit = C,
                                           status = up,
                                           cfg = #consumer_cfg{priority = P}},
                              MaxP) when C > 0 ->
                                  case MaxP of
                                      empty -> P;
                                      MaxP when MaxP > P -> MaxP;
                                      _ -> P
                                  end;
                             (_, _, MaxP) ->
                                  MaxP
                          end, empty, Consumers),
    IsEmpty = (messages_ready(State) == 0),
    {MaxActivePriority, IsEmpty}.

-spec usage(atom()) -> float().
usage(Name) when is_atom(Name) ->
    ets:lookup_element(rabbit_fifo_usage, Name, 2, 0.0).

%%% Internal

messages_ready(#?STATE{messages = M,
                       returns = R}) ->
    rabbit_fifo_pq:len(M) + lqueue:len(R).

%% Messages ready plus delayed - used for limit calculations.
%% Delayed messages count towards the limit even though they're not ready.
messages_ready_plus_delayed(#?STATE{delayed = #delayed{tree = Tree}} = State) ->
    messages_ready(State) + gb_trees:size(Tree).

messages_total(#?STATE{messages_total = Total,
                       dlx = DlxState}) ->
    {DlxTotal, _} = dlx_stat(DlxState),
    Total + DlxTotal.

num_checked_out(#?STATE{consumers = Cons}) ->
    maps:fold(fun (_, #consumer{checked_out = C}, Acc) ->
                      maps:size(C) + Acc
              end, 0, Cons).

cancel_consumer(Meta, ConsumerKey,
                #?STATE{cfg = #cfg{consumer_strategy = competing}} = State,
                Effects, Reason) ->
    cancel_consumer0(Meta, ConsumerKey, State, Effects, Reason);
cancel_consumer(Meta, ConsumerKey,
                #?STATE{cfg = #cfg{consumer_strategy = single_active},
                        waiting_consumers = []} = State,
                Effects, Reason) ->
    %% single active consumer on, no consumers are waiting
    cancel_consumer0(Meta, ConsumerKey, State, Effects, Reason);
cancel_consumer(Meta, ConsumerKey,
                #?STATE{consumers = Cons0,
                        cfg = #cfg{consumer_strategy = single_active},
                        waiting_consumers = Waiting0} = State0,
               Effects0, Reason) ->
    %% single active consumer on, consumers are waiting
    case Cons0 of
        #{ConsumerKey := #consumer{status = _}} ->
            % The active consumer is to be removed
            cancel_consumer0(Meta, ConsumerKey, State0,
                             Effects0, Reason);
        _ ->
            % The cancelled consumer is not active or cancelled
            % Just remove it from idle_consumers
            case lists:keyfind(ConsumerKey, 1, Waiting0) of
                {_, ?CONSUMER_TAG_PID(T, P) = Con} ->
                    Waiting = lists:keydelete(ConsumerKey, 1, Waiting0),
                    Effects = cancel_consumer_effects({T, P}, State0, Effects0),
                    % A waiting consumer isn't supposed to have any checked out messages,
                    % so nothing special to do here
                    State = release_deferred_claims(ConsumerKey, Con, State0),
                    {State#?STATE{waiting_consumers = Waiting}, Effects};
                _ ->
                    {State0, Effects0}
            end
    end.

consumer_update_active_effects(#?STATE{cfg = #cfg{resource = QName}} = State,
                               #consumer{cfg = #consumer_cfg{meta = Meta,
                                                             pid = CPid,
                                                             tag = CTag,
                                                             credit_mode = Mode},
                                         delivery_count = DeliveryCount,
                                         credit = Credit,
                                         drain = Drain},
                               Active, ActivityStatus, Effects0) ->
    Ack = maps:get(ack, Meta, undefined),
    Prefetch = maps:get(prefetch, Meta, undefined),
    Args = maps:get(args, Meta, []),
    Effects = [{mod_call, rabbit_quorum_queue, update_consumer_handler,
                [QName, {CTag, CPid}, false, Ack, Prefetch,
                 Active, ActivityStatus, Args]} | Effects0],
    case Mode of
        {credited, _} when map_get(link_state_properties, Meta) =:= true ->
            Avail = case Active of
                        true -> messages_ready(State);
                        false -> 0
                    end,
            Reply = #credit_reply{ctag = CTag,
                                  delivery_count = DeliveryCount,
                                  credit = Credit,
                                  available = Avail,
                                  drain = Drain,
                                  properties = #{active => Active}},
            [{send_msg, CPid, Reply, ?DELIVERY_SEND_MSG_OPTS} | Effects];
        _ ->
            Effects
    end.

cancel_consumer0(Meta, ConsumerKey,
                 #?STATE{consumers = C0} = S0, Effects0, Reason) ->
    case C0 of
        #{ConsumerKey := Consumer} ->
            {S, Effects2} = maybe_return_all(Meta, ConsumerKey, Consumer,
                                             S0, Effects0, Reason),


            %% The effects are emitted before the consumer is actually removed
            %% if the consumer has unacked messages. This is a bit weird but
            %% in line with what classic queues do (from an external point of
            %% view)
            Effects = cancel_consumer_effects(consumer_id(Consumer), S, Effects2),
            {S, Effects};
        _ ->
            %% already removed: do nothing
            {S0, Effects0}
    end.

activate_next_consumer({State, Effects}) ->
    activate_next_consumer(State, Effects).

activate_next_consumer(#?STATE{cfg = #cfg{consumer_strategy = competing}} = State,
                       Effects) ->
    {State, Effects};
activate_next_consumer(#?STATE{consumers = Cons0,
                               waiting_consumers = Waiting0} = State0,
                       Effects0) ->
    %% invariant, the waiting list always need to be sorted by consumers that are
    %% up - then by priority
    NextConsumer =
        case Waiting0 of
            [{_, #consumer{status = up}} = Next | _] ->
                Next;
            _ ->
                undefined
        end,

    case {active_consumer(Cons0), NextConsumer} of
        {undefined, {NextCKey, #consumer{cfg = NextCCfg} = NextC}} ->
            Remaining = tl(Waiting0),
            %% TODO: can this happen?
            Consumer = case maps:get(NextCKey, Cons0, undefined) of
                           undefined ->
                               NextC;
                           Existing ->
                               %% there was an exisiting non-active consumer
                               %% just update the existing cancelled consumer
                               %% with the new config, keeping any claims
                               %% held by the waiting entry
                               #consumer{deferred_claims = NextClaims} = NextC,
                               add_deferred_claims(
                                 NextClaims,
                                 Existing#consumer{cfg = NextCCfg})
                       end,
            #?STATE{service_queue = ServiceQueue} = State0,
            ServiceQueue1 = maybe_queue_consumer(NextCKey,
                                                 Consumer,
                                                 ServiceQueue),
            State = State0#?STATE{consumers = Cons0#{NextCKey => Consumer},
                                  service_queue = ServiceQueue1,
                                  waiting_consumers = Remaining},
            Effects = consumer_update_active_effects(State, Consumer,
                                                     true, single_active,
                                                     Effects0),
            {State, Effects};
        {{ActiveCKey, #consumer{cfg = #consumer_cfg{priority = ActivePriority},
                                checked_out = ActiveChecked} = Active},
         {NextCKey, ?CONSUMER_PRIORITY(WaitingPriority) = Consumer}}
          when WaitingPriority > ActivePriority andalso
               map_size(ActiveChecked) == 0 ->
            Remaining = tl(Waiting0),
            %% the next consumer is a higher priority and should take over
            %% and this consumer does not have any pending messages
            #?STATE{service_queue = ServiceQueue} = State0,
            ServiceQueue1 = maybe_queue_consumer(NextCKey,
                                                 Consumer,
                                                 ServiceQueue),
            Cons1 = Cons0#{NextCKey => Consumer},
            Cons = maps:remove(ActiveCKey, Cons1),
            Waiting = add_waiting({ActiveCKey, Active}, Remaining),
            State = State0#?STATE{consumers = Cons,
                                  service_queue = ServiceQueue1,
                                  waiting_consumers = Waiting},
            Effects1 = consumer_update_active_effects(State, Active,
                                                      false, waiting,
                                                      Effects0),
            Effects = consumer_update_active_effects(State, Consumer,
                                                     true, single_active,
                                                     Effects1),
            {State, Effects};
        {{ActiveCKey, ?CONSUMER_PRIORITY(ActivePriority) = Active},
         {_NextCKey, ?CONSUMER_PRIORITY(WaitingPriority)}}
          when WaitingPriority > ActivePriority ->
            %% A higher priority consumer has attached but the current one has
            %% pending messages
            Cons = maps:update(ActiveCKey,
                               Active#consumer{status = quiescing},
                               Cons0),
            {State0#?STATE{consumers = Cons}, Effects0};
        _ ->
            %% no activation
            {State0, Effects0}
    end.

active_consumer({CKey, #consumer{status = Status} = Consumer, _I})
  when Status == up orelse
       Status == quiescing orelse
       Status == {suspected_down, up} orelse
       Status == {suspected_down, quiescing} ->
    {CKey, Consumer};
active_consumer({_CKey, #consumer{status = _}, I}) ->
    active_consumer(maps:next(I));
active_consumer(none) ->
    undefined;
active_consumer(M) when is_map(M) ->
    I = maps:iterator(M),
    active_consumer(maps:next(I)).

is_active(_ConsumerKey, #?STATE{cfg = #cfg{consumer_strategy = competing}}) ->
    %% all competing consumers are potentially active
    true;
is_active(ConsumerKey, #?STATE{cfg = #cfg{consumer_strategy = single_active},
                               consumers = Consumers}) ->
    case active_consumer(Consumers) of
        {ConsumerKey, _} ->
            true;
        _ ->
            false
    end.

maybe_return_all(#{system_time := Ts} = Meta, ConsumerKey,
                 #consumer{cfg = CCfg} = Consumer, S0,
                 Effects0, Reason) ->
    case Reason of
        cancel ->
            {update_or_remove_con(
               Meta, ConsumerKey,
               Consumer#consumer{cfg = CCfg#consumer_cfg{lifetime = once},
                                 credit = 0,
                                 status = cancelled},
               S0), Effects0};
        _ ->
            {Consumer1, S01} = orphan_settling(ConsumerKey, Consumer,
                                               Reason == down, S0),
            %% Stop `update_or_remove_con/4` moving a `quiescing` consumer to
            %% the waiting consumers.
            {S1, Effects} = return_all(Meta, S01, Effects0, ConsumerKey,
                                       Consumer1#consumer{status = cancelled},
                                       Reason == down),
            case S1#?STATE.consumers of
                #{ConsumerKey := _} ->
                    S2 = forget_resume(ConsumerKey, Consumer,
                                       release_deferred_claims(ConsumerKey,
                                                               Consumer, S1)),
                    {S2#?STATE{consumers = maps:remove(ConsumerKey,
                                                       S2#?STATE.consumers),
                               last_active = Ts},
                     Effects};
                _ ->
                    %% a lifetime=once consumer (e.g. a previously soft-cancelled
                    %% one, see the `cancel` branch above) can already have been
                    %% torn down by return_all/return_one's own call to
                    %% update_or_remove_con once its last checked-out message
                    %% was returned above. Its deferred claims were already
                    %% released there; doing so again here would duplicate them.
                    {S1#?STATE{last_active = Ts}, Effects}
            end
    end.

node_of(undefined) -> undefined;
node_of(Pid) when is_pid(Pid) -> node(Pid).

bump_ingress(Node, Size, Map) ->
    maps:update_with(Node, fun(V) -> V + Size end, Size, Map).

apply_enqueue(#{index := RaftIdx,
                system_time := Ts} = Meta, From,
              Seq, RawMsg, Size, State0) ->
    case maybe_enqueue(RaftIdx, Ts, From, Seq, RawMsg, Size, [], State0) of
        {ok, State1, Effects1} ->
            {MetaSize, BodySize} = Size,
            TotalSize = MetaSize + BodySize,
            IngressByNode = State1#?STATE.ingress_bytes_by_node,
            State2 = State1#?STATE{ingress_bytes_by_node =
                                   bump_ingress(node_of(From), TotalSize,
                                                IngressByNode)},
            checkout(Meta, State0, State2, Effects1);
        {out_of_sequence, State, Effects} ->
            {State, not_enqueued, Effects};
        {duplicate, State, Effects} ->
            {State, ok, Effects}
    end.


decr_total(#?STATE{messages_total = Tot} = State) ->
    State#?STATE{messages_total = Tot - 1}.

%% Delayed messages count towards max_length (see is_over_limit/1) but are
%% not reachable via take_next_msg/1. This means that a queue whose
%% overshoot consists entirely of delayed messages would leave drop_head
%% with nothing to drop, and evaluate_limit0/4 would never terminate.
%%
%% Ready and returned messages stay the preferred victims. Among delayed
%% messages the one with the soonest delivery time goes first, which means
%% that a client parking many far-future messages can hold a queue at its
%% limit and have every newly eligible message dropped ahead of them.
drop_head(State0, Effects) ->
    case take_next_msg(State0) of
        {Msg, State} ->
            drop_msg(Msg, State, Effects);
        empty ->
            case take_smallest_delayed(State0#?STATE.delayed) of
                {Msg, Delayed} ->
                    drop_msg(Msg, State0#?STATE{delayed = Delayed}, Effects);
                empty ->
                    {State0, Effects}
            end
    end.

drop_msg(Msg, #?STATE{reclaimable_bytes = ReclaimableBytes0} = State0,
         Effects) ->
    Header = get_msg_header(Msg),
    State = decr_total(add_bytes_drop(Header, State0)),
    #?STATE{cfg = #cfg{dead_letter_handler = DLH},
            dlx = DlxState} = State,
    {_, _RetainedBytes, DlxEffects} =
        discard_or_dead_letter([Msg], maxlen, DLH, DlxState),
    Size = get_header(size, Header),
    {State#?STATE{reclaimable_bytes =
                      ReclaimableBytes0 + Size + ?ENQ_OVERHEAD_B},
     add_drop_head_effects(DlxEffects, Effects)}.

add_drop_head_effects([{mod_call,
                        rabbit_global_counters,
                        messages_dead_lettered,
                        [Reason, rabbit_quorum_queue, Type, NewLen]}],
                      [{mod_call,
                        rabbit_global_counters,
                        messages_dead_lettered,
                        [Reason, rabbit_quorum_queue, Type, PrevLen]} | Rem]) ->
    %% combine global counter update effects to avoid bulding a huge list of
    %% effects if many messages are dropped at the same time as could happen
    %% when the `max_length' is changed via a configuration update.
    [{mod_call,
      rabbit_global_counters,
      messages_dead_lettered,
      [Reason, rabbit_quorum_queue, Type, PrevLen + NewLen]} | Rem];
add_drop_head_effects(New, Old) ->
    New ++ Old.

maybe_set_msg_ttl(Msg, RaCmdTs, Header,
                  #?STATE{cfg = #cfg{msg_ttl = MsgTTL}}) ->
    case mc:is(Msg) of
        true ->
            TTL = min(MsgTTL, mc:ttl(Msg)),
            update_expiry_header(RaCmdTs, TTL, Header);
        false ->
            update_expiry_header(RaCmdTs, MsgTTL, Header)
    end.

maybe_set_msg_delivery_count(Msg, Header) ->
    case mc:is(Msg) of
        true ->
            case mc:get_annotation(delivery_count, Msg) of
                undefined ->
                    Header;
                DelCnt ->
                    update_header(delivery_count, fun (_) -> DelCnt end,
                                  DelCnt, Header)
            end;
        false ->
            Header
    end.

update_expiry_header(_, undefined, Header) ->
    Header;
update_expiry_header(RaCmdTs, 0, Header) ->
    %% We do not comply exactly with the "TTL=0 models AMQP immediate flag" semantics
    %% as done for classic queues where the message is discarded if it cannot be
    %% consumed immediately.
    %% Instead, we discard the message if it cannot be consumed within the same millisecond
    %% when it got enqueued. This behaviour should be good enough.
    update_expiry_header(RaCmdTs + 1, Header);
update_expiry_header(RaCmdTs, TTL, Header) ->
    update_expiry_header(RaCmdTs + TTL, Header).

update_expiry_header(ExpiryTs, Header) ->
    update_header(expiry, fun(Ts) -> Ts end, ExpiryTs, Header).

make_msg(Idx, Sz)
  when Idx =< ?PACKED_IDX_MAX andalso
       (is_integer(Sz) andalso Sz =< ?PACKED_SZ_MAX) ->
       ?PACK(Idx, Sz);
make_msg(Idx, Hdr) ->
    ?MSG(Idx, Hdr).

maybe_enqueue(RaftIdx, Ts, undefined, undefined, RawMsg,
              {MetaSize, BodySize},
              Effects, #?STATE{msg_bytes_enqueue = Enqueue,
                               messages = Messages,
                               messages_total = Total} = State0) ->
    % direct enqueue without tracking
    Size = MetaSize + BodySize,
    Header0 = maybe_set_msg_ttl(RawMsg, Ts, Size, State0),
    Header = maybe_set_msg_delivery_count(RawMsg, Header0),
    Msg = make_msg(RaftIdx, Header),
    case get_delivery_time(Ts, RawMsg) of
        undefined ->
            Priority = msg_priority(RawMsg),
            State = State0#?STATE{msg_bytes_enqueue = Enqueue + Size,
                                  messages_total = Total + 1,
                                  messages = rabbit_fifo_pq:in(Priority, Msg,
                                                               Messages)
                                 },
            {ok, State, Effects};
        DeliveryTime ->
            Delayed = delayed_in(DeliveryTime, RaftIdx, Msg, undefined,
                                 State0#?STATE.delayed),
            State = State0#?STATE{msg_bytes_enqueue = Enqueue + Size,
                                  messages_total = Total + 1,
                                  delayed = Delayed},
            {ok, State, Effects}
    end;
maybe_enqueue(RaftIdx, Ts, From, MsgSeqNo, RawMsg,
              {MetaSize, BodySize} = MsgSize,
              Effects0, #?STATE{msg_bytes_enqueue = BytesEnqueued,
                                enqueuers = Enqueuers0,
                                messages = Messages,
                                reclaimable_bytes = ReclaimableBytes0,
                                messages_total = Total} = State0) ->
    Size = MetaSize + BodySize,
    case maps:get(From, Enqueuers0, undefined) of
        undefined ->
            State1 = State0#?STATE{enqueuers = Enqueuers0#{From => #enqueuer{}}},
            {Res, State, Effects} = maybe_enqueue(RaftIdx, Ts, From, MsgSeqNo,
                                                  RawMsg, MsgSize, Effects0,
                                                  State1),
            {Res, State, [{monitor, process, From} | Effects]};
        #enqueuer{next_seqno = MsgSeqNo} = Enq0 ->
            % it is the next expected seqno
            % TODO: it is not good to query the `mc' container inside the
            % statemachine as it may be modified to behave differently without
            % concern for the state machine
            Header0 = maybe_set_msg_ttl(RawMsg, Ts, Size, State0),
            Header = maybe_set_msg_delivery_count(RawMsg, Header0),
            Msg = make_msg(RaftIdx, Header),
            Enq = Enq0#enqueuer{next_seqno = MsgSeqNo + 1},
            case get_delivery_time(Ts, RawMsg) of
                undefined ->
                    MsgCache = case can_immediately_deliver(State0) of
                                   true ->
                                       {RaftIdx, RawMsg};
                                   false ->
                                       undefined
                               end,
                    Priority = msg_priority(RawMsg),
                    State = State0#?STATE{msg_bytes_enqueue =
                                              BytesEnqueued + Size,
                                          messages_total = Total + 1,
                                          messages = rabbit_fifo_pq:in(Priority,
                                                                       Msg,
                                                                       Messages),
                                          enqueuers = Enqueuers0#{From => Enq},
                                          msg_cache = MsgCache
                                         },
                    {ok, State, Effects0};
                DeliveryTime ->
                    Delayed = delayed_in(DeliveryTime, RaftIdx,
                                         Msg, undefined,
                                         State0#?STATE.delayed),
                    State = State0#?STATE{msg_bytes_enqueue =
                                              BytesEnqueued + Size,
                                          messages_total = Total + 1,
                                          enqueuers = Enqueuers0#{From => Enq},
                                          msg_cache = undefined,
                                          delayed = Delayed},
                    {ok, State, Effects0}
            end;
        #enqueuer{next_seqno = Next}
          when MsgSeqNo > Next ->
            %% TODO: when can this happen?
            State = State0#?STATE{reclaimable_bytes =
                                  ReclaimableBytes0 + Size + ?ENQ_OVERHEAD_B},
            {out_of_sequence, State, Effects0};
        #enqueuer{next_seqno = Next} when MsgSeqNo =< Next ->
            % duplicate delivery
            State = State0#?STATE{reclaimable_bytes =
                                  ReclaimableBytes0 + Size + ?ENQ_OVERHEAD_B},
            {duplicate, State, Effects0}
    end.

return(Meta, ConsumerKey, Consumer0,
       MsgIds, IncrDelCount, Anns, Effects0, State0)
  when is_map(Anns) ->
    Consumer = maybe_untimeout(Consumer0, MsgIds),
    {State2, Effects1} = return_multiple(Meta, ConsumerKey, Consumer,
                                         MsgIds, IncrDelCount, Anns,
                                         Effects0, State0),
    {State3, Effects2} = activate_next_consumer({State2, Effects1}),
    checkout(Meta, State0, State3, Effects2).

return_multiple(Meta, ConsumerKey, #consumer{checked_out = Checked} = Consumer,
                MsgIds, IncrDelCount, Anns, Effects0,
                #?STATE{consumers = Consumers} = State0) ->
    State1 = State0#?STATE{consumers = Consumers#{ConsumerKey => Consumer}},
    {State, Effects} =
        lists:foldl(
          fun(MsgId, Acc = {S0, E0}) ->
                  case Checked of
                      #{MsgId := CMsg} ->
                          return_one(Meta, MsgId, CMsg, IncrDelCount, Anns,
                                     S0, E0, ConsumerKey);
                      #{} ->
                          Acc
                  end
          end, {State1, Effects0}, MsgIds),
    {State, Effects}.

% used to process messages that are finished
complete(Meta, ConsumerKey, MsgIds,
         #consumer{checked_out = Checked0} = Con0,
         #?STATE{msg_bytes_checkout = BytesCheckout,
                 reclaimable_bytes = ReclBytes,
                 messages_total = Tot} = State0, Effects) ->
    {SettledSize, Checked}
        = lists:foldl(
            fun (MsgId, {S0, Ch0}) ->
                    case maps:take(MsgId, Ch0) of
                        {?C_MSG(Msg), Ch} ->
                            Hdr = get_msg_header(Msg),
                            S = get_header(size, Hdr) + S0,
                            {S, Ch};
                        error ->
                            {S0, Ch0}
                    end
            end, {0, Checked0}, MsgIds),
    Len = map_size(Checked0) - map_size(Checked),
    Con = Con0#consumer{checked_out = Checked,
                        credit = increase_credit(Con0, Len)},
    State1 = update_or_remove_con(Meta, ConsumerKey, Con, State0),
    {State1#?STATE{msg_bytes_checkout = BytesCheckout - SettledSize,
                   reclaimable_bytes =
                       ReclBytes + SettledSize + (Len * ?ENQ_OVERHEAD_B),
                   messages_total = Tot - Len},
     Effects}.

increase_credit(#consumer{cfg = #consumer_cfg{lifetime = once},
                          credit = Credit}, _) ->
    %% once consumers cannot increment credit
    Credit;
increase_credit(#consumer{cfg = #consumer_cfg{lifetime = auto,
                                              credit_mode = credited},
                          credit = Credit}, _) ->
    %% credit_mode: `credited' also doesn't automatically increment credit
    Credit;
increase_credit(#consumer{cfg = #consumer_cfg{lifetime = auto,
                                              credit_mode = {credited, _}},
                          credit = Credit}, _) ->
    %% credit_mode: `credited' also doesn't automatically increment credit
    Credit;
increase_credit(#consumer{cfg = #consumer_cfg{credit_mode =
                                              {simple_prefetch, MaxCredit}},
                          credit = Current}, Credit)
  when MaxCredit > 0 ->
    min(MaxCredit, Current + Credit);
increase_credit(#consumer{credit = Current}, Credit) ->
    Current + Credit.

maybe_untimeout(#consumer{status = {timeout, Status},
                          timed_out_msg_ids = TimedOut0} = C,
                MsgIds) ->
    case TimedOut0 -- MsgIds of
        [] ->
            C#consumer{status = Status,
                       timed_out_msg_ids = []};
        TimedOut ->
            C#consumer{timed_out_msg_ids = TimedOut}
    end;
maybe_untimeout(#consumer{} = Consumer, _MsgIds) ->
    Consumer.

complete_and_checkout(#{} = Meta, MsgIds, ConsumerKey,
                      #consumer{} = Con0,
                      Effects0, State0) ->
    Con1 = maybe_untimeout(Con0, MsgIds),
    {State1, Effects1} = complete(Meta, ConsumerKey, MsgIds,
                                  Con1, State0, Effects0),
    %% a completion could have removed the active/quiescing consumer
    Effects2 = add_active_effect(Con1, State1, Effects1),
    {State2, Effects} = activate_next_consumer(State1, Effects2),
    checkout(Meta, State0, State2, Effects).

add_active_effect(#consumer{status = quiescing} = Consumer,
                  #?STATE{cfg = #cfg{consumer_strategy = single_active},
                          consumers = Consumers} = State,
                  Effects) ->
    case active_consumer(Consumers) of
        undefined ->
            consumer_update_active_effects(State, Consumer, false,
                                           waiting, Effects);
        _ ->
            Effects
    end;
add_active_effect(_, _, Effects) ->
    Effects.

cancel_consumer_effects(ConsumerId,
                        #?STATE{cfg = #cfg{resource = QName}},
                        Effects) when is_tuple(ConsumerId) ->
    [{mod_call, rabbit_quorum_queue,
      cancel_consumer_handler, [QName, ConsumerId]} | Effects].

update_msg_header(Key, Fun, Def, Msg) ->
    ?MSG(get_msg_idx(Msg),
         update_header(Key, Fun, Def, get_msg_header(Msg))).

update_header(expiry, _, Expiry, Size)
  when is_integer(Size) ->
    ?TUPLE(Size, Expiry);
update_header(Key, UpdateFun, Default, Size)
  when is_integer(Size) ->
    update_header(Key, UpdateFun, Default, #{size => Size});
update_header(Key, UpdateFun, Default, ?TUPLE(Size, Expiry))
  when is_integer(Size) andalso
       is_integer(Expiry) ->
    update_header(Key, UpdateFun, Default, #{size => Size,
                                             expiry => Expiry});
update_header(Key, UpdateFun, Default, Header)
  when is_map_key(size, Header) ->
    maps:update_with(Key, UpdateFun, Default, Header).

get_msg_idx(?MSG(Idx, _Header)) ->
    Idx;
get_msg_idx(Packed) when ?IS_PACKED(Packed) ->
    ?PACKED_IDX(Packed).

get_msg_header(?MSG(_Idx, Header)) ->
    Header;
get_msg_header(Packed) when ?IS_PACKED(Packed) ->
    ?PACKED_SZ(Packed).

get_header(size, Size)
  when is_integer(Size) ->
    Size;
get_header(_Key, Size)
  when is_integer(Size) ->
    undefined;
get_header(size, ?TUPLE(Size, Expiry))
  when is_integer(Size) andalso
       is_integer(Expiry) ->
    Size;
get_header(expiry, ?TUPLE(Size, Expiry))
  when is_integer(Size) andalso
       is_integer(Expiry) ->
    Expiry;
get_header(_Key, ?TUPLE(Size, Expiry))
  when is_integer(Size) andalso
       is_integer(Expiry) ->
    undefined;
get_header(Key, Header)
  when is_map(Header) andalso
       is_map_key(size, Header) ->
    maps:get(Key, Header, undefined).

annotate_msg(Header, Msg0) ->
    case mc:is(Msg0) of
        true when is_map(Header) ->
            Msg1 = maps:fold(fun mc:set_annotation/3, Msg0,
                             maps:get(anns, Header, #{})),
            Msg2 = case Header of
                      #{acquired_count := AcqCount} ->
                          mc:set_annotation(acquired_count, AcqCount, Msg1);
                      _ ->
                          Msg1
                  end,
            case Header of
                #{delivery_count := DelCount} ->
                    mc:set_annotation(delivery_count, DelCount, Msg2);
                _ ->
                    Msg2
            end;
        _ ->
            Msg0
    end.

return_one(#{system_time := Ts} = Meta, MsgId,
           ?C_MSG(Msg0), DeliveryFailed, Anns,
           #?STATE{returns = Returns,
                   delayed = Delayed,
                   consumers = Consumers,
                   dlx = DlxState0,
                   reclaimable_bytes = ReclaimableBytes0,
                   last_command_time = LastTs,
                   cfg = #cfg{delayed_retry = DelayedRetry,
                              dead_letter_handler = DLH} = Cfg} = State0,
           Effects0, ConsumerKey) ->
    %% Use monotonic timestamp to prevent message reordering due to
    %% non-monotonic Ra timestamps.
    MonotonicTs = max(LastTs, Ts),
    #consumer{checked_out = Checked0} = Con0 = maps:get(ConsumerKey, Consumers),
    Msg = incr_msg_headers(Msg0, DeliveryFailed, Anns),
    Header = get_msg_header(Msg),

    case is_limit_exceeded(Header, Cfg) of
        true ->
            {DlxState, RetainedBytes, DlxEffects} =
                discard_or_dead_letter([Msg], delivery_limit, DLH, DlxState0),
            %% subtract retained bytes as complete/6 will add them on irrespective
            %% of dead letter strategy, alt, consider adding a new argument to
            %% indicate if message ids were retained
            State1 = State0#?STATE{dlx = DlxState,
                                   reclaimable_bytes =
                                       ReclaimableBytes0 - RetainedBytes},
            {State, Effects} = complete(Meta, ConsumerKey, [MsgId],
                                        Con0, State1, Effects0),
            {State, Effects ++ DlxEffects};
        false ->
            Checked = maps:remove(MsgId, Checked0),
            Con = Con0#consumer{checked_out = Checked,
                                credit = increase_credit(Con0, 1)},
            State1 = case should_delay(DeliveryFailed, DelayedRetry,
                                       MonotonicTs, Header, Anns) of
                         {true, ReadyAt, DeferralToken} ->
                             Idx = get_msg_idx(Msg),
                             State0#?STATE{delayed = delayed_in(ReadyAt, Idx,
                                                                Msg, DeferralToken,
                                                                Delayed)};
                         false ->
                             State0#?STATE{returns = lqueue:in(Msg, Returns)}
                     end,
            State = update_or_remove_con(Meta, ConsumerKey, Con, State1),
            {add_bytes_return(Header, State), Effects0}
    end.

is_limit_exceeded(Header, #cfg{delivery_limit = DeliveryLimit,
                               acquired_limit = AcquiredLimit}) ->
    is_count_over(get_header(delivery_count, Header), DeliveryLimit) orelse
    is_count_over(get_header(acquired_count, Header), AcquiredLimit).

is_count_over(Count, Limit) ->
    is_integer(Count) andalso is_integer(Limit) andalso Count > Limit.

get_delivery_time(Ts, Msg) ->
    case mc:is(Msg) of
        true ->
            case mc:get_annotation(?ANN_DELIVERY_TIME, Msg) of
                undefined ->
                    undefined;
                DelTime when DelTime =< Ts ->
                    undefined;
                DelTime ->
                    DelTime
            end;
        false ->
            undefined
    end.


should_delay(DeliveryFailed, DelayedRetry, Ts, Header, Anns) ->
    case Anns of
        #{?DELIVERY_TIME_ANN_KEY := DeliveryTime}
          when is_integer(DeliveryTime),
               DeliveryTime > Ts ->
            %% Deferral tokens are only honoured when the client explicitly
            %% sets a delivery time; the delayed-retry path never creates a
            %% deferred entry so that tokens remain a purely client-driven
            %% mechanism.
            DeferralToken = maps:get(?DEFERRAL_TOKEN_ANN_KEY, Anns, undefined),
            {true, DeliveryTime, DeferralToken};
        _ ->
            case should_delay0(DeliveryFailed, DelayedRetry, Ts, Header) of
                {true, ReadyAt} ->
                    {true, ReadyAt, undefined};
                false ->
                    false
            end
    end.

should_delay0(_DeliveryFailed, disabled, _Ts, _Header) ->
    false;
should_delay0(_DeliveryFailed, {all, Min, Max}, Ts, Header) ->
    {true, calculate_ready_at(Ts, Min, Max, Header)};
should_delay0(true, {failed, Min, Max}, Ts, Header) ->
    {true, calculate_ready_at(Ts, Min, Max, Header)};
should_delay0(false, {failed, _, _}, _Ts, _Header) ->
    false;
should_delay0(false, {returned, Min, Max}, Ts, Header) ->
    {true, calculate_ready_at(Ts, Min, Max, Header)};
should_delay0(true, {returned, _, _}, _Ts, _Header) ->
    false.

calculate_ready_at(Ts, Min, Max, Header) ->
    DeliveryCount = case get_header(delivery_count, Header) of
                        undefined -> 1;
                        DC -> max(1, DC)
                    end,
    Delay = min(Min * DeliveryCount, Max),
    Ts + Delay.

return_all(Meta, #?STATE{consumers = Cons} = State0, Effects0, ConsumerKey,
           #consumer{checked_out = Checked0} = Con, DeliveryFailed) ->
    State = State0#?STATE{consumers = Cons#{ConsumerKey => Con}},
    %% Messages with a pending settlement are not returned implicitly.
    Checked = maps:without(maps:keys(settling_msg_ids(ConsumerKey, State0)), Checked0),
    maps:fold(fun (MsgId, CMsg, {S, E}) ->
                      return_one(Meta, MsgId, CMsg, DeliveryFailed, #{},
                                 S, E, ConsumerKey)
              end, {State, Effects0}, maps:iterator(Checked, ordered)).

reset_consumer_timeout(State, Effects) ->
    case next_consumer_timeout(State) of
        infinity ->
            {State#?STATE{next_consumer_timeout = infinity}, Effects};
        Timeout ->
            {State#?STATE{next_consumer_timeout = Timeout},
             [{timer, evaluate_consumer_timeout, Timeout, {abs, true}} | Effects]}
    end.

checkout(Meta, OldState, State, Effects) ->
    checkout(Meta, OldState, State, Effects, ok).

checkout(#{index := Index} = Meta,
         #?STATE{} = OldState,
         State00, Effects00, Reply) ->
    %% Claimed deferred messages go out before the ready backlog is serviced:
    %% the client asked for these specific messages, so the credit it granted
    %% must reach them rather than being spent on whatever else is queued.
    {State01, Effects01} = deliver_claimed(Meta, State00, Effects00),
    {State0, Effects0} = deliver_resumed(Meta, State01, Effects01),
    {#?STATE{cfg = #cfg{dead_letter_handler = DLH},
             dlx = DlxState0} = State1, _ExpiredMsg, Effects1} =
        checkout0(Meta, checkout_one(Meta, false, State0, Effects0), #{}),
    {DlxState, DlxDeliveryEffects} = dlx_checkout(DLH, DlxState0),
    %% TODO: only update dlx state if it has changed?
    %% by this time the cache should be used
    State2 = State1#?STATE{msg_cache = undefined,
                           dlx = DlxState},
    Effects2 = DlxDeliveryEffects ++ Effects1,
    {State, Effects} = evaluate_limit(Index, OldState, State2, Effects2),
    {maybe_clear_unsorted_pq(State), Reply, Effects}.

maybe_clear_unsorted_pq(#?STATE{txns = #txns{unsorted_pq = true} = Txns,
                                messages = Messages} = State) ->
    case rabbit_fifo_pq:len(Messages) of
        0 ->
            State#?STATE{txns = Txns#txns{unsorted_pq = false}};
        _ ->
            State
    end;
maybe_clear_unsorted_pq(State) ->
    State.

checkout0(Meta, {success, ConsumerKey, MsgId,
                 Msg, ExpiredMsg, State, Effects},
          SendAcc0) ->
    DelMsg = {MsgId, Msg},
    SendAcc = case SendAcc0 of
                  #{ConsumerKey := LogMsgs} ->
                      SendAcc0#{ConsumerKey := [DelMsg | LogMsgs]};
                  #{} ->
                      SendAcc0#{ConsumerKey => [DelMsg]}
              end,
    checkout0(Meta, checkout_one(Meta, ExpiredMsg, State, Effects), SendAcc);
checkout0(_Meta, {_Activity, ExpiredMsg, State, Effects}, SendAcc) ->
    {State, ExpiredMsg, Effects ++ delivery_effects(SendAcc, State)}.

evaluate_limit(Idx, State1, State2, OuterEffects) ->
    case evaluate_limit0(Idx, State1, State2, []) of
        {State, []} ->
            {State, OuterEffects};
        {State, Effects} ->
            {State, OuterEffects ++ lists:reverse(Effects)}
    end.

evaluate_limit0(_Index,
                #?STATE{cfg = #cfg{max_length = undefined,
                                   max_bytes = undefined}},
                #?STATE{cfg = #cfg{max_length = undefined,
                                   max_bytes = undefined}} = State,
                Effects) ->
    {State, Effects};
evaluate_limit0(_Index, _BeforeState,
                #?STATE{cfg = #cfg{max_length = undefined,
                                   max_bytes = undefined},
                        enqueuers = Enqs0} = State0,
                Effects0) ->
    %% max_length and/or max_bytes policies have just been deleted
    {Enqs, Effects} = unblock_enqueuers(Enqs0, Effects0),
    {State0#?STATE{enqueuers = Enqs}, Effects};
evaluate_limit0(Index, BeforeState,
                #?STATE{cfg = #cfg{overflow_strategy = Strategy},
                        enqueuers = Enqs0} = State0,
                Effects0) ->
    case is_over_limit(State0) of
        true when Strategy == drop_head ->
            case drop_head(State0, Effects0) of
                {State0, Effects} ->
                    %% there is nothing left that drop_head can drop, so
                    %% stop here rather than spin. Exceeding the limit is
                    %% recoverable, an apply/3 that never returns is not:
                    %% it would hang every member on the same command.
                    {State0, Effects};
                {State, Effects} ->
                    evaluate_limit0(Index, BeforeState, State, Effects)
            end;
        true when Strategy == reject_publish ->
            %% generate send_msg effect for each enqueuer to let them know
            %% they need to block
            {Enqs, Effects} =
                maps:fold(
                  fun (P, #enqueuer{blocked = undefined} = E0, {Enqs, Acc}) ->
                          E = E0#enqueuer{blocked = Index},
                          {Enqs#{P => E},
                           [{send_msg, P, {queue_status, reject_publish},
                             [ra_event]} | Acc]};
                      (_P, _E, Acc) ->
                          Acc
                  end, {Enqs0, Effects0}, Enqs0),
            {State0#?STATE{enqueuers = Enqs}, Effects};
        false when Strategy == reject_publish ->
            %% TODO: optimise as this case gets called for every command
            %% pretty much
            Before = is_below_soft_limit(BeforeState),
            case {Before, is_below_soft_limit(State0)} of
                {false, true} ->
                    %% we have moved below the lower limit
                    {Enqs, Effects} = unblock_enqueuers(Enqs0, Effects0),
                    {State0#?STATE{enqueuers = Enqs}, Effects};
                _ ->
                    {State0, Effects0}
            end;
        false ->
            {State0, Effects0}
    end.

unblock_enqueuers(Enqs0, Effects0) ->
    maps:fold(
      fun (P, #enqueuer{} = E0, {Enqs, Acc})  ->
              E = E0#enqueuer{blocked = undefined},
              {Enqs#{P => E},
               [{send_msg, P, {queue_status, go}, [ra_event]}
               | Acc]};
          (_P, _E, Acc) ->
              Acc
      end, {Enqs0, Effects0}, Enqs0).

%% [6,5,4,3,2,1] -> [[1,2],[3,4],[5,6]]
chunk_disk_msgs([], _Bytes, [[] | Chunks]) ->
    Chunks;
chunk_disk_msgs([], _Bytes, Chunks) ->
    Chunks;
chunk_disk_msgs([{_MsgId, Msg} = ConsumerMsg | Rem],
                Bytes, Chunks)
  when Bytes >= ?DELIVERY_CHUNK_LIMIT_B ->
    Size = get_header(size, get_msg_header(Msg)),
    chunk_disk_msgs(Rem, Size, [[ConsumerMsg] | Chunks]);
chunk_disk_msgs([{_MsgId, Msg} = ConsumerMsg | Rem], Bytes,
                [CurChunk | Chunks]) ->
    Size = get_header(size, get_msg_header(Msg)),
    chunk_disk_msgs(Rem, Bytes + Size, [[ConsumerMsg | CurChunk] | Chunks]).

delivery_effects(AccMap, _State)
  when map_size(AccMap) =:= 0 ->
    %% does this ever happen?
    [];
delivery_effects(AccMap, State) ->
    Effs = maps:fold(fun(C, DiskMsgs, Efs)
                           when is_list(DiskMsgs) ->
                             lists:foldl(
                               fun (Msgs, E) ->
                                       [delivery_effect(C, Msgs, State) | E]
                               end, Efs, chunk_disk_msgs(DiskMsgs, 0, [[]]))
                     end, [], AccMap),
    lists:reverse(Effs).

take_next_msg(#?STATE{returns = Returns0,
                      messages = Messages0} = State) ->
    case lqueue:out(Returns0) of
        {{value, NextMsg}, Returns} ->
            {NextMsg, State#?STATE{returns = Returns}};
        {empty, _} ->
            case rabbit_fifo_pq:out(Messages0) of
                empty ->
                    empty;
                {Msg, Messages} ->
                    {Msg, State#?STATE{messages = Messages}}
            end
    end.

take_next_delayed(_Ts, #delayed{next = undefined}) ->
    empty;
take_next_delayed(Ts, #delayed{next = {ReadyAt, _, _}} = Delayed)
  when Ts >= ReadyAt ->
    take_smallest_delayed(Delayed);
take_next_delayed(_Ts, #delayed{}) ->
    empty.

%% Take the delayed message with the soonest delivery time, whether or not
%% that time has arrived. Callers that must respect the delivery time go
%% through take_next_delayed/2.
take_smallest_delayed(#delayed{next = {ReadyAt, Idx, Msg},
                               tree = Tree0,
                               deferred = Deferred0}) ->
    Key = ?TUPLE(ReadyAt, Idx),
    Tree = gb_trees:delete(Key, Tree0),
    Deferred = remove_deferred_key(Key, get_deferral_token(Msg), Deferred0),
    Delayed = #delayed{tree = Tree,
                       next = update_delayed_next(Tree),
                       deferred = Deferred},
    {Msg, Delayed};
take_smallest_delayed(#delayed{}) ->
    empty.

%% Take all ready delayed messages (for promoting to returns queue)
take_ready_delayed(Ts, Delayed) ->
    take_ready_delayed(Ts, Delayed, []).

take_ready_delayed(Ts, Delayed0, Acc) ->
    case take_next_delayed(Ts, Delayed0) of
        {Msg, Delayed} ->
            take_ready_delayed(Ts, Delayed, [Msg | Acc]);
        empty ->
            {lists:reverse(Acc), Delayed0}
    end.

take_delayed_for_retry(all, _Ts, #delayed{tree = Tree}) ->
    Msgs = gb_trees:values(Tree),
    {Msgs, #delayed{tree = gb_trees:empty(), next = undefined}};
take_delayed_for_retry(0, _Ts, Delayed) ->
    {[], Delayed};
take_delayed_for_retry(N, Ts, Delayed) when is_integer(N), N > 0 ->
    take_delayed_for_retry(N, Ts, Delayed, []).

take_delayed_for_retry(0, _Ts, Delayed, Acc) ->
    {lists:reverse(Acc), Delayed};
take_delayed_for_retry(N, Ts, #delayed{tree = Tree0,
                                       deferred = Deferred0} = Delayed0, Acc) ->
    case gb_trees:is_empty(Tree0) of
        true ->
            {lists:reverse(Acc), Delayed0};
        false ->
            {Key, Msg, Tree} = gb_trees:take_smallest(Tree0),
            Next = case gb_trees:is_empty(Tree) of
                       true ->
                           undefined;
                       false ->
                           {NextKey, NextMsg} = gb_trees:smallest(Tree),
                           ?TUPLE(ReadyAt, Idx) = NextKey,
                           {ReadyAt, Idx, NextMsg}
                   end,
            Deferred = remove_deferred_key(Key, get_deferral_token(Msg), Deferred0),
            Delayed = #delayed{tree = Tree, next = Next, deferred = Deferred},
            take_delayed_for_retry(N - 1, Ts, Delayed, [Msg | Acc])
    end.

%% The deferral token, if any, was merged into the message header's anns by
%% incr_msg_headers/3 when the message was parked, so it can be read back
%% without a Raft log read.
get_deferral_token(Msg) ->
    case get_header(anns, get_msg_header(Msg)) of
        undefined -> undefined;
        Anns -> maps:get(?DEFERRAL_TOKEN_ANN_KEY, Anns, undefined)
    end.

%% Drop a single tree key from its token's key list, dropping the token
%% entirely once its last key is removed. A message without a token was
%% never added to Deferred, so there is nothing to look up.
remove_deferred_key(_Key, undefined, Deferred) ->
    Deferred;
remove_deferred_key(Key, Token, Deferred) ->
    case maps:find(Token, Deferred) of
        {ok, Keys} ->
            case lists:delete(Key, Keys) of
                [] -> maps:remove(Token, Deferred);
                Remaining -> Deferred#{Token => Remaining}
            end;
        error ->
            Deferred
    end.

%% Move the given tokens' keys out of the shared deferred map. A token that
%% is not there is silently skipped: it may never have been issued, it may
%% already be claimed by another consumer, or its last parked message may
%% have been promoted by its delivery time in the meantime.
claim_deferred(Tokens, Delayed) ->
    claim_deferred(Tokens, Delayed, #{}).

claim_deferred([], Delayed, Claims) ->
    {Claims, Delayed};
claim_deferred([Token | Rem], #delayed{deferred = Deferred0} = Delayed0,
               Claims0) ->
    case maps:take(Token, Deferred0) of
        {Keys, Deferred} ->
            %% Keys are prepended as messages are parked, so reverse them
            %% here to drain the claim oldest first.
            Claims = Claims0#{Token => lists:reverse(Keys)},
            claim_deferred(Rem, Delayed0#delayed{deferred = Deferred}, Claims);
        error ->
            claim_deferred(Rem, Delayed0, Claims0)
    end.

add_deferred_claims(Claims, Con) when map_size(Claims) =:= 0 ->
    Con;
add_deferred_claims(Claims, #consumer{deferred_claims = Claims0} = Con) ->
    %% Merge the key lists rather than the maps: a token can be claimed
    %% again while an earlier claim of it still has keys left to deliver.
    Claims1 = maps:fold(
                fun(Token, Keys, Acc) ->
                        maps:update_with(Token,
                                         fun(Existing) -> Existing ++ Keys end,
                                         Keys, Acc)
                end, Claims0, Claims),
    Con#consumer{deferred_claims = Claims1}.

%% Record that ConsumerKey now holds a non-empty claim, going by Con's
%% deferred_claims (i.e. after add_deferred_claims/2 merged in this claim),
%% rather than re-deriving it from the claim just added: add_deferred_claims
%% only ever adds keys, so this is never wrong, and it stays correct even if
%% Con already held claims before this particular claim call.
note_claimed(_ConsumerKey, #consumer{deferred_claims = Claims},
             #?STATE{claimed_consumers = Claimed})
  when map_size(Claims) =:= 0 ->
    Claimed;
note_claimed(ConsumerKey, _Con, #?STATE{claimed_consumers = Claimed}) ->
    maps:put(ConsumerKey, true, Claimed).

%% Return a departing consumer's outstanding claims to the shared deferred
%% map. The messages are still parked, so this keeps them reachable by their
%% tokens instead of only by their delivery time.
release_deferred_claims(_ConsumerKey, #consumer{deferred_claims = Claims}, State)
  when map_size(Claims) =:= 0 ->
    State;
release_deferred_claims(ConsumerKey, #consumer{deferred_claims = Claims},
                        #?STATE{delayed = #delayed{tree = Tree,
                                                   deferred = Deferred0}
                                = Delayed,
                                claimed_consumers = Claimed} = State) ->
    Deferred = maps:fold(
                 fun(Token, Keys0, Acc) ->
                         case [K || K <- Keys0, gb_trees:is_defined(K, Tree)] of
                             [] ->
                                 Acc;
                             Keys ->
                                 %% the deferred map holds keys newest first,
                                 %% a claim holds them oldest first
                                 Rev = lists:reverse(Keys),
                                 maps:update_with(
                                   Token,
                                   fun(Existing) -> Existing ++ Rev end,
                                   Rev, Acc)
                         end
                 end, Deferred0, Claims),
    State#?STATE{delayed = Delayed#delayed{deferred = Deferred},
                claimed_consumers = maps:remove(ConsumerKey, Claimed)}.

%% Deliver, ahead of the ready backlog, the messages each consumer has
%% claimed by deferral token, as far as its credit allows.
%%
%% An empty delayed tree, or an empty claimed_consumers, means no claim can
%% resolve to a message, which is the case for every queue not using
%% deferral, so the scan is skipped entirely there. Otherwise, only the
%% consumers named in claimed_consumers are visited, so the cost of this
%% scan is bounded by the number of outstanding claims, not by the total
%% number of consumers on the queue.
%%
%% claimed_consumers is conservative: a key is only ever dropped once this
%% scan, or a claim release, directly observes that key holds no claim, so
%% it may lag a checkout or two after the last of a consumer's claims
%% drains, but it can never be missing a key that still holds a claim.
%% A claimed key whose message has left the tree is dropped when the claim
%% is next consulted, so a consumer that claims tokens and then never grants
%% the credit to collect them can hold on to stale keys until it detaches.
deliver_claimed(_Meta, #?STATE{delayed = #delayed{next = undefined}} = State,
                Effects) ->
    {State, Effects};
deliver_claimed(_Meta, #?STATE{claimed_consumers = Claimed} = State, Effects)
  when map_size(Claimed) =:= 0 ->
    {State, Effects};
deliver_claimed(Meta, #?STATE{claimed_consumers = Claimed} = State, Effects) ->
    {State1, Effects1, Claimed1} =
        maps:fold(
          fun(ConsumerKey, true, {S, E, ClaimedAcc}) ->
                  case S#?STATE.consumers of
                      #{ConsumerKey := #consumer{deferred_claims = C,
                                                 credit = Credit,
                                                 status = up}}
                        when map_size(C) > 0 andalso Credit > 0 ->
                          {S1, E1} = deliver_claimed_to(Meta, ConsumerKey, S, E),
                          #{ConsumerKey := #consumer{deferred_claims = C1}} =
                              S1#?STATE.consumers,
                          case map_size(C1) > 0 of
                              true -> {S1, E1, ClaimedAcc};
                              false -> {S1, E1, maps:remove(ConsumerKey, ClaimedAcc)}
                          end;
                      #{ConsumerKey := #consumer{deferred_claims = C}} ->
                          %% present but not eligible for delivery right now
                          %% (not up, no credit, or nothing actually claimed)
                          case map_size(C) > 0 of
                              true -> {S, E, ClaimedAcc};
                              false -> {S, E, maps:remove(ConsumerKey, ClaimedAcc)}
                          end;
                      _ ->
                          %% not an active consumer: a claim's owner key is
                          %% stable across single-active-consumer promotion
                          %% (activate_next_consumer/2 never re-keys a
                          %% waiting consumer), so check waiting_consumers
                          case lists:keyfind(ConsumerKey, 1,
                                            S#?STATE.waiting_consumers) of
                              {_, #consumer{deferred_claims = C}}
                                when map_size(C) > 0 ->
                                  {S, E, ClaimedAcc};
                              _ ->
                                  {S, E, maps:remove(ConsumerKey, ClaimedAcc)}
                          end
                  end
          end, {State, Effects, Claimed}, maps:iterator(Claimed, ordered)),
    {State1#?STATE{claimed_consumers = Claimed1}, Effects1}.

deliver_claimed_to(Meta, ConsumerKey,
                   #?STATE{consumers = Consumers} = State0, Effects0) ->
    #{ConsumerKey := #consumer{credit = Credit} = Con0} = Consumers,
    {Msgs, Con, State1} = take_claimed_up_to(Credit, Con0, State0),
    case Msgs of
        [] ->
            %% the claim held nothing but stale keys, which have now been
            %% pruned off the consumer
            {State1#?STATE{consumers = maps:update(ConsumerKey, Con,
                                                   State1#?STATE.consumers)},
             Effects0};
        _ ->
            assign_claimed(Meta, ConsumerKey, Con, Msgs, State1, Effects0)
    end.

%% Take up to Credit of the messages this consumer has claimed, oldest first
%% within each token, dropping any claimed key whose message has since left
%% the delayed tree. Across tokens, order is unspecified: maps:iterator/2
%% below walks Claims0 in term order of the token binaries, not the order
%% the tokens were claimed in.
take_claimed_up_to(Credit, #consumer{deferred_claims = Claims0} = Con,
                   #?STATE{delayed = #delayed{tree = Tree0} = Delayed} = State) ->
    {Msgs, Claims, Tree} = drain_claims(maps:iterator(Claims0, ordered),
                                        Credit, Claims0, Tree0, []),
    Con1 = Con#consumer{deferred_claims = Claims},
    case Msgs of
        [] ->
            {[], Con1, State};
        _ ->
            {Msgs, Con1,
             State#?STATE{delayed =
                          Delayed#delayed{tree = Tree,
                                          next = update_delayed_next(Tree)}}}
    end.

drain_claims(_Iter, 0, Claims, Tree, Acc) ->
    {lists:reverse(Acc), Claims, Tree};
drain_claims(Iter, N, Claims, Tree0, Acc) ->
    case maps:next(Iter) of
        none ->
            {lists:reverse(Acc), Claims, Tree0};
        {Token, Keys, Iter1} ->
            {Msgs, Rem, Tree} = drain_claimed_keys(Keys, N, Tree0, []),
            Claims1 = case Rem of
                          [] ->
                              maps:remove(Token, Claims);
                          _ ->
                              Claims#{Token := Rem}
                      end,
            drain_claims(Iter1, N - length(Msgs), Claims1, Tree,
                         lists:reverse(Msgs, Acc))
    end.

drain_claimed_keys(Keys, 0, Tree, Acc) ->
    {lists:reverse(Acc), Keys, Tree};
drain_claimed_keys([], _N, Tree, Acc) ->
    {lists:reverse(Acc), [], Tree};
drain_claimed_keys([Key | Rem], N, Tree0, Acc) ->
    case gb_trees:lookup(Key, Tree0) of
        {value, Msg} ->
            drain_claimed_keys(Rem, N - 1, gb_trees:delete(Key, Tree0),
                               [Msg | Acc]);
        none ->
            %% the message was promoted by its delivery time, retried or
            %% purged, so drop the stale key
            drain_claimed_keys(Rem, N, Tree0, Acc)
    end.

%% Check a batch of claimed messages out to their consumer.
assign_claimed(#{system_time := Ts} = Meta, ConsumerKey,
               #consumer{checked_out = Checked0,
                         next_msg_id = NextMsgId0,
                         credit = Credit0,
                         delivery_count = DelCnt0,
                         cfg = Cfg} = Con0,
               Msgs,
               #?STATE{msg_bytes_checkout = BytesCheckout0,
                       msg_bytes_enqueue = BytesEnqueue0,
                       next_consumer_timeout = NextConTimeout0} = State0,
               Effects0) ->
    {Checked, NextMsgId, Credit, DelCnt, BytesCheckout, BytesEnqueue,
     NextConTimeout, DelMsgsRev} =
        lists:foldl(
          fun(Msg, {CheckedAcc, MsgIdAcc, CreditAcc, DelCntAcc,
                    BytesCheckoutAcc, BytesEnqueueAcc, TimeoutAcc,
                    DelMsgsAcc}) ->
                  Timeout = Ts + Cfg#consumer_cfg.timeout,
                  Size = get_header(size, get_msg_header(Msg)),
                  {maps:put(MsgIdAcc, ?C_MSG(Timeout, Msg), CheckedAcc),
                   MsgIdAcc + 1, CreditAcc - 1, add(DelCntAcc, 1),
                   BytesCheckoutAcc + Size, BytesEnqueueAcc - Size,
                   min(Timeout, TimeoutAcc), [{MsgIdAcc, Msg} | DelMsgsAcc]}
          end,
          {Checked0, NextMsgId0, Credit0, DelCnt0, BytesCheckout0,
           BytesEnqueue0, NextConTimeout0, []}, Msgs),
    Con = Con0#consumer{checked_out = Checked,
                        next_msg_id = NextMsgId,
                        credit = Credit,
                        delivery_count = DelCnt},
    State1 = State0#?STATE{msg_bytes_checkout = BytesCheckout,
                           msg_bytes_enqueue = BytesEnqueue,
                           next_consumer_timeout = NextConTimeout},
    State = update_or_remove_con(Meta, ConsumerKey, Con, State1),
    DeliveryEffect = delivery_effect(ConsumerKey, lists:reverse(DelMsgsRev),
                                     State),
    %% appended, not prepended: claimed deliveries must reach the client
    %% ahead of anything checkout/5 subsequently services from the ready
    %% backlog, and this preserves their relative order across consumers
    {State, Effects0 ++ [DeliveryEffect]}.

update_delayed_next(Tree) ->
    case gb_trees:is_empty(Tree) of
        true ->
            undefined;
        false ->
            {Key, Msg} = gb_trees:smallest(Tree),
            ?TUPLE(ReadyAt, Idx) = Key,
            {ReadyAt, Idx, Msg}
    end.

delayed_in(ReadyAt, Idx, Msg, DeferralToken, #delayed{tree = Tree0,
                                                      next = Next0,
                                                      deferred = Deferred0}) ->
    Key = ?TUPLE(ReadyAt, Idx),
    Tree = gb_trees:insert(Key, Msg, Tree0),
    Next = case Next0 of
               undefined ->
                   {ReadyAt, Idx, Msg};
               {NextTs, _, _} when ReadyAt < NextTs ->
                   {ReadyAt, Idx, Msg};
               _ ->
                   Next0
           end,
    Deferred = case DeferralToken of
                   undefined ->
                       Deferred0;
                   _ ->
                       maps:update_with(DeferralToken,
                                        fun(Keys) -> [Key | Keys] end,
                                        [Key], Deferred0)
               end,
    #delayed{tree = Tree, next = Next, deferred = Deferred}.

peek_next_msg(#?STATE{returns = Returns0,
                     messages = Messages0}) ->
    case lqueue:get(Returns0, empty) of
        empty ->
            rabbit_fifo_pq:get(Messages0);
        Msg ->
            Msg
    end.

delivery_effect(ConsumerKey, [{MsgId, ?MSG(Idx,  Header)}],
                #?STATE{msg_cache = {Idx, RawMsg}} = State) ->
    {CTag, CPid} = consumer_id(ConsumerKey, State),
    {send_msg, CPid, {delivery, CTag, [{MsgId, {Header, RawMsg}}]},
     ?DELIVERY_SEND_MSG_OPTS};
delivery_effect(ConsumerKey, [{MsgId, Msg}],
                #?STATE{msg_cache = {Idx, RawMsg}} = State)
  when is_integer(Msg) andalso ?PACKED_IDX(Msg) == Idx ->
    Header = get_msg_header(Msg),
    {CTag, CPid} = consumer_id(ConsumerKey, State),
    {send_msg, CPid, {delivery, CTag, [{MsgId, {Header, RawMsg}}]},
     ?DELIVERY_SEND_MSG_OPTS};
delivery_effect(ConsumerKey, Msgs, #?STATE{} = State) ->
    {CTag, CPid} = consumer_id(ConsumerKey, State),
    {RaftIdxs, _Num} = lists:foldr(fun ({_, Msg}, {Acc, N}) ->
                                           {[get_msg_idx(Msg) | Acc], N+1}
                                   end, {[], 0}, Msgs),
    {log_ext, RaftIdxs,
     fun (ReadPlan) ->
             case node(CPid) == node() of
                 true ->
                     [{send_msg, CPid, {delivery, CTag, ReadPlan, Msgs},
                       ?DELIVERY_SEND_MSG_OPTS}];
                 false ->
                     %% if we got there we need to read the data on this node
                     %% and send it to the consumer pid as it isn't availble
                     %% locally
                     {DelMsgs, Flru} = exec_read(undefined, ReadPlan, Msgs),
                     %% we need to evict all cached items here
                     _ = ra_flru:evict_all(Flru),
                     [{send_msg, CPid, {delivery, CTag, DelMsgs},
                       ?DELIVERY_SEND_MSG_OPTS}]
             end
     end,
     {local, node(CPid)}}.

reply_log_effect(RaftIdx, MsgId, Header, Ready, From) ->
    {log, [RaftIdx],
     fun ([]) ->
             [];
         ([Cmd]) ->
             [{reply, From,
               {wrap_reply,
                {dequeue, {MsgId, {Header, get_msg_from_cmd(Cmd)}}, Ready}}}]
     end}.

checkout_one(#{system_time := Ts} = Meta, ExpiredMsg0, InitState0, Effects0) ->
    %% Before checking out any message to any consumer,
    %% first remove all expired messages from the head of the queue.
    {ExpiredMsg, #?STATE{service_queue = SQ0,
                         messages = Messages0,
                         msg_bytes_checkout = BytesCheckout,
                         msg_bytes_enqueue = BytesEnqueue,
                         next_consumer_timeout = NextConTimeout,
                         consumers = Cons0} = InitState, Effects1} =
        expire_msgs(Ts, ExpiredMsg0, InitState0, Effects0),

    case priority_queue:out(SQ0) of
        {{value, ConsumerKey}, SQ1}
          when is_map_key(ConsumerKey, Cons0) ->
            case take_next_msg(InitState) of
                {Msg, State0} ->
                    %% there are consumers waiting to be serviced
                    %% process consumer checkout
                    case maps:get(ConsumerKey, Cons0) of
                        #consumer{credit = Credit,
                                  status = Status}
                          when Credit =:= 0 orelse
                               Status =/= up ->
                            %% not an active consumer but still in the consumers
                            %% map - this can happen when draining
                            %% or when higher priority single active consumers
                            %% take over, recurse without consumer in service
                            %% queue
                            checkout_one(Meta, ExpiredMsg,
                                         InitState#?STATE{service_queue = SQ1},
                                         Effects1);
                        #consumer{checked_out = Checked0,
                                  next_msg_id = Next,
                                  credit = Credit,
                                  delivery_count = DelCnt0,
                                  cfg = Cfg} = Con0 ->
                            Timeout = Ts + Cfg#consumer_cfg.timeout,
                            Checked = maps:put(Next, ?C_MSG(Timeout, Msg),
                                               Checked0),
                            DelCnt = add(DelCnt0, 1),
                            Con = Con0#consumer{checked_out = Checked,
                                                next_msg_id = Next + 1,
                                                credit = Credit - 1,
                                                delivery_count = DelCnt},
                            Size = get_header(size, get_msg_header(Msg)),
                            State1 =
                                State0#?STATE{service_queue = SQ1,
                                              msg_bytes_checkout =
                                                  BytesCheckout + Size,
                                              msg_bytes_enqueue =
                                                  BytesEnqueue - Size,
                                              next_consumer_timeout =
                                                  min(Timeout, NextConTimeout)},
                            State = update_or_remove_con(Meta, ConsumerKey,
                                                         Con, State1),
                            {success, ConsumerKey, Next, Msg, ExpiredMsg,
                             State, Effects1}
                    end;
                empty ->
                    {nochange, ExpiredMsg, InitState, Effects1}
            end;
        {{value, _ConsumerId}, SQ1} ->
            %% consumer was not active but was queued, recurse
            checkout_one(Meta, ExpiredMsg,
                         InitState#?STATE{service_queue = SQ1}, Effects1);
        {empty, _} ->
            case rabbit_fifo_pq:len(Messages0) of
                0 ->
                    {nochange, ExpiredMsg, InitState, Effects1};
                _ ->
                    {inactive, ExpiredMsg, InitState, Effects1}
            end
    end.

%% TODO: consider adding a bit of "margin" to potentialy catch multiple
%% timedout messages in one event
maybe_add_consumer_timeout_effect(Timeout, infinity, Effects)
  when is_list(Effects) ->
    [{timer, evaluate_consumer_timeout, Timeout, {abs, true}} | Effects];
maybe_add_consumer_timeout_effect(Timeout, PrevTimeout, Effects) ->
    case Timeout < PrevTimeout of
        true ->
            [{timer, evaluate_consumer_timeout, Timeout, {abs, true}}
             | Effects];
        false ->
            Effects
    end.

msg_is_expired(Ts, ?MSG(_, _) = Msg) ->
    Header = get_msg_header(Msg),
    case get_header(expiry, Header) of
        undefined ->
            false;
        Expiry ->
            Ts >= Expiry
    end;
msg_is_expired(_Ts, _) ->
    false.

%% dequeue all expired messages
expire_msgs(RaCmdTs, Result, State, Effects) ->
    %% In the normal case, there are no expired messages.
    %% Therefore, first lqueue:get/2 to check whether we need to lqueue:out/1
    %% because the latter can be much slower than the former.
    case msg_is_expired(RaCmdTs, peek_next_msg(State)) of
        true ->
            expire_batch(RaCmdTs, State, Effects);
        false ->
            {Result, State, Effects}
    end.

expire_shallow(Ts, #?STATE{returns = Returns0,
                           delayed = Delayed0} = State0) ->
    %% Promote ready delayed messages to returns queue
    {ReadyMsgs, Delayed} = take_ready_delayed(Ts, Delayed0),
    Returns = lists:foldl(fun lqueue:in/2,
                          Returns0, ReadyMsgs),
    State = State0#?STATE{returns = Returns, delayed = Delayed},
    {_, State1, DlxEffects} = expire_batch(Ts, State, []),
    {State1, DlxEffects}.

%% Batch-collect all expired messages from returns and messages queues,
%% then process them in a single discard_or_dead_letter call.
expire_batch(Ts, #?STATE{cfg = #cfg{dead_letter_handler = DLH},
                         returns = Returns0,
                         messages = Messages0,
                         dlx = DlxState0,
                         reclaimable_bytes = ReclaimableBytes,
                         messages_total = Tot,
                         msg_bytes_enqueue = MsgBytesEnqueue} = State0,
             Effects) ->
    {ExpiredReturns, Returns} = take_expired_returns(Ts, Returns0),

    {ExpiredMsgs, Messages} = rabbit_fifo_pq:take_while(
                                fun (Msg) -> msg_is_expired(Ts, Msg) end,
                                Messages0),

    ExpMsgs = ExpiredReturns ++ ExpiredMsgs,

    {DlxState, RetainedBytes, DlxEffects} =
        discard_or_dead_letter(ExpMsgs, expired, DLH, DlxState0),

    {NumExpired, Size} = count_and_size(ExpMsgs),

    DiscardedSize = Size + (NumExpired * ?ENQ_OVERHEAD_B) - RetainedBytes,
    State = State0#?STATE{dlx = DlxState,
                          returns = Returns,
                          messages = Messages,
                          messages_total = Tot - NumExpired,
                          reclaimable_bytes = ReclaimableBytes + DiscardedSize,
                          msg_bytes_enqueue = MsgBytesEnqueue - Size},
    {true, State, Effects ++ DlxEffects}.

take_expired_returns(Ts, Returns) ->
    take_expired_returns(Ts, Returns, []).

take_expired_returns(Ts, Returns0, Acc) ->
    case lqueue:peek(Returns0) of
        {value, Msg} ->
            case msg_is_expired(Ts, Msg) of
                true ->
                    take_expired_returns(Ts, lqueue:drop(Returns0),
                                         [Msg | Acc]);
                false ->
                    {lists:reverse(Acc), Returns0}
            end;
        empty ->
            {lists:reverse(Acc), Returns0}
    end.

count_and_size(Msgs) ->
    lists:foldl(fun (Msg, {N, Acc}) ->
                        Header = get_msg_header(Msg),
                        {N + 1, Acc + get_header(size, Header)}
                end, {0, 0}, Msgs).

timer_effect(#?STATE{messages_total = 0,
                     delayed = #delayed{next = undefined}}, Effects) ->
    Effects;
timer_effect(#?STATE{messages_total = 0,
                     delayed = #delayed{next = {NextDelayedTs, _, _}}},
             Effects) ->
    [expire_msgs_timer(NextDelayedTs) | Effects];
timer_effect(#?STATE{returns = Returns,
                     messages = Messages,
                     delayed = Delayed}, Effects) ->
    %% TODO: most queues don't use message ttls, to avoid doing this frequently
    %% when not required we could keep a flag in the machine state to indicate
    %% if a ttl has ever been seen in the queue and avoid this code path based
    %% on the value of that flag.
    ReturnedExpiry = case lqueue:peek(Returns) of
                         empty ->
                             undefined;
                         {value, Returned} ->
                             get_header(expiry, get_msg_header(Returned))
                     end,

    %% this checks the next messages of all priorities and returns the smallest
    %% expiry time or undefined
    NextExpiry = rabbit_fifo_pq:fold_priorities_next(
                   fun (Msg, Acc) ->
                           Header = get_msg_header(Msg),
                           case get_header(expiry, Header) of
                               undefined ->
                                   Acc;
                               Expiry when Acc == undefined ->
                                   max(0, Expiry);
                               Expiry ->
                                   CalcExpiry = max(0, Expiry),
                                   case CalcExpiry < Acc of
                                       true ->
                                           CalcExpiry;
                                       false ->
                                           Acc
                                   end
                           end
                   end, ReturnedExpiry, Messages),

    %% Also consider the next delayed message timestamp
    NextDelayedTs = case Delayed of
                        #delayed{next = undefined} ->
                            undefined;
                        #delayed{next = {Ts, _, _}} ->
                            Ts
                    end,

    NextTimeout = case {NextExpiry, NextDelayedTs} of
                      {undefined, undefined} ->
                          undefined;
                      {undefined, D} ->
                          D;
                      {E, undefined} ->
                          E;
                      {E, D} ->
                          min(E, D)
                  end,

    case NextTimeout of
        undefined ->
            Effects;
        Timeout ->
            [expire_msgs_timer(Timeout) | Effects]
    end.

%% A timeout more than about 292 years ahead crashes the Ra server process. A
%% later timeout is capped, the timer fires early and `timer_effect/2` sets it
%% again.
expire_msgs_timer(Timeout) ->
    Max = erlang:system_time(millisecond) + ?MAX_TIMER_MS,
    {timer, expire_msgs, min(Timeout, Max), {abs, true}}.

update_or_remove_con(Meta, ConsumerKey,
                     #consumer{cfg = #consumer_cfg{lifetime = once},
                               checked_out = Checked,
                               credit = 0} = Con,
                     #?STATE{consumers = Cons} = State) ->
    case map_size(Checked) of
        0 ->
            #{system_time := Ts} = Meta,
            % we're done with this consumer
            State1 = release_deferred_claims(ConsumerKey, Con, State),
            State1#?STATE{consumers = maps:remove(ConsumerKey, Cons),
                          last_active = Ts};
        _ ->
            % there are unsettled items so need to keep around
            State#?STATE{consumers = maps:put(ConsumerKey, Con, Cons)}
    end;
update_or_remove_con(_Meta, ConsumerKey,
                     #consumer{status = quiescing,
                               checked_out = Checked} = Con0,
                     #?STATE{consumers = Cons,
                             waiting_consumers = Waiting} = State)
  when map_size(Checked) == 0 ->
    Con = Con0#consumer{status = up},
    State#?STATE{consumers = maps:remove(ConsumerKey, Cons),
                 waiting_consumers = add_waiting({ConsumerKey, Con}, Waiting)};
update_or_remove_con(_Meta, ConsumerKey,
                     #consumer{} = Con,
                     #?STATE{consumers = Cons,
                             service_queue = ServiceQueue} = State) ->
    State#?STATE{consumers = maps:put(ConsumerKey, Con, Cons),
                 service_queue = maybe_queue_consumer(ConsumerKey, Con,
                                                      ServiceQueue)}.

maybe_queue_consumer(Key, #consumer{credit = Credit,
                                    status = up,
                                    cfg = #consumer_cfg{priority = P}},
                     ServiceQueue)
  when Credit > 0 ->
    % TODO: queue:member could surely be quite expensive, however the practical
    % number of unique consumers may not be large enough for it to matter
    case priority_queue:member(Key, ServiceQueue) of
        true ->
            ServiceQueue;
        false ->
            priority_queue:in(Key, P, ServiceQueue)
    end;
maybe_queue_consumer(_Key, _Consumer, ServiceQueue) ->
    ServiceQueue.

update_consumer(Meta, ConsumerKey, {Tag, Pid}, ConsumerMeta,
                {Life, Mode} = Spec, Priority, Timeout,
                #?STATE{cfg = #cfg{consumer_strategy = competing},
                        consumers = Cons0} = State0) ->
    Consumer = case Cons0 of
                   #{ConsumerKey := #consumer{} = Consumer0} ->
                       merge_consumer(Meta, Consumer0, ConsumerMeta,
                                      Spec, Priority);
                   _ ->
                       Credit = included_credit(Mode),
                       DeliveryCount = initial_delivery_count(Mode),
                       #consumer{cfg = #consumer_cfg{tag = Tag,
                                                     pid = Pid,
                                                     lifetime = Life,
                                                     meta = ConsumerMeta,
                                                     priority = Priority,
                                                     credit_mode = Mode,
                                                     timeout = Timeout},
                                 credit = Credit,
                                 delivery_count = DeliveryCount}
               end,
    {Consumer, update_or_remove_con(Meta, ConsumerKey, Consumer, State0)};
update_consumer(Meta, ConsumerKey, {Tag, Pid}, ConsumerMeta,
                {Life, Mode} = Spec, Priority, Timeout,
                #?STATE{cfg = #cfg{consumer_strategy = single_active},
                        consumers = Cons0,
                        waiting_consumers = Waiting0,
                        service_queue = _ServiceQueue0} = State) ->
    %% if it is the current active consumer, just update
    %% if it is a cancelled active consumer, add to waiting unless it is the only
    %% one, then merge
    case active_consumer(Cons0) of
        {ConsumerKey, #consumer{status = up} = Consumer0} ->
            Consumer = merge_consumer(Meta, Consumer0, ConsumerMeta,
                                      Spec, Priority),
            {Consumer, update_or_remove_con(Meta, ConsumerKey, Consumer, State)};
        undefined when is_map_key(ConsumerKey, Cons0) ->
            %% there is no active consumer and the current consumer is in the
            %% consumers map and thus must be cancelled, in this case we can just
            %% merge and effectively make this the current active one
            Consumer0 = maps:get(ConsumerKey, Cons0),
            Consumer = merge_consumer(Meta, Consumer0, ConsumerMeta,
                                      Spec, Priority),
            {Consumer, update_or_remove_con(Meta, ConsumerKey, Consumer, State)};
        _ ->
            %% add as a new waiting consumer
            Credit = included_credit(Mode),
            DeliveryCount = initial_delivery_count(Mode),
            Consumer = #consumer{cfg = #consumer_cfg{tag = Tag,
                                                     pid = Pid,
                                                     lifetime = Life,
                                                     meta = ConsumerMeta,
                                                     priority = Priority,
                                                     credit_mode = Mode,
                                                     timeout = Timeout},
                                 credit = Credit,
                                 delivery_count = DeliveryCount},
            Waiting = add_waiting({ConsumerKey, Consumer}, Waiting0),
            {Consumer, State#?STATE{waiting_consumers = Waiting}}
    end.

add_waiting({Key, _} = New, Waiting) ->
    sort_waiting(lists:keystore(Key, 1, Waiting, New)).

sort_waiting(Waiting) ->
    lists:sort(fun
                   ({_, #consumer{cfg = #consumer_cfg{priority = P1}, status = up}},
                    {_, #consumer{cfg = #consumer_cfg{priority = P2}, status = up}})
                     when P1 =/= P2 ->
                       P2 =< P1;
                   ({C1, #consumer{status = up,
                                   credit = Cr1}},
                    {C2, #consumer{status = up,
                                   credit = Cr2}}) ->
                       %% both are up, priority the same
                       if Cr1 == Cr2 ->
                              %% same credit
                              %% sort by key, first attached priority
                              C1 =< C2;
                          true ->
                              %% else sort by credit
                              Cr2 =< Cr1
                       end;
                   (_, {_, #consumer{status = Status}}) ->
                       %% not up
                       Status /= up
               end, Waiting).

merge_consumer(_Meta, #consumer{cfg = CCfg, checked_out = Checked} = Consumer,
               ConsumerMeta, {Life, Mode}, Priority) ->
    Credit = included_credit(Mode),
    NumChecked = map_size(Checked),
    NewCredit = max(0, Credit - NumChecked),
    Consumer#consumer{cfg = CCfg#consumer_cfg{priority = Priority,
                                              meta = ConsumerMeta,
                                              credit_mode = Mode,
                                              lifetime = Life},
                      status = up,
                      credit = NewCredit}.

included_credit({simple_prefetch, Credit}) ->
    Credit;
included_credit({credited, _}) ->
    0;
included_credit(credited) ->
    0.

credit_active_consumer(Meta,
                       #credit{credit = LinkCreditRcv,
                               delivery_count = DeliveryCountRcv,
                               drain = Drain,
                               consumer_key = ConsumerKey},
                       #consumer{delivery_count = DeliveryCountSnd} = Con0,
                       #?STATE{consumers = Cons0,
                               service_queue = ServiceQueue0} = State0) ->
    LinkCreditSnd = link_credit_snd(DeliveryCountRcv, LinkCreditRcv,
                                    DeliveryCountSnd),
    %% grant the credit
    Con1 = Con0#consumer{drain = Drain,
                         credit = LinkCreditSnd},
    ServiceQueue = maybe_queue_consumer(ConsumerKey, Con1, ServiceQueue0),
    State1 = State0#?STATE{service_queue = ServiceQueue,
                           consumers = maps:update(ConsumerKey, Con1, Cons0)},
    {State2, ok, Effects} = checkout(Meta, State0, State1, []),

    #?STATE{consumers = Cons1 = #{ConsumerKey := Con2}} = State2,
    #consumer{cfg = #consumer_cfg{meta = CMeta,
                                  pid = CPid,
                                  tag = CTag},
              credit = PostCred,
              delivery_count = PostDeliveryCount} = Con2,
    Avail = messages_ready(State2),
    {Credit, DeliveryCount, State} =
        case Drain andalso PostCred > 0 of
            true ->
                AdvancedDeliveryCount = add(PostDeliveryCount, PostCred),
                ZeroCredit = 0,
                Con = Con2#consumer{delivery_count = AdvancedDeliveryCount,
                                    credit = ZeroCredit},
                Cons = maps:update(ConsumerKey, Con, Cons1),
                State3 = State2#?STATE{consumers = Cons},
                {ZeroCredit, AdvancedDeliveryCount, State3};
            false ->
                {PostCred, PostDeliveryCount, State2}
        end,
    Reply = case CMeta of
                #{link_state_properties := true}  ->
                    #credit_reply{ctag = CTag,
                                  delivery_count = DeliveryCount,
                                  credit = Credit,
                                  available = Avail,
                                  drain = Drain,
                                  properties = #{active => true}};
                _ ->
                    {credit_reply, CTag, DeliveryCount, Credit, Avail, Drain}
            end,
    %% We must send the delivery effects to the queue client
    %% before credit_reply such that session process can send to
    %% AMQP 1.0 client TRANSFERs before FLOW.
    {State, ok, Effects ++ [{send_msg, CPid, Reply, ?DELIVERY_SEND_MSG_OPTS}]}.

credit_inactive_consumer(#credit{credit = LinkCreditRcv,
                                 delivery_count = DeliveryCountRcv,
                                 drain = Drain,
                                 consumer_key = ConsumerKey},
                         #consumer{cfg = #consumer_cfg{meta = CMeta,
                                                       pid = CPid,
                                                       tag = CTag},
                                   delivery_count = DeliveryCountSnd} = Con0,
                         Waiting0, State0) ->
    LinkCreditSnd = link_credit_snd(DeliveryCountRcv,
                                    LinkCreditRcv,
                                    DeliveryCountSnd),
    {Credit, DeliveryCount} =
        case Drain of
            true ->
                %% By issuing drain=true, the client says "either send a
                %% transfer or a flow frame". Since there are no messages to
                %% send to an inactive consumer, we advance the delivery-count
                %% consuming all link-credit and send a credit_reply with
                %% drain=true to the session which causes the session to
                %% send a flow frame to the client.
                AdvancedDeliveryCount = add(DeliveryCountSnd, LinkCreditSnd),
                {0, AdvancedDeliveryCount};
            false ->
                {LinkCreditSnd, DeliveryCountSnd}
        end,
    %% Grant the credit.
    Con = Con0#consumer{credit = Credit,
                        drain = Drain,
                        delivery_count = DeliveryCount},
    Waiting = add_waiting({ConsumerKey, Con}, Waiting0),
    State = State0#?STATE{waiting_consumers = Waiting},
    %% No messages are available for inactive consumers.
    Avail = 0,
    Reply = case CMeta of
                #{link_state_properties := true} ->
                    #credit_reply{ctag = CTag,
                                  delivery_count = DeliveryCount,
                                  credit = Credit,
                                  available = Avail,
                                  drain = Drain,
                                  properties = #{active => false}};
                _ ->
                    {credit_reply, CTag, DeliveryCount, Credit, Avail, Drain}
            end,
    {State, ok, {send_msg, CPid, Reply, ?DELIVERY_SEND_MSG_OPTS}}.

is_over_limit(#?STATE{cfg = #cfg{max_length = undefined,
                                  max_bytes = undefined}}) ->
    false;
is_over_limit(#?STATE{cfg = #cfg{max_length = MaxLength,
                                  max_bytes = MaxBytes},
                       msg_bytes_enqueue = BytesEnq,
                       dlx = DlxState} = State) ->
    {NumDlx, BytesDlx} = dlx_stat(DlxState),
    {NumTxn, BytesTxn} = txn_reserved(State),
    (messages_ready_plus_delayed(State) + NumDlx + NumTxn > MaxLength) orelse
    (BytesEnq + BytesDlx + BytesTxn > MaxBytes).

%% With reject-publish, pending transactional enqueues count towards the
%% limits, because their commit cannot be refused. With drop-head, they do
%% not, because uncommitted work must not drop ready messages.
txn_reserved(#?STATE{cfg = #cfg{overflow_strategy = reject_publish},
                     txns = #txns{num_enqueues = Num,
                                  enqueue_bytes = Bytes}}) ->
    {Num, Bytes};
txn_reserved(_) ->
    {0, 0}.

is_below_soft_limit(#?STATE{cfg = #cfg{max_length = undefined,
                                        max_bytes = undefined}}) ->
    false;
is_below_soft_limit(#?STATE{cfg = #cfg{max_length = MaxLength,
                                        max_bytes = MaxBytes},
                             msg_bytes_enqueue = BytesEnq,
                             dlx = DlxState} = State) ->
    {NumDlx, BytesDlx} = dlx_stat(DlxState),
    {NumTxn, BytesTxn} = txn_reserved(State),
    is_below(MaxLength, messages_ready_plus_delayed(State) + NumDlx + NumTxn) andalso
    is_below(MaxBytes, BytesEnq + BytesDlx + BytesTxn).

is_below(undefined, _Num) ->
    true;
is_below(Val, Num) when is_integer(Val) andalso is_integer(Num) ->
    Num =< trunc(Val * ?LOW_LIMIT).

-spec make_enqueue(option(pid()), option(msg_seqno()), raw_msg()) ->
    protocol().
make_enqueue(undefined, undefined, Msg) ->
    %% need to keep this old version for untracked enqueues
    #enqueue{msg = Msg};
make_enqueue(Pid, Seq, Msg)
  when is_pid(Pid) andalso
       is_integer(Seq) ->
    #?ENQ_V2{seq = Seq,
             msg = Msg,
             size = ?SIZE(Msg)}.

make_enqueue_old(Pid, Seq, Msg) ->
    %% we just use this version of the prop test,
    %% TODO: refactor prop test
    #enqueue{msg = Msg,
             seq = Seq,
             pid = Pid}.

-spec make_register_enqueuer(pid()) -> protocol().
make_register_enqueuer(Pid) ->
    #register_enqueuer{pid = Pid}.

-spec make_checkout(consumer_id(), checkout_spec(), consumer_meta()) ->
    protocol().
make_checkout({_, _} = ConsumerId, Spec, Meta) ->
    #checkout{consumer_id = ConsumerId,
              spec = Spec, meta = Meta}.

-spec make_settle(consumer_key(), [msg_id()]) -> protocol().
make_settle(ConsumerKey, MsgIds) when is_list(MsgIds) ->
    #settle{consumer_key = ConsumerKey, msg_ids = MsgIds}.

-spec make_return(consumer_key(), [msg_id()]) -> protocol().
make_return(ConsumerKey, MsgIds) ->
    #return{consumer_key = ConsumerKey, msg_ids = MsgIds}.

-spec is_return(protocol()) -> boolean().
is_return(Command) ->
    is_record(Command, return).

-spec make_discard(consumer_key(), [msg_id()]) -> protocol().
make_discard(ConsumerKey, MsgIds) ->
    #discard{consumer_key = ConsumerKey, msg_ids = MsgIds}.

-spec make_credit(consumer_key(), rabbit_queue_type:credit(),
                  non_neg_integer(), boolean()) -> protocol().
make_credit(Key, Credit, DeliveryCount, Drain)
  when is_boolean(Drain) ->
    #credit{consumer_key = Key,
            credit = Credit,
            delivery_count = DeliveryCount,
            drain = Drain}.

-spec make_modify(consumer_key(), [msg_id()],
                  boolean(), boolean(), mc:annotations()) -> protocol().
make_modify(ConsumerKey, MsgIds, DeliveryFailed, UndeliverableHere, Anns)
  when is_list(MsgIds) andalso
       is_boolean(DeliveryFailed) andalso
       is_boolean(UndeliverableHere) andalso
       is_map(Anns) ->
    #modify{consumer_key = ConsumerKey,
            msg_ids = MsgIds,
            delivery_failed = DeliveryFailed,
            undeliverable_here = UndeliverableHere,
            annotations = Anns}.


-spec make_purge() -> protocol().
make_purge() -> #purge{}.

-spec make_garbage_collection() -> protocol().
make_garbage_collection() -> #garbage_collection{}.

-spec make_purge_nodes([node()]) -> protocol().
make_purge_nodes(Nodes) ->
    #purge_nodes{nodes = Nodes}.

-spec make_update_config(config()) -> protocol().
make_update_config(Config) ->
    #update_config{config = Config}.

-spec make_delayed(delayed_op()) -> protocol().
make_delayed({retry, Mode} = Op) when Mode =:= all orelse
                                      (is_integer(Mode) andalso Mode >= 0) ->
    #delayed_cmd{op = Op};
make_delayed({assign_deferred, _ConsumerKey, Tokens} = Op) when is_list(Tokens) ->
    #delayed_cmd{op = Op}.

%% Wraps an enqueue or a settlement as transactional work.
-spec make_tx(rabbit_txn_log:txn_id(), protocol()) -> protocol().
make_tx(TxnId, Cmd)
  when is_binary(TxnId) andalso
       (is_record(Cmd, ?ENQ_V2) orelse
        is_record(Cmd, settle) orelse
        is_record(Cmd, return) orelse
        is_record(Cmd, discard) orelse
        is_record(Cmd, modify)) ->
    #tx{txn_id = TxnId, cmd = Cmd}.

-spec make_tx_discharge(rabbit_txn_log:txn_id(), rabbit_queue_type:txn_outcome()) -> protocol().
make_tx_discharge(TxnId, Outcome)
  when is_binary(TxnId) andalso
       (Outcome =:= commit orelse Outcome =:= abort) ->
    #tx_discharge{txn_id = TxnId, outcome = Outcome}.

-spec make_tx_prepare(rabbit_txn_log:txn_id()) -> protocol().
make_tx_prepare(TxnId) when is_binary(TxnId) ->
    #tx_prepare{txn_id = TxnId}.

-spec is_enqueue(protocol()) -> boolean().
is_enqueue(Cmd) ->
    is_record(Cmd, ?ENQ_V2) orelse
    is_record(Cmd, enqueue).

-spec txn_command(protocol()) ->
    {enqueue | settle | discharge | prepare, rabbit_txn_log:txn_id()} | undefined.
txn_command(#tx{txn_id = TxnId, cmd = #?ENQ_V2{}}) ->
    {enqueue, TxnId};
txn_command(#tx{txn_id = TxnId}) ->
    {settle, TxnId};
txn_command(#tx_discharge{txn_id = TxnId}) ->
    {discharge, TxnId};
txn_command(#tx_prepare{txn_id = TxnId}) ->
    {prepare, TxnId};
txn_command(_) ->
    undefined.

add_bytes_drop(Header,
               #?STATE{msg_bytes_enqueue = Enqueue} = State) ->
    Size = get_header(size, Header),
    State#?STATE{msg_bytes_enqueue = Enqueue - Size}.


add_bytes_return(Header,
                 #?STATE{msg_bytes_checkout = Checkout,
                          msg_bytes_enqueue = Enqueue} = State) ->
    Size = get_header(size, Header),
    State#?STATE{msg_bytes_checkout = Checkout - Size,
                 msg_bytes_enqueue = Enqueue + Size}.

message_size(B) when is_binary(B) ->
    byte_size(B);
message_size(Msg) ->
    case mc:is(Msg) of
        true ->
            mc:size(Msg);
        false ->
            %% probably only hit this for testing so ok to use erts_debug
            {0, erts_debug:size(Msg)}
    end.

all_nodes(#?STATE{consumers = Cons0,
                  enqueuers = Enqs0,
                  waiting_consumers = WaitingConsumers0,
                  ingress_bytes_by_node = IngressByNode}) ->
    Nodes0 = maps:fold(fun(_, ?CONSUMER_PID(P), Acc) ->
                               Acc#{node(P) => ok}
                       end, #{}, Cons0),
    Nodes1 = maps:fold(fun(P, _, Acc) ->
                               Acc#{node(P) => ok}
                       end, Nodes0, Enqs0),
    Nodes2 = lists:foldl(fun({_, ?CONSUMER_PID(P)}, Acc) ->
                                  Acc#{node(P) => ok}
                          end, Nodes1, WaitingConsumers0),
    %% Also seed with ingress_bytes_by_node's keys: a node that only ever
    %% published can lose its enqueuer entry (process exit) while its
    %% ingress tally remains, and only appearing here lets the tick-driven
    %% stale node check purge it once the node itself has left the cluster.
    Nodes = maps:fold(fun(undefined, _, Acc) -> Acc;
                         (Node, _, Acc) -> Acc#{Node => ok}
                      end, Nodes2, IngressByNode),
    maps:keys(Nodes).

all_pids_for(Node, #?STATE{consumers = Cons0,
                           enqueuers = Enqs0,
                           waiting_consumers = WaitingConsumers0}) ->
    Cons = maps:fold(fun(_, ?CONSUMER_PID(P), Acc)
                           when node(P) =:= Node ->
                             [P | Acc];
                        (_, _, Acc) ->
                             Acc
                     end, [], maps:iterator(Cons0, ordered)),
    Enqs = maps:fold(fun(P, _, Acc)
                           when node(P) =:= Node ->
                             [P | Acc];
                        (_, _, Acc) ->
                             Acc
                     end, Cons, maps:iterator(Enqs0, ordered)),
    lists:foldl(fun({_, ?CONSUMER_PID(P)}, Acc)
                      when node(P) =:= Node ->
                        [P | Acc];
                   (_, Acc) -> Acc
                end, Enqs, WaitingConsumers0).

suspected_pids_for(Node, #?STATE{consumers = Cons0,
                                 enqueuers = Enqs0,
                                 waiting_consumers = WaitingConsumers0}) ->
    Cons = maps:fold(fun(_Key,
                         #consumer{cfg = #consumer_cfg{pid = P},
                                   status = {suspected_down, _}},
                         Acc)
                           when node(P) =:= Node ->
                             [P | Acc];
                        (_, _, Acc) ->
                             Acc
                     end, [], maps:iterator(Cons0, ordered)),
    Enqs = maps:fold(fun(P, #enqueuer{status = suspected_down}, Acc)
                                       when node(P) =:= Node ->
                                         [P | Acc];
                                    (_, _, Acc) ->
                                         Acc
                                 end, Cons, maps:iterator(Enqs0, ordered)),
    lists:foldl(fun({_Key,
                     #consumer{cfg = #consumer_cfg{pid = P},
                               status = {suspected_down, _}}}, Acc)
                      when node(P) =:= Node ->
                        [P | Acc];
                   (_, Acc) -> Acc
                end, Enqs, WaitingConsumers0).

%% A pending transaction, which can be a prepared XA branch, keeps the queue
%% in use.
is_expired(Ts, #?STATE{cfg = #cfg{expires = Expires},
                       last_active = LastActive,
                       consumers = Consumers,
                       txns = #txns{by_owner = ByOwner}})
  when is_number(LastActive) andalso is_number(Expires) andalso
       map_size(ByOwner) =:= 0 ->
    %% TODO: should it be active consumers?
    Active = maps:filter(fun (_, #consumer{status = {suspected_down, _}}) ->
                                 false;
                             (_, _) ->
                                 true
                         end, Consumers),

    Ts > (LastActive + Expires) andalso maps:size(Active) == 0;
is_expired(_Ts, _State) ->
    false.

get_consumer_timeout(CMeta,
                     #?STATE{cfg =
                             #cfg{}}) ->
    %% the spec _should_ always contain the timeout key but we need to provide
    %% a default to handle consumers from nodes running a prior version
    maps:get(timeout, CMeta, ?DEFAULT_CONSUMER_TIMEOUT_MS).

get_consumer_priority(#{priority := Priority}) ->
    Priority;
get_consumer_priority(#{args := Args}) ->
    %% fallback, v3 option
    case rabbit_misc:table_lookup(Args, <<"x-priority">>) of
        {_Type, Value} ->
            Value;
        _ ->
            0
    end;
get_consumer_priority(_) ->
    0.

has_decorators(QName, unknown) ->
    rabbit_quorum_queue:has_decorators(QName);
has_decorators(_QName, HasDecs) ->
    HasDecs.

decorators_effects(false, _MacState, _LastDec, Effects) ->
    {undefined, Effects};
decorators_effects(true, #?STATE{cfg = #cfg{resource = QName}} = MacState,
                   LastDec, Effects) ->
    case query_notify_decorators_info(MacState) of
        LastDec ->
            {LastDec, Effects};
        {MaxActivePriority, IsEmpty} = NewLast ->
            {NewLast,
             [notify_decorators_effect(QName, MaxActivePriority, IsEmpty)
              | Effects]}
    end.

notify_decorators_effect(QName, MaxActivePriority, IsEmpty) ->
    {mod_call, rabbit_quorum_queue, spawn_notify_decorators,
     [QName, consumer_state_changed, [MaxActivePriority, IsEmpty]]}.

notify_decorators_startup(QName) ->
    {mod_call, rabbit_quorum_queue, spawn_notify_decorators,
     [QName, startup, []]}.

convert(_Meta, To, To, State) ->
    State;
convert(Meta, 0, To, State) ->
    convert(Meta, 1, To, rabbit_fifo_v1:convert_v0_to_v1(State));
convert(Meta, 1, To, State) ->
    convert(Meta, 2, To, rabbit_fifo_v3:convert_v1_to_v2(State));
convert(Meta, 2, To, State) ->
    convert(Meta, 3, To, rabbit_fifo_v3:convert_v2_to_v3(State));
convert(Meta, 3, To, State) ->
    convert(Meta, 4, To, rabbit_fifo_v7:convert_v3_to_v4(Meta, State));
convert(Meta, 4, To, State) ->
    %% no conversion needed, this version only includes a logic change
    convert(Meta, 5, To, State);
convert(Meta, 5, To, State) ->
    %% no conversion needed, this version only includes a logic change
    convert(Meta, 6, To, State);
convert(Meta, 6, To, State) ->
    %% no conversion needed, this version only includes a logic change
    convert(Meta, 7, To, State);
convert(Meta, 7, To, State) ->
    convert(Meta, 8, To, rabbit_fifo_v8:convert_v7_to_v8(Meta, State));
convert(Meta, 8, To, State) ->
    convert(Meta, 9, To, rabbit_fifo_v9:convert_v8_to_v9(Meta, State));
convert(Meta, 9, To, State) ->
    convert(Meta, 10, To, convert_v9_to_v10(Meta, State)).

smallest_raft_index(State) ->
    smallest_raft_index(exact, State).

%% While a commit has put messages into the priority queue out of order,
%% the estimate might be higher than the smallest index, because the exact
%% value needs all indexes of the priority queue.
smallest_raft_index(Precision,
                    #?STATE{messages = Messages,
                            returns = Returns,
                            consumers = Consumers,
                            delayed = #delayed{tree = Tree},
                            dlx = #?DLX{consumer = DlxConsumer,
                                        discards = Discards},
                            txns = Txns}) ->
    %% undefined sorts after every index.
    MinPq = case Txns of
                #txns{unsorted_pq = true} when Precision =:= exact ->
                    lists:min([undefined | rabbit_fifo_pq:indexes(Messages)]);
                _ ->
                    rabbit_fifo_pq:get_lowest_index(Messages)
            end,
    Min0 = lists:min([MinPq | txn_indexes(Txns)]),
    Min1 = lqueue:fold(fun (Msg, Acc) ->
                               min(get_msg_idx(Msg), Acc)
                       end, Min0, Returns),
    Min2 = maps:fold(fun (_Cid, #consumer{checked_out = Ch}, Acc0) ->
                             maps:fold(fun (_MsgId, ?C_MSG(Msg), Acc) ->
                                               min(get_msg_idx(Msg), Acc)
                                       end, Acc0, Ch)
                     end, Min1, Consumers),
    Min3 = lqueue:fold(fun (?TUPLE(_Reason, Msg), Acc) ->
                              min(get_msg_idx(Msg), Acc)
                      end, Min2, Discards),
    Min4 = case gb_trees:is_empty(Tree) of
               true ->
                   Min3;
               false ->
                   Iter = gb_trees:iterator(Tree),
                   smallest_delayed_index(Iter, Min3)
           end,
    case DlxConsumer of
        undefined ->
            Min4;
        #dlx_consumer{checked_out = Checked} ->
            maps:fold(fun(_MsgId, ?TUPLE(_Reason, Msg), Acc) ->
                              min(get_msg_idx(Msg), Acc)
                      end, Min4, Checked)
    end.

smallest_delayed_index(Iter, Min) ->
    case gb_trees:next(Iter) of
        none ->
            Min;
        {?TUPLE(_, Idx), _, Iter1} ->
            smallest_delayed_index(Iter1, min(Idx, Min))
    end.

make_requeue(ConsumerKey, Notify, [{MsgId, Idx, Header, Msg}], Acc) ->
    lists:reverse([{append,
                    #requeue{consumer_key = ConsumerKey,
                             index = Idx,
                             header = Header,
                             msg_id = MsgId,
                             msg = Msg},
                    Notify}
                   | Acc]);
make_requeue(ConsumerKey, Notify, [{MsgId, Idx, Header, Msg} | Rem], Acc) ->
    make_requeue(ConsumerKey, Notify, Rem,
                 [{append,
                   #requeue{consumer_key = ConsumerKey,
                            index = Idx,
                            header = Header,
                            msg_id = MsgId,
                            msg = Msg},
                   noreply}
                  | Acc]);
make_requeue(_ConsumerId, _Notify, [], []) ->
    [].

can_immediately_deliver(#?STATE{service_queue = SQ,
                                consumers = Consumers} = State) ->
    case messages_ready(State) of
        0 when map_size(Consumers) > 0 ->
            %% TODO: is is probably good enough but to be 100% we'd need to
            %% scan all consumers and ensure at least one has credit
            priority_queue:is_empty(SQ) == false;
        _ ->
            false
    end.

incr(I) ->
   I + 1.

get_msg_from_cmd(#?ENQ_V2{msg = M}) ->
    M;
get_msg_from_cmd(#enqueue{msg = M}) ->
    M;
get_msg_from_cmd(#requeue{msg = M}) ->
    M;
get_msg_from_cmd(#tx{cmd = Cmd}) ->
    %% A committed transactional enqueue keeps the Raft index of its command.
    get_msg_from_cmd(Cmd).

initial_delivery_count({credited, Count}) ->
    Count;
initial_delivery_count({simple_prefetch, _}) ->
    0.

link_credit_snd(DeliveryCountRcv, LinkCreditRcv, DeliveryCountSnd) ->
    amqp10_util:link_credit_snd(DeliveryCountRcv, LinkCreditRcv,
                                DeliveryCountSnd).

consumer_id(#consumer{cfg = Cfg}) ->
    {Cfg#consumer_cfg.tag, Cfg#consumer_cfg.pid}.

consumer_id(Key, #?STATE{consumers = Consumers})
  when is_integer(Key) ->
    consumer_id(maps:get(Key, Consumers));
consumer_id({_, _} = ConsumerId, _State) ->
    ConsumerId.


consumer_key_from_id(ConsumerId, #?STATE{consumers = Consumers})
  when is_map_key(ConsumerId, Consumers) ->
    {ok, ConsumerId};
consumer_key_from_id(ConsumerId, #?STATE{consumers = Consumers,
                                         waiting_consumers = Waiting}) ->
    case consumer_key_from_id(ConsumerId, maps:next(maps:iterator(Consumers))) of
        {ok, _} = Res ->
            Res;
        error ->
            %% scan the waiting consumers
            case lists:search(fun ({_K, ?CONSUMER_TAG_PID(T, P)}) ->
                                      {T, P} == ConsumerId
                              end, Waiting) of
                {value, {K, _}} ->
                    {ok, K};
                false ->
                    error
            end
    end;
consumer_key_from_id({CTag, CPid}, {Key, ?CONSUMER_TAG_PID(T, P), _I})
  when T == CTag andalso P == CPid ->
    {ok, Key};
consumer_key_from_id(ConsumerId, {_, _, I}) ->
    consumer_key_from_id(ConsumerId, maps:next(I));
consumer_key_from_id(_ConsumerId, none) ->
    error.

consumer_cancel_info(ConsumerKey, #?STATE{consumers = Consumers}) ->
    case Consumers of
        #{ConsumerKey := #consumer{checked_out = Checked}} ->
            #{key => ConsumerKey,
              num_checked_out => map_size(Checked)};
        _ ->
            #{}
    end.

find_consumer(Key, Consumers) ->
    case Consumers of
        #{Key := Con} ->
            {Key, Con};
        _ when is_tuple(Key) ->
            %% sometimes rabbit_fifo_client may send a settle, return etc
            %% by it's ConsumerId even if it was created with an integer key
            %% as it may have lost it's state after a consumer cancel
            maps_search(fun (_K, ?CONSUMER_TAG_PID(Tag, Pid)) ->
                                Key == {Tag, Pid}
                        end, Consumers);
        _ ->
            undefined
    end.

find_waiting_consumer(Key, Consumers) ->
    case lists:keyfind(Key, 1, Consumers) of
        {Key, Con} ->
            {Key, Con};
        _ when is_tuple(Key) ->
            %% sometimes rabbit_fifo_client may send a settle, return etc
            %% by it's ConsumerId even if it was created with an integer key
            %% as it may have lost it's state after a consumer cancel
            case lists:search(fun ({_K, ?CONSUMER_TAG_PID(Tag, Pid)}) ->
                                      Key == {Tag, Pid}
                              end, Consumers) of
                {value, Value} ->
                    Value;
                false ->
                    undefined
            end;
        _ ->
            undefined
    end.

maps_search(_Pred, none) ->
    undefined;
maps_search(Pred, {K, V, I}) ->
    case Pred(K, V) of
        true ->
            {K, V};
        false ->
            maps_search(Pred, maps:next(I))
    end;
maps_search(Pred, Map) when is_map(Map) ->
    maps_search(Pred, maps:next(maps:iterator(Map))).

msg_priority(Msg) ->
    case mc:is(Msg) of
        true ->
            case mc:priority(Msg) of
                P when is_integer(P) ->
                    max(0, min(P, ?MAX_PRIORITY));
                _ ->
                    ?DEFAULT_PRIORITY
            end;
        false ->
            ?DEFAULT_PRIORITY
    end.

do_snapshot(MacVer, Ts, Ch, RaAux, ReclaimableBytes, Force)
  when element(1, Ch) == checkpoint andalso
       is_integer(MacVer)  andalso
       MacVer >= 8 ->
    Idx = element(2, Ch),
    LastTs = element(3, Ch),
    do_snapshot(MacVer, Ts, #snapshot{index = Idx, timestamp = LastTs},
                RaAux, ReclaimableBytes, Force);
do_snapshot(MacVer, Ts,
            #snapshot{timestamp = SnapTime,
                      reclaimable_bytes = LastReclaimableBytes,
                      min_reclaimable = MinReclaimable0} = Snap0,
            RaAux, ReclaimableBytes, Force)
  when is_integer(MacVer) andalso MacVer >= 8 ->
    {CheckMinInterval, SnapMinReclaimable} =
        persistent_term:get(quorum_queue_snapshot_config,
                            {?CHECK_MIN_INTERVAL_MS,
                             ?SNAP_MIN_RECLAIMABLE_B}),
    TimeSince = Ts - SnapTime,
    case TimeSince > CheckMinInterval orelse Force of
        true ->
            DataRemoved = ReclaimableBytes - LastReclaimableBytes,
            WalFillRatio = ra_aux:wal_fill_ratio(RaAux),
            %% Scale the minimum reclaimable threshold inversely with the
            %% WAL fill ratio. When the WAL is nearly empty the threshold
            %% is high so we defer; when the WAL is nearly full the
            %% threshold drops so we snapshot before rollover.
            %% Also ensure the removed data exceeds the approximate
            %% snapshot size so that the snapshot is smaller than the
            %% data it saves.
            ScaledLimit = round(MinReclaimable0 *
                                (1.0 - WalFillRatio)),
            MacState = ra_aux:machine_state(RaAux),
            Limit = max(ScaledLimit, approx_snap_size(MacState)),
            case DataRemoved > Limit orelse Force of
                true ->
                    Range = max(1, SnapMinReclaimable - ?SNAP_MIN_RECLAIMABLE_LOW_B),
                    MinReclaimable = ?SNAP_MIN_RECLAIMABLE_LOW_B + rand:uniform(Range),
                    Idx = ra_aux:last_applied(RaAux),
                    MsgsTot = messages_total(MacState),
                    Snap = #snapshot{index = Idx,
                                     timestamp = Ts,
                                     messages_total = MsgsTot,
                                     reclaimable_bytes = ReclaimableBytes,
                                     min_reclaimable = MinReclaimable},
                    Cond = #{condition => [{written, Idx},
                                           no_snapshot_sends]},
                    {Snap, [{release_cursor, Idx, MacState, Cond}]};
                false ->
                    {Snap0, []}
            end;
        false ->
            {Snap0, []}
    end.

approx_snap_size(#?STATE{consumers = Consumers,
                         enqueuers = Enqueuers,
                         waiting_consumers = Waiting} = State) ->
    MsgsTot = messages_total(State),
    NumEnqs = map_size(Enqueuers),
    NumCons = map_size(Consumers),
    NumWaiting = length(Waiting),
    CheckedOut = maps:fold(
                   fun (_, #consumer{checked_out = C}, Acc) ->
                           Acc + map_size(C)
                   end, 0, Consumers),
    4096 +
    MsgsTot * 32 +
    CheckedOut * 72 +
    NumEnqs * 112 +
    NumCons * 296 +
    NumWaiting * 312.

discard(Meta, MsgIds, ConsumerKey,
        #consumer{checked_out = Checked} = Con,
        DelFailed, Anns,
        #?STATE{cfg = #cfg{dead_letter_handler = DLH},
                reclaimable_bytes = DiscardedBytes0,
                dlx = DlxState0} = State0) ->
    %% We publish to dead-letter exchange in the same order
    %% as messages got rejected by the client.
    DiscardMsgs = lists:filtermap(
                    fun(Id) ->
                            case maps:get(Id, Checked, undefined) of
                                undefined ->
                                    false;
                                ?C_MSG(Msg0) ->
                                    {true, incr_msg_headers(Msg0, DelFailed, Anns)}
                            end
                    end, MsgIds),
    {DlxState, RetainedBytes, Effects} =
        discard_or_dead_letter(DiscardMsgs, rejected, DLH, DlxState0),
    State = State0#?STATE{dlx = DlxState,
                          reclaimable_bytes = DiscardedBytes0 - RetainedBytes},
    complete_and_checkout(Meta, MsgIds, ConsumerKey, Con, Effects, State).

incr_msg_headers(Msg0, DeliveryFailed, Anns) ->
    Msg1 = update_msg_header(acquired_count, fun incr/1, 1, Msg0),
    Msg2 = case map_size(Anns) > 0 of
               true ->
                   update_msg_header(anns,
                                      fun(A) -> merge_msg_anns(A, Anns) end,
                                      merge_msg_anns(#{}, Anns),
                                      Msg1);
               false ->
                   Msg1
           end,
    case DeliveryFailed of
        true ->
            update_msg_header(delivery_count, fun incr/1, 1, Msg2);
        false ->
            Msg2
    end.

%% Merges client-supplied annotations into the existing `anns' map, capping
%% the result at ?MAX_MSG_ANNS_SIZE distinct non-reserved keys. Existing
%% keys can still be updated once the cap is reached, but new non-reserved
%% keys beyond the cap are dropped. ?RESERVED_ANN_KEYS are exempt from the
%% cap: see their comments.
%% Which of New's keys are kept once the cap is hit is itself part of the
%% resulting state, so New is traversed in a defined order: unlike plain
%% maps:fold/3, iteration order is unspecified and can differ between
%% replicas, which would otherwise let them diverge on the same command.
%% When both maps together can never exceed the cap, no key can possibly
%% be dropped, so maps:merge/2 is equivalent and avoids the fold.
merge_msg_anns(Existing, New)
  when map_size(Existing) + map_size(New) =< ?MAX_MSG_ANNS_SIZE ->
    maps:merge(Existing, New);
merge_msg_anns(Existing, New) ->
    %% map_size(Acc) also counts reserved keys, which are exempt from the
    %% cap. Counting them would make the effective cap on non-reserved
    %% keys depend on whether reserved keys happened to be merged in
    %% before or after this call, so a running count of non-reserved keys
    %% is threaded through the fold instead.
    NonReservedCount0 = map_size(Existing) - count_reserved_anns(Existing),
    {Acc, _} =
        maps:fold(
          fun(Key, Value, {AccMap, NonReservedCount}) ->
                  case lists:member(Key, ?RESERVED_ANN_KEYS) of
                      true ->
                          {maps:put(Key, Value, AccMap), NonReservedCount};
                      false ->
                          case maps:is_key(Key, AccMap) of
                              true ->
                                  %% updating an already-present key does
                                  %% not grow the non-reserved count
                                  {maps:put(Key, Value, AccMap),
                                   NonReservedCount};
                              false when NonReservedCount < ?MAX_MSG_ANNS_SIZE ->
                                  {maps:put(Key, Value, AccMap),
                                   NonReservedCount + 1};
                              false ->
                                  {AccMap, NonReservedCount}
                          end
                  end
          end, {Existing, NonReservedCount0}, maps:iterator(New, ordered)),
    Acc.

count_reserved_anns(Anns) ->
    lists:foldl(
      fun(Key, Acc) ->
              case maps:is_key(Key, Anns) of
                  true -> Acc + 1;
                  false -> Acc
              end
      end, 0, ?RESERVED_ANN_KEYS).

exec_read(Flru0, ReadPlan, Msgs) ->
    try ra_log_read_plan:execute(ReadPlan, Flru0) of
        {Entries, Flru} ->
            %% return a list in original order
            {lists:map(fun ({MsgId, Msg}) ->
                               Idx = get_msg_idx(Msg),
                               Header = get_msg_header(Msg),
                               Cmd = maps:get(Idx, Entries),
                               {MsgId, {Header, get_msg_from_cmd(Cmd)}}
                       end, Msgs), Flru}
    catch exit:{missing_key, _}
            when Flru0 =/= undefined ->
              %% this segment has most likely been appended to but the
              %% cached index doesn't know about new items and need to be
              %% re-generated
              _ = ra_flru:evict_all(Flru0),
              %% retry without segment cache
              exec_read(undefined, ReadPlan, Msgs)
    end.

maps_ordered_keys(Map) ->
    lists:sort(maps:keys(Map)).

%% enqueue overhead: 256b + message size

estimate_reclaimable_size(#?ENQ_V2{}) ->
    0;
estimate_reclaimable_size(Cmd)
  when is_record(Cmd, settle) orelse
       is_record(Cmd, return) orelse
       is_record(Cmd, discard) orelse
       is_record(Cmd, credit) ->
    128;
estimate_reclaimable_size(#checkout{}) ->
    300;
estimate_reclaimable_size(#register_enqueuer{}) ->
    200;
estimate_reclaimable_size(#modify{}) ->
    256;
estimate_reclaimable_size(#update_config{}) ->
    512;
estimate_reclaimable_size(#purge{}) ->
    64;
estimate_reclaimable_size(#purge_nodes{}) ->
    64;
estimate_reclaimable_size(#requeue{}) ->
    0;
estimate_reclaimable_size(#tx{cmd = Cmd}) ->
    %% A transactional enqueue holds the message body.
    estimate_reclaimable_size(Cmd);
estimate_reclaimable_size(#tx_discharge{}) ->
    64;
estimate_reclaimable_size(#tx_prepare{}) ->
    64;
estimate_reclaimable_size(#enqueue{}) ->
    0;
estimate_reclaimable_size({nodeup, _}) ->
    96;
estimate_reclaimable_size({down, _, _}) ->
    96;
estimate_reclaimable_size({dlx, _Cmd}) ->
    64;
estimate_reclaimable_size(_Cmd) ->
    %% something is better than nothing
    64.


dlx_apply(_Meta, {dlx, {settle, MsgIds}}, at_least_once,
          #?DLX{consumer = #dlx_consumer{checked_out = Checked0}} = State0) ->
    Acked = maps:with(MsgIds, Checked0),
    {DBytes, State} =
        maps:fold(
          fun(MsgId, ?TUPLE(_Rsn, Msg),
              {Sz, #?DLX{consumer = #dlx_consumer{checked_out = Checked} = C,
                         msg_bytes_checkout = BytesCheckout} = S}) ->
                  Hdr = get_msg_header(Msg),
                  Size = get_header(size, Hdr),
                  {Sz + Size + ?ENQ_OVERHEAD_B,
                   S#?DLX{consumer = C#dlx_consumer{checked_out =
                                                    maps:remove(MsgId, Checked)},
                          msg_bytes_checkout = BytesCheckout - Size}}
          end, {0, State0}, Acked),
    {State, DBytes,
     [{mod_call, rabbit_global_counters, messages_dead_lettered_confirmed,
       [rabbit_quorum_queue, at_least_once, maps:size(Acked)]}]};
dlx_apply(_, {dlx, {checkout, Pid, Prefetch}},
          at_least_once,
          #?DLX{consumer = undefined} = State0) ->
    State = State0#?DLX{consumer = #dlx_consumer{pid = Pid,
                                                 prefetch = Prefetch}},
    {State, 0, []};
dlx_apply(_, {dlx, {checkout, ConsumerPid, Prefetch}},
          at_least_once,
          #?DLX{consumer = #dlx_consumer{pid = OldConsumerPid,
                                         checked_out = CheckedOldConsumer},
                discards = Discards0,
                msg_bytes = Bytes,
                msg_bytes_checkout = BytesCheckout} = State0) ->
    %% Since we allow only a single consumer, the new consumer replaces the old consumer.
    case ConsumerPid of
        OldConsumerPid ->
            ok;
        _ ->
            ?LOG_DEBUG("Terminating ~p since ~p becomes active rabbit_fifo_dlx_worker",
                       [OldConsumerPid, ConsumerPid]),
            %% turn into aux command
            ensure_worker_terminated(State0)
    end,
    %% All checked out messages to the old consumer need to be returned to the discards queue
    %% such that these messages will be re-delivered to the new consumer.
    %% When inserting back into the discards queue, we respect the original order in which messages
    %% were discarded.
    {Discards, BytesMoved} = maps:fold(
                               fun(_Id, ?TUPLE(_, Msg) = RsnMsg, {D, B}) ->
                                       Size = get_header(size, get_msg_header(Msg)),
                                       {lqueue:in_r(RsnMsg, D), B + Size}
                               end,
                               {Discards0, 0},
                               maps:iterator(CheckedOldConsumer, reversed)),
    State = State0#?DLX{consumer = #dlx_consumer{pid = ConsumerPid,
                                                 prefetch = Prefetch},
                        discards = Discards,
                        msg_bytes = Bytes + BytesMoved,
                        msg_bytes_checkout = BytesCheckout - BytesMoved},
    {State, 0, []};
dlx_apply(_, Cmd, DLH, State) ->
    ?LOG_DEBUG("Ignoring command ~tp for dead_letter_handler ~tp", [Cmd, DLH]),
    {State, 0, []}.

%% nodeup: 74 bytes
%% down: 90 bytes
%% enqueue overhead 210

ensure_worker_started(QRef, #?DLX{consumer = undefined}) ->
    start_worker(QRef);
ensure_worker_started(QRef, #?DLX{consumer = #dlx_consumer{pid = Pid}}) ->
    case is_local_and_alive(Pid) of
        true ->
            ?LOG_DEBUG("rabbit_fifo_dlx_worker ~tp already started for ~ts",
                             [Pid, rabbit_misc:rs(QRef)]);
        false ->
            start_worker(QRef)
    end.

%% Ensure that starting the rabbit_fifo_dlx_worker succeeds.
%% Therefore, do not use an effect.
%% Also therefore, if starting the rabbit_fifo_dlx_worker fails, let the
%% Ra server process crash in which case another Ra node will become leader.
start_worker(QRef) ->
    {ok, Pid} = supervisor:start_child(rabbit_fifo_dlx_sup, [QRef]),
    ?LOG_DEBUG("started rabbit_fifo_dlx_worker ~tp for ~ts",
                     [Pid, rabbit_misc:rs(QRef)]).

ensure_worker_terminated(#?DLX{consumer = undefined}) ->
    ok;
ensure_worker_terminated(#?DLX{consumer = #dlx_consumer{pid = Pid}}) ->
    terminate_dlx_worker(Pid).

terminate_dlx_worker(Pid) ->
    case is_local_and_alive(Pid) of
        true ->
            %% Note that we can't return a mod_call effect here
            %% because mod_call is executed on the leader only.
            ok = supervisor:terminate_child(rabbit_fifo_dlx_sup, Pid),
            ?LOG_DEBUG("terminated rabbit_fifo_dlx_worker ~tp", [Pid]);
        false ->
            ok
    end.

local_alive_consumer_pid(#?DLX{consumer = undefined}) ->
    undefined;
local_alive_consumer_pid(#?DLX{consumer = #dlx_consumer{pid = Pid}}) ->
    case is_local_and_alive(Pid) of
        true ->
            Pid;
        false ->
            undefined
    end.

is_local_and_alive(Pid)
  when node(Pid) =:= node() ->
    is_process_alive(Pid);
is_local_and_alive(_) ->
    false.

update_config(at_least_once, at_least_once, _, State) ->
    case local_alive_consumer_pid(State) of
        undefined ->
            {State, []};
        Pid ->
            %% Notify rabbit_fifo_dlx_worker about potentially updated policies.
            {State, [{send_msg, Pid, {dlx_event, self(), lookup_topology}, cast}]}
    end;
update_config(SameDLH, SameDLH, _, State) ->
    {State, []};
update_config(OldDLH, NewDLH, QRes, State0) ->
    LogOnLeader = {mod_call, logger, debug,
                   ["Switching dead_letter_handler from ~tp to ~tp for ~ts",
                    [OldDLH, NewDLH, rabbit_misc:rs(QRes)]]},
    {State1, Effects0} = switch_from(OldDLH, QRes, State0),
    {State, Effects} = switch_to(NewDLH, State1, Effects0),
    {State, [LogOnLeader | Effects]}.

switch_from(at_least_once, QRes, DlxState) ->
    %% Switch from at-least-once to some other strategy.
    %% TODO: do worker teardown in aux handler
    {Num, Bytes} = dlx_stat(DlxState),
    Pid = case DlxState of
              #?DLX{consumer = #dlx_consumer{pid = P}} ->
                  P;
              _ -> undefined
          end,
    %% Log only on leader.
    {#?DLX{}, [{aux, {dlx, teardown, Pid}},
               {mod_call, logger, info,
               ["Deleted ~b dead-lettered messages (with total messages size of ~b bytes) in ~ts",
                [Num, Bytes, rabbit_misc:rs(QRes)]]}]};
switch_from(_, _, State) ->
    {State, []}.

switch_to(at_least_once, _, Effects) ->
    %% Switch from some other strategy to at-least-once.
    %% Dlx worker needs to be started on the leader.
    %% The cleanest way to determine the Ra state of this node is
    %% delegation to handle_aux.
    {#?DLX{}, Effects ++ [{aux, {dlx, setup}}]};
switch_to(_, State, Effects) ->
    {State, Effects}.


dlx_purge(#?DLX{consumer = Consumer0} = State) ->
    Consumer = case Consumer0 of
                   undefined ->
                       undefined;
                   #dlx_consumer{} ->
                       Consumer0#dlx_consumer{checked_out = #{}}
               end,
    State#?DLX{discards = lqueue:new(),
               msg_bytes = 0,
               msg_bytes_checkout = 0,
               consumer = Consumer}.

dlx_stat(#?DLX{consumer = Con,
               discards = Discards,
               msg_bytes = MsgBytes,
               msg_bytes_checkout = MsgBytesCheckout}) ->
    Num0 = lqueue:len(Discards),
    Num = case Con of
              undefined ->
                  Num0;
              #dlx_consumer{checked_out = Checked} ->
                  %% O(1) because Erlang maps maintain their own size
                  Num0 + maps:size(Checked)
          end,
    Bytes = MsgBytes + MsgBytesCheckout,
    {Num, Bytes}.


dlx_overview(#?DLX{consumer = undefined,
                  msg_bytes = MsgBytes,
                  msg_bytes_checkout = 0,
                  discards = Discards}) ->
    dlx_overview0(Discards, #{}, MsgBytes, 0);
dlx_overview(#?DLX{consumer = #dlx_consumer{checked_out = Checked},
                  msg_bytes = MsgBytes,
                  msg_bytes_checkout = MsgBytesCheckout,
                  discards = Discards}) ->
    dlx_overview0(Discards, Checked, MsgBytes, MsgBytesCheckout).

dlx_overview0(Discards, Checked, MsgBytes, MsgBytesCheckout) ->
    #{num_discarded => lqueue:len(Discards),
      num_discard_checked_out => maps:size(Checked),
      discard_message_bytes => MsgBytes,
      discard_checkout_message_bytes => MsgBytesCheckout}.


discard_or_dead_letter(Msgs, Reason, undefined, State) ->
    {State, 0,
     [{mod_call, rabbit_global_counters, messages_dead_lettered,
       [Reason, rabbit_quorum_queue, disabled, length(Msgs)]}]};
discard_or_dead_letter(Msgs0, Reason, {at_most_once, {Mod, Fun, Args}}, State) ->
    Idxs = [get_msg_idx(Elem) || Elem <- Msgs0],
    %% TODO: this could be turned into a log_ext effect instead to avoid
    %% reading from disk inside the qq process
    Effect = {log, Idxs,
              fun (Log) ->
                      Lookup = maps:from_list(lists:zip(Idxs, Log)),
                      Msgs = [begin
                                  Idx = get_msg_idx(Msg),
                                  Hdr = get_msg_header(Msg),
                                  Cmd = maps:get(Idx, Lookup),
                                  %% ensure header delivery count
                                  %% is copied to the message container
                                  annotate_msg(Hdr, rabbit_fifo:get_msg_from_cmd(Cmd))
                              end || Msg <- Msgs0],
                      [{mod_call, Mod, Fun, Args ++ [Reason, Msgs]}]
              end},
    {State, 0, [Effect]};
discard_or_dead_letter(Msgs, Reason, at_least_once, State0)
  when Reason =/= maxlen ->
    {State, RetainedBytes} = lists:foldl(
                               fun(Msg, {#?DLX{discards = D,
                                              msg_bytes = B} = S, R}) ->
                                       MsgSize = size_in_bytes(Msg),
                                       {S#?DLX{discards = lqueue:in(?TUPLE(Reason, Msg), D),
                                               msg_bytes = B + MsgSize},
                                        R + MsgSize + ?ENQ_OVERHEAD_B}
                               end, {State0, 0}, Msgs),
    {State, RetainedBytes,
     [{mod_call, rabbit_global_counters, messages_dead_lettered,
       [Reason, rabbit_quorum_queue, at_least_once, length(Msgs)]}]}.


size_in_bytes(Msg) ->
    Header = get_msg_header(Msg),
    get_header(size, Header).

dlx_checkout(at_least_once, #?DLX{consumer = #dlx_consumer{}} = State) ->
    dlx_checkout0(dlx_checkout_one(State), []);
dlx_checkout(_, State) ->
    {State, []}.

dlx_checkout0({success, MsgId, ?TUPLE(Reason, Msg), State}, SendAcc) ->
    Idx = get_msg_idx(Msg),
    Hdr = get_msg_header(Msg),
    DelMsg = {Idx, {Reason, Hdr, MsgId}},
    dlx_checkout0(dlx_checkout_one(State), [DelMsg | SendAcc]);
dlx_checkout0(#?DLX{consumer = #dlx_consumer{pid = Pid}} = State, SendAcc) ->
    Effects = dlx_delivery_effects(Pid, SendAcc),
    {State, Effects}.

dlx_checkout_one(#?DLX{consumer = #dlx_consumer{checked_out = Checked,
                                               prefetch = Prefetch}} = State)
  when map_size(Checked) >= Prefetch ->
    State;
dlx_checkout_one(#?DLX{discards = Discards0,
                       msg_bytes = Bytes,
                       msg_bytes_checkout = BytesCheckout,
                       consumer = #dlx_consumer{checked_out = Checked0,
                                                next_msg_id = Next} = Con0} = State0) ->
    case lqueue:out(Discards0) of
        {{value, ?TUPLE(_, Msg) = ReasonMsg}, Discards} ->
            Checked = maps:put(Next, ReasonMsg, Checked0),
            Size = size_in_bytes(Msg),
            State = State0#?DLX{discards = Discards,
                                msg_bytes = Bytes - Size,
                                msg_bytes_checkout = BytesCheckout + Size,
                                consumer = Con0#dlx_consumer{checked_out = Checked,
                                                             next_msg_id = Next + 1}},
            {success, Next, ReasonMsg, State};
        {empty, _} ->
            State0
    end.

dlx_delivery_effects(_CPid, []) ->
    [];
dlx_delivery_effects(CPid, Msgs0) ->
    Msgs1 = lists:reverse(Msgs0),
    {RaftIdxs, RsnIds} = lists:unzip(Msgs1),
    [{log, RaftIdxs,
      fun(Log) ->
              Msgs = lists:zipwith(
                       fun (Cmd, {Reason, H, MsgId}) ->
                               {MsgId, {Reason,
                                        annotate_msg(H, rabbit_fifo:get_msg_from_cmd(Cmd))}}
                       end, Log, RsnIds),
              [{send_msg, CPid, {dlx_event, self(), {dlx_delivery, Msgs}}, [cast]}]
      end}].

consumer_info(ConsumerKey,
              #consumer{checked_out = Checked,
                        credit = Credit,
                        delivery_count = DeliveryCount,
                        next_msg_id = NextMsgId},
              State) ->
    #?STATE{cfg = #cfg{consumer_strategy = Strat}} = State,
    #{next_msg_id => NextMsgId,
      credit => Credit,
      key => ConsumerKey,
      delivery_count => DeliveryCount,
      is_active => is_active(ConsumerKey, State),
      consumer_strategy => Strat,
      num_checked_out => map_size(Checked)}.

handle_waiting_timedout_consumers(Meta, Key, MsgIds, State0) ->
    case State0 of
        #?STATE{cfg = #cfg{consumer_strategy = single_active},
                waiting_consumers = Waiting0} ->
            %% check if consumer key relates to any of the waiting
            %% consumers
            case find_waiting_consumer(Key, Waiting0) of
                {CKey, #consumer{status = {timeout, Inner},
                                 timed_out_msg_ids = TimedMsgIds} = WC0} ->
                    case TimedMsgIds -- MsgIds of
                        [] ->
                            %% all timed out msgids have been settled
                            WC = WC0#consumer{status = Inner,
                                              timed_out_msg_ids = []},
                            Waiting = add_waiting({CKey, WC}, Waiting0),
                            {State, Effects} =
                            activate_next_consumer(
                              State0#?STATE{waiting_consumers = Waiting}, []),
                            checkout(Meta, State0, State, Effects);
                        Rem ->
                            WC = WC0#consumer{timed_out_msg_ids = Rem},
                            Waiting = add_waiting({CKey, WC}, Waiting0),
                            {State0#?STATE{waiting_consumers  = Waiting}, ok}
                    end;
                _ ->
                    {State0, ok}
            end;
        _ ->
            {State0, ok}
    end.

is_resumable(#consumer{cfg = #consumer_cfg{meta = #{resume := _}}}) ->
    true;
is_resumable(#consumer{}) ->
    false.

is_detached({detached, _, _}) ->
    true;
is_detached(_) ->
    false.

resume_timer(ConsumerKey, ExpiresAt) ->
    {timer, {consumer_resume_timeout, ConsumerKey}, ExpiresAt, {abs, true}}.

accept_resume(#{resume := #{id := Id, timeout := Timeout},
                username := Username} = Meta, ConsumerTimeout,
              #?STATE{cfg = #cfg{consumer_strategy = competing},
                      resume = #resume{timeout_max = Max}})
  when is_binary(Id) andalso
       is_binary(Username) andalso
       is_integer(Timeout) andalso Timeout > 0 andalso
       is_integer(Max) andalso Max > 0 ->
    %% The resume timeout stays below the consumer timeout.
    case lists:min([Timeout, Max, ConsumerTimeout - 1]) of
        Effective when Effective > 0 ->
            Meta#{resume := #{id => Id, timeout => Effective}};
        _ ->
            maps:remove(resume, Meta)
    end;
accept_resume(Meta, _ConsumerTimeout, _State) ->
    maps:remove(resume, Meta).

find_resumable(#{resume := #{id := Id}, username := Username},
               #?STATE{consumers = Consumers,
                       resume = #resume{ids = Ids}}) ->
    case Ids of
        #{{Username, Id} := ConsumerKey}
          when is_map_key(ConsumerKey, Consumers) ->
            {ok, ConsumerKey};
        _ ->
            error
    end;
find_resumable(_Meta, _State) ->
    error.

register_resume_id(ConsumerKey, #{resume := #{id := Id}, username := Username},
                   #?STATE{resume = #resume{ids = Ids} = Resume} = State) ->
    State#?STATE{resume = Resume#resume{ids = Ids#{{Username, Id} => ConsumerKey}}};
register_resume_id(_ConsumerKey, _Meta, State) ->
    State.

forget_resume(ConsumerKey,
              #consumer{cfg = #consumer_cfg{meta = #{resume := #{id := Id},
                                                     username := Username}}},
              #?STATE{resume = #resume{ids = Ids0,
                                       pending = Pending} = Resume} = State) ->
    Ids = case Ids0 of
              #{{Username, Id} := ConsumerKey} ->
                  maps:remove({Username, Id}, Ids0);
              _ ->
                  Ids0
          end,
    State#?STATE{resume = Resume#resume{ids = Ids,
                                        pending = maps:remove(ConsumerKey,
                                                              Pending)}};
forget_resume(_ConsumerKey, #consumer{}, State) ->
    State.

set_resume_pending(ConsumerKey, [],
                   #?STATE{resume = #resume{pending = Pending} = Resume} = State) ->
    State#?STATE{resume = Resume#resume{pending = maps:remove(ConsumerKey,
                                                              Pending)}};
set_resume_pending(ConsumerKey, MsgIds,
                   #?STATE{resume = #resume{pending = Pending} = Resume} = State) ->
    State#?STATE{resume = Resume#resume{pending = Pending#{ConsumerKey => MsgIds}}}.

resume_info(#{resume := #{timeout := Timeout}}, Info) ->
    Info#{resumable => true,
          resume_timeout => Timeout};
resume_info(_Meta, Info) ->
    Info#{resumable => false}.

resume_reply(ConsumerKey, #consumer{cfg = #consumer_cfg{meta = Meta},
                                    next_msg_id = NextMsgId} = Con,
             Applied, Dropped, Pending, State) ->
    Info = resume_info(Meta, consumer_info(ConsumerKey, Con, State)),
    Info#{resumed => true,
          applied => Applied,
          dropped => Dropped,
          resume_pending => Pending,
          last_msg_id => NextMsgId - 1}.

detach_consumer(_Meta, _ConsumerKey, #consumer{status = {detached, _, _}},
                State, Effects) ->
    {State, Effects};
detach_consumer(#{system_time := Ts}, ConsumerKey,
                #consumer{cfg = #consumer_cfg{meta = #{resume :=
                                                       #{timeout := Timeout}}},
                          status = Status} = Con0,
                #?STATE{consumers = Consumers,
                        resume = #resume{pending = Pending} = Resume} = State0,
                Effects0) ->
    ExpiresAt = Ts + Timeout,
    Con = Con0#consumer{status = {detached, ExpiresAt, Status},
                        credit = 0,
                        drain = false},
    State = State0#?STATE{consumers = Consumers#{ConsumerKey := Con},
                          resume = Resume#resume{pending =
                                                 maps:remove(ConsumerKey,
                                                             Pending)},
                          last_active = Ts},
    Effects = consumer_update_active_effects(
                State, Con, false, detached,
                [resume_timer(ConsumerKey, ExpiresAt) | Effects0]),
    {State, Effects}.

resume_consumer(Meta, ConsumerKey, {Tag, Pid}, ConsumerMeta, {Life, Mode},
                Priority, Timeout, Recover,
                #?STATE{consumers = Consumers,
                        cfg = #cfg{resource = QName},
                        resume = #resume{pending = Pending0}} = State0) ->
    #consumer{cfg = #consumer_cfg{pid = OldPid, tag = OldTag} = CCfg,
              status = Status} = Con0 = maps:get(ConsumerKey, Consumers),
    case OldPid == Pid andalso not is_detached(Status) of
        true ->
            %% The same resume, applied again after a leader change.
            Pending = maps:get(ConsumerKey, Pending0, []),
            {State0,
             {ok, resume_reply(ConsumerKey, Con0, [], [], Pending, State0)}, []};
        false ->
            TakeoverEffects =
                case is_detached(Status) of
                    true ->
                        [];
                    false ->
                        [{send_msg, OldPid,
                          {consumer_taken_over, QName, OldTag}, ra_event}]
                end,
            Con1 = Con0#consumer{cfg = CCfg#consumer_cfg{pid = Pid,
                                                         tag = Tag,
                                                         meta = ConsumerMeta,
                                                         credit_mode = Mode,
                                                         lifetime = Life,
                                                         priority = Priority,
                                                         timeout = Timeout},
                                 status = up,
                                 timed_out_msg_ids = [],
                                 credit = included_credit(Mode),
                                 delivery_count = initial_delivery_count(Mode),
                                 drain = false},
            State1 = State0#?STATE{consumers = Consumers#{ConsumerKey := Con1}},
            {State2, Applied, Pending, Dropped, Effects1} =
                recover_consumer(Meta, ConsumerKey, Recover, State1,
                                 TakeoverEffects),
            Con2 = maps:get(ConsumerKey, State2#?STATE.consumers),
            State = register_resume_id(
                      ConsumerKey, ConsumerMeta,
                      set_resume_pending(ConsumerKey, Pending,
                                         update_or_remove_con(Meta, ConsumerKey,
                                                              Con2, State2))),
            Reply = {ok, resume_reply(ConsumerKey, Con2, Applied, Dropped,
                                      Pending, State)},
            Effects = [{monitor, process, Pid},
                       {timer, {consumer_resume_timeout, ConsumerKey}, infinity}
                       | Effects1],
            checkout(Meta, State0, State, Effects, Reply)
    end.

%% Messages with a pending transactional settlement stay with their
%% transaction.
recover_consumer(Meta, ConsumerKey, Recover, State0, Effects0) ->
    {Outcomes0, Held0} = case Recover of
                             #{incarnation := ConsumerKey,
                               outcomes := O,
                               held := H} ->
                                 {O, H};
                             _ ->
                                 {[], []}
                         end,
    Settling = settling_msg_ids(ConsumerKey, State0),
    #consumer{checked_out = Checked0} =
        maps:get(ConsumerKey, State0#?STATE.consumers),
    Outcomes = [{Id, O} || {Id, O} <- Outcomes0,
                           is_map_key(Id, Checked0),
                           not is_map_key(Id, Settling)],
    {State1, Effects1} =
        lists:foldl(fun ({MsgId, Outcome}, {S, E}) ->
                            apply_resume_outcome(Meta, ConsumerKey, MsgId,
                                                 Outcome, S, E)
                    end, {State0, Effects0}, Outcomes),
    Held = [Id || Id <- lists:usort(Held0),
                  is_map_key(Id, Checked0),
                  not is_map_key(Id, Settling),
                  not lists:keymember(Id, 1, Outcomes)],
    {State2, Pending, Dropped, Effects2} =
        hold_resumed(Meta, ConsumerKey, Held, State1, Effects1),
    #consumer{checked_out = Checked2} = Con2 =
        maps:get(ConsumerKey, State2#?STATE.consumers),
    Rest = [Id || Id <- lists:sort(maps:keys(Checked2)),
                  not lists:member(Id, Pending),
                  not is_map_key(Id, Settling)],
    {State3, Effects3} = return_multiple(Meta, ConsumerKey, Con2, Rest, true,
                                         #{}, Effects2, State2),
    {State3, [Id || {Id, _} <- Outcomes], Pending, Dropped, Effects3}.

apply_resume_outcome(Meta, ConsumerKey, MsgId, Outcome, State0, Effects0) ->
    Con = maps:get(ConsumerKey, State0#?STATE.consumers),
    case Outcome of
        accepted ->
            complete(Meta, ConsumerKey, [MsgId], Con, State0, Effects0);
        rejected ->
            discard_msgs(Meta, ConsumerKey, Con, [MsgId], true, #{},
                         State0, Effects0);
        released ->
            return_multiple(Meta, ConsumerKey, Con, [MsgId], false, #{},
                            Effects0, State0);
        {modified, DeliveryFailed, false, Anns} ->
            return_multiple(Meta, ConsumerKey, Con, [MsgId], DeliveryFailed,
                            Anns, Effects0, State0);
        {modified, DeliveryFailed, true, Anns} ->
            discard_msgs(Meta, ConsumerKey, Con, [MsgId], DeliveryFailed, Anns,
                         State0, Effects0)
    end.

%% A held delivery is the same delivery attempt, so it counts as acquired
%% again but not as failed. Its consumer timeout starts again.
hold_resumed(#{system_time := Ts} = Meta, ConsumerKey, MsgIds,
             #?STATE{cfg = #cfg{dead_letter_handler = DLH} = Cfg} = State0,
             Effects0) ->
    lists:foldl(
      fun (MsgId, {S0, Pending, Dropped, E0}) ->
              #consumer{checked_out = Checked,
                        cfg = #consumer_cfg{timeout = Timeout}} = Con =
                  maps:get(ConsumerKey, S0#?STATE.consumers),
              ?C_MSG(Msg0) = maps:get(MsgId, Checked),
              Msg = update_msg_header(acquired_count, fun incr/1, 1, Msg0),
              case is_limit_exceeded(get_msg_header(Msg), Cfg) of
                  true ->
                      #?STATE{dlx = DlxState0,
                              reclaimable_bytes = Recl} = S0,
                      {DlxState, Retained, DlxEffects} =
                          discard_or_dead_letter([Msg], delivery_limit, DLH,
                                                 DlxState0),
                      S1 = S0#?STATE{dlx = DlxState,
                                     reclaimable_bytes = Recl - Retained},
                      {S, E} = complete(Meta, ConsumerKey, [MsgId], Con, S1, E0),
                      {S, Pending, Dropped ++ [MsgId], E ++ DlxEffects};
                  false ->
                      Con1 = Con#consumer{checked_out =
                                          Checked#{MsgId := ?C_MSG(Ts + Timeout,
                                                                   Msg)}},
                      Consumers = S0#?STATE.consumers,
                      {S0#?STATE{consumers = Consumers#{ConsumerKey := Con1}},
                       Pending ++ [MsgId], Dropped, E0}
              end
      end, {State0, [], [], Effects0}, MsgIds).

discard_msgs(Meta, ConsumerKey, #consumer{checked_out = Checked} = Con, MsgIds,
             DeliveryFailed, Anns,
             #?STATE{cfg = #cfg{dead_letter_handler = DLH},
                     reclaimable_bytes = Recl,
                     dlx = DlxState0} = State0, Effects0) ->
    Msgs = [incr_msg_headers(Msg, DeliveryFailed, Anns)
            || Id <- MsgIds, ?C_MSG(Msg) <- [maps:get(Id, Checked, undefined)]],
    {DlxState, Retained, DlxEffects} =
        discard_or_dead_letter(Msgs, rejected, DLH, DlxState0),
    State1 = State0#?STATE{dlx = DlxState,
                           reclaimable_bytes = Recl - Retained},
    complete(Meta, ConsumerKey, MsgIds, Con, State1, Effects0 ++ DlxEffects).

deliver_resumed(_Meta, #?STATE{resume = #resume{pending = Pending}} = State,
                Effects)
  when map_size(Pending) =:= 0 ->
    {State, Effects};
deliver_resumed(Meta, #?STATE{resume = #resume{pending = Pending0}} = State0,
                Effects0) ->
    maps:fold(
      fun (ConsumerKey, MsgIds0, {S0, E0}) ->
              case S0#?STATE.consumers of
                  #{ConsumerKey := #consumer{status = up,
                                             credit = Credit,
                                             delivery_count = DelCnt,
                                             checked_out = Checked} = Con0}
                    when Credit > 0 ->
                      MsgIds1 = [Id || Id <- MsgIds0, is_map_key(Id, Checked)],
                      {Send, Rest} = lists:split(min(Credit, length(MsgIds1)),
                                                 MsgIds1),
                      Msgs = [{Id, Msg} || Id <- Send,
                                           ?C_MSG(Msg) <- [maps:get(Id, Checked)]],
                      N = length(Msgs),
                      Con = Con0#consumer{credit = Credit - N,
                                          delivery_count = add(DelCnt, N)},
                      S1 = set_resume_pending(
                             ConsumerKey, Rest,
                             update_or_remove_con(Meta, ConsumerKey, Con, S0)),
                      case Msgs of
                          [] ->
                              {S1, E0};
                          _ ->
                              {S1, E0 ++ [delivery_effect(ConsumerKey, Msgs, S1)]}
                      end;
                  #{ConsumerKey := _} ->
                      {S0, E0};
                  _ ->
                      {set_resume_pending(ConsumerKey, [], S0), E0}
              end
      end, {State0, Effects0}, maps:iterator(Pending0, ordered)).

update_consumer_status(timeout, #consumer{status = {detached, ExpiresAt,
                                                     Status}} = C)
  when is_atom(Status) ->
    C#consumer{status = {detached, ExpiresAt, {timeout, Status}}};
update_consumer_status(timeout, #consumer{status = {detached, _, _}} = C) ->
    C;
update_consumer_status(suspected_down, #consumer{status = Status} = C)
  when is_atom(Status) ->
    C#consumer{status = {suspected_down, Status}};
update_consumer_status(timeout, #consumer{status = Status} = C)
  when is_atom(Status) ->
    C#consumer{status = {timeout, Status}};
update_consumer_status(suspected_down, #consumer{status = {timeout, S}} = C) ->
    C#consumer{status = {suspected_down, S}};
update_consumer_status(timeout, #consumer{status = {_, _}} = C) ->
    C;
update_consumer_status(up, #consumer{status = {_, Status},
                                     timed_out_msg_ids = [_|_]} = C) ->
    C#consumer{status = {timeout, Status}};
update_consumer_status(up, #consumer{status = {_, Status},
                                     timed_out_msg_ids = []} = C) ->
    C#consumer{status = Status};
update_consumer_status(Target, #consumer{} = C) ->
    C#consumer{status = Target}.

