%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% @doc Provides an easy to consume API for interacting with the {@link rabbit_fifo.}
%% state machine implementation running inside a `ra' raft system.
%%
%% Handles command tracking and other non-functional concerns.
-module(rabbit_fifo_client).

-include_lib("kernel/include/logger.hrl").


-export([
         init/1,
         init/2,
         close/1,
         checkout/4,
         cancel_checkout/3,
         enqueue/3,
         enqueue/4,
         enqueue_txn/5,
         settle_txn/7,
         discharge_txn/4,
         prepare_txn/3,
         txn_pending/3,
         txn_info/3,
         dequeue/5,
         settle/3,
         return/3,
         discard/3,
         modify/6,
         credit/5,
         handle_ra_event/4,
         untracked_enqueue/2,
         purge/1,
         retry_delayed/2,
         assign_deferred/3,
         update_machine_state/2,
         pending_size/1,
         num_cached_segments/1,
         stat/1,
         stat/2,
         query_single_active_consumer/1,
         local_query/2,
         local_query/3,
         versioned_query/3,
         query_machine_version/2,
         cluster_name/1
         ]).

-define(SOFT_LIMIT, 32).
-define(COMMAND_TIMEOUT, 30000).
-define(COMMAND_RETRY_INTERVAL, 250).
-define(UNLIMITED_PREFETCH_COUNT, 2000). %% something large for ra
%% controls the timer for closing cached segments
-define(CACHE_SEG_TIMEOUT, 5000).
%% The machine version that applies transactional commands.
-define(TXN_MACHINE_VERSION, 10).

-type seq() :: non_neg_integer().
-type milliseconds() :: non_neg_integer().


-record(consumer, {key :: rabbit_fifo:consumer_key(),
                   % status = up :: up | cancelled,
                   last_msg_id :: seq() | -1 | undefined,
                   ack = false :: boolean(),
                   %% ids of a resumed consumer that are sent again
                   resuming = [] :: [seq()]
                  }).

-record(cfg, {servers = [] :: [ra:server_id()],
              soft_limit = ?SOFT_LIMIT :: non_neg_integer(),
              timeout :: non_neg_integer()
             }).

-record(state, {cfg :: #cfg{},
                leader :: undefined | ra:server_id(),
                queue_status  :: undefined | go | reject_publish,
                next_seq = 0 :: seq(),
                next_enqueue_seq = 1 :: seq(),
                %% indicates that we've exceeded the soft limit
                slow = false :: boolean(),
                unsent_commands = #{} :: #{rabbit_fifo:consumer_key() =>
                                           {[seq()], [seq()], [seq()]}},
                pending = #{} :: #{seq() =>
                                   {term(), rabbit_fifo:command()}},
                consumers = #{} :: #{rabbit_types:ctag() => #consumer{}},
                %% While a transaction is open, all enqueues and transactional
                %% commands use normal priority, so that the queue applies them
                %% in the order they were sent. Before switching, we hold back
                %% commands until no low priority enqueue is pending.
                txn = none :: none |
                              {draining, rabbit_txn_log:txn_id(),
                               Held :: queue:queue({term(), rabbit_fifo:command()})} |
                              {active, rabbit_txn_log:txn_id()},
                %% Whether the queue applies transactional commands, see
                %% txn_supported/1.
                txn_supported = false :: boolean(),
                txn_retry :: undefined | reference(),
                cached_segments :: undefined |
                                  {undefined | reference(),
                                   LastSeenMs :: milliseconds(),
                                   ra_flru:state()}
               }).

-opaque state() :: #state{}.

-export_type([state/0]).

%% @doc Create the initial state for a new rabbit_fifo sessions. A state is needed
%% to interact with a rabbit_fifo queue using @module.
%% @param Servers The known servers of the queue. If the current leader is known
%% ensure the leader node is at the head of the list.
-spec init([ra:server_id()]) -> state().
init(Servers) ->
    init(Servers, ?SOFT_LIMIT).

%% @doc Create the initial state for a new rabbit_fifo sessions. A state is needed
%% to interact with a rabbit_fifo queue using @module.
%% @param Servers The known servers of the queue. If the current leader is known
%% ensure the leader node is at the head of the list.
%% @param MaxPending size defining the max number of pending commands.
-spec init([ra:server_id()], non_neg_integer()) -> state().
init(Servers, SoftLimit) ->
    Timeout = application:get_env(kernel, net_ticktime, 60) + 5,
    #state{cfg = #cfg{servers = Servers,
                      soft_limit = SoftLimit,
                      timeout = Timeout * 1000}}.

%% @doc Enqueues a message.
%% @param QueueName Name of the queue.
%% @param Correlation an arbitrary erlang term used to correlate this
%% command when it has been applied.
%% @param Msg an arbitrary erlang term representing the message.
%% @param State the current {@module} state.
%% @returns
%% `{ok, State, Actions}' if the command was successfully sent
%% {@module} assigns a sequence number to every raft command it issues. The
%% SequenceNumber can be correlated to the applied sequence numbers returned
%% by the {@link handle_ra_event/2. handle_ra_event/2} function.
-spec enqueue(rabbit_amqqueue:name(), Correlation :: term(),
              Msg :: term(), State :: state()) ->
    {ok, state(), rabbit_queue_type:actions()} | {reject_publish, state()}.
enqueue(QName, Correlation, Msg,
        #state{queue_status = undefined,
               next_enqueue_seq = 1} = State0) ->
    case register_enqueuer(QName, State0) of
        {go, State} ->
            enqueue(QName, Correlation, Msg, State);
        {reject_publish, _} = Reject ->
            Reject
    end;
enqueue(_QName, _Correlation, _Msg,
        #state{queue_status = reject_publish,
               cfg = #cfg{}} = State) ->
    {reject_publish, State};
enqueue(_QName, Correlation, Msg,
        #state{slow = WasSlow,
               pending = Pending,
               queue_status = go,
               next_seq = Seq,
               next_enqueue_seq = EnqueueSeq,
               txn = Txn,
               cfg = #cfg{soft_limit = SftLmt}} = State0) ->
    ServerId = pick_server(State0),
    % by default there is no correlation id
    Cmd = rabbit_fifo:make_enqueue(self(), EnqueueSeq, Msg),
    State = case Txn of
                none ->
                    ok = ra:pipeline_command(ServerId, Cmd, Seq, low),
                    IsSlow = map_size(Pending) >= SftLmt,
                    State0#state{pending = Pending#{Seq => {Correlation, Cmd}},
                                 next_seq = Seq + 1,
                                 next_enqueue_seq = EnqueueSeq + 1,
                                 slow = IsSlow};
                _ ->
                    %% The enqueue shares the sequence with the
                    %% transactional enqueues.
                    txn_send(Correlation, Cmd,
                             State0#state{next_enqueue_seq = EnqueueSeq + 1})
            end,
    if State#state.slow andalso not WasSlow ->
           {ok, State, [{block, cluster_name(State)}]};
       true ->
           {ok, State, []}
    end.

%% @doc Enqueues a message as work of a transaction.
%% The message becomes available once the transaction is committed.
-spec enqueue_txn(rabbit_amqqueue:name(), Correlation :: term(),
                  Msg :: term(), rabbit_txn_log:txn_id(), state()) ->
    {ok, state(), rabbit_queue_type:actions()} | {reject_publish, state()}.
enqueue_txn(QName, Correlation, Msg, TxnId,
            #state{txn_supported = false} = State0) ->
    %% The check happens before the enqueue gets a sequence number.
    case txn_supported(State0) of
        {true, State} ->
            enqueue_txn(QName, Correlation, Msg, TxnId, State);
        {Reason, State} ->
            {ok, State, [{rejected, QName, Reason, [Correlation]}]}
    end;
enqueue_txn(QName, Correlation, Msg, TxnId,
            #state{queue_status = undefined,
                   next_enqueue_seq = 1} = State0) ->
    case register_enqueuer(QName, State0) of
        {go, State} ->
            enqueue_txn(QName, Correlation, Msg, TxnId, State);
        {reject_publish, _} = Reject ->
            Reject
    end;
enqueue_txn(_QName, _Correlation, _Msg, _TxnId,
            #state{queue_status = reject_publish} = State) ->
    {reject_publish, State};
enqueue_txn(_QName, Correlation, Msg, TxnId,
            #state{slow = WasSlow,
                   queue_status = go,
                   next_enqueue_seq = EnqueueSeq} = State0) ->
    Cmd = rabbit_fifo:make_tx(TxnId, rabbit_fifo:make_enqueue(self(), EnqueueSeq, Msg)),
    State = txn_send(TxnId, Correlation, Cmd,
                     State0#state{next_enqueue_seq = EnqueueSeq + 1}),
    if State#state.slow andalso not WasSlow ->
           {ok, State, [{block, cluster_name(State)}]};
       true ->
           {ok, State, []}
    end.

%% @doc Settles messages as work of a transaction. The queue applies the
%% settlement when the transaction commits. We return a `txn_settled' or
%% `txn_rejected' action with the correlation once the queue has recorded
%% the settlement.
-spec settle_txn(rabbit_amqqueue:name(), rabbit_types:ctag(), rabbit_txn_log:txn_id(),
                 Correlation :: term(),
                 rabbit_queue_type:txn_settle_op(),
                 [rabbit_fifo:msg_id()], state()) ->
    {state(), rabbit_queue_type:actions()}.
settle_txn(QName, ConsumerTag, TxnId, Correlation, Op, MsgIds,
           #state{txn_supported = false} = State0) ->
    case txn_supported(State0) of
        {true, State} ->
            settle_txn(QName, ConsumerTag, TxnId, Correlation, Op, MsgIds, State);
        {Reason, State} ->
            {State, [{txn_rejected, QName, Reason, [Correlation]}]}
    end;
settle_txn(_QName, ConsumerTag, TxnId, Correlation, Op, [_|_] = MsgIds, State) ->
    ConsumerKey = consumer_key(ConsumerTag, State),
    Settlement = case Op of
                     complete ->
                         rabbit_fifo:make_settle(ConsumerKey, MsgIds);
                     requeue ->
                         rabbit_fifo:make_return(ConsumerKey, MsgIds);
                     discard ->
                         rabbit_fifo:make_discard(ConsumerKey, MsgIds);
                     {modify, DelFailed, Undel, Anns} ->
                         rabbit_fifo:make_modify(ConsumerKey, MsgIds,
                                                 DelFailed, Undel, Anns)
                 end,
    Cmd = rabbit_fifo:make_tx(TxnId, Settlement),
    {txn_send(TxnId, Correlation, Cmd, State), []}.

%% @doc Tells the queue the outcome of a transaction. The queue applies the
%% commit or drops the pending work, and we return a `txn_discharged' action
%% once it has done so.
-spec discharge_txn(rabbit_amqqueue:name(), rabbit_txn_log:txn_id(),
                    rabbit_queue_type:txn_outcome(), state()) ->
    {state(), rabbit_queue_type:actions()}.
discharge_txn(QName, TxnId, Outcome, State) ->
    Cmd = rabbit_fifo:make_tx_discharge(TxnId, Outcome),
    {schedule_txn_retry(QName, txn_send(TxnId, undefined, Cmd, State)), []}.

schedule_txn_retry(QName, #state{txn_retry = undefined} = State) ->
    Ref = make_ref(),
    erlang:send_after(?COMMAND_RETRY_INTERVAL, self(),
                      {'$gen_cast', {queue_event, QName, {pick_server(State), {retry_txn, Ref}}}}),
    State#state{txn_retry = Ref};
schedule_txn_retry(_QName, State) ->
    State.

has_pending_discharge(#state{pending = Pending, txn = Txn}) ->
    Held = case Txn of
               {draining, _, Commands} -> queue:to_list(Commands);
               _ -> []
           end,
    lists:any(fun({_Corr, Cmd}) ->
                      case rabbit_fifo:txn_command(Cmd) of
                          {discharge, _} -> true;
                          _ -> false
                      end
              end, maps:values(Pending) ++ Held).

next_server(From, #state{cfg = #cfg{servers = [First | _] = Servers}}) ->
    case lists:dropwhile(fun(Server) -> Server =/= From end, Servers) of
        [From, Next | _] -> Next;
        _ -> First
    end.

%% @doc Detaches the pending work of a prepared XA branch from its owner,
%% so that the owner can start the next transaction. We return a
%% `txn_prepared' action once the queue has done so.
-spec prepare_txn(rabbit_amqqueue:name(), rabbit_txn_log:txn_id(), state()) ->
    {state(), rabbit_queue_type:actions()}.
prepare_txn(_QName, TxnId, State) ->
    Cmd = rabbit_fifo:make_tx_prepare(TxnId),
    {txn_send(TxnId, undefined, Cmd, State), []}.

%% A queue ignores transactional commands until it runs machine version 10,
%% which it switches to once every member supports it, for example at the
%% end of a rolling upgrade. The machine version never decreases, so we
%% only ask until the queue supports transactional commands.
txn_supported(#state{cfg = #cfg{servers = Servers,
                                timeout = Timeout}} = State) ->
    Query = {?MODULE, query_machine_version, [], [with_context]},
    case ra:leader_query(Servers, Query, Timeout) of
        {ok, {_IdxTerm, Vsn}, Leader} when Vsn >= ?TXN_MACHINE_VERSION ->
            {true, State#state{txn_supported = true,
                               leader = Leader}};
        {ok, {_IdxTerm, _Vsn}, _Leader} ->
            {txn_not_supported, State};
        {error, undef} ->
            %% The leader runs a version of this module without the query.
            {txn_not_supported, State};
        _ ->
            {down, State}
    end.

%% @doc Whether the queue holds pending work of the transaction. Ra does not
%% catch errors in consistent queries, so we only run the query on a queue
%% that supports transactional commands.
%%
%% The version comes from a leader query, which a deposed leader can answer.
%% We therefore only answer `false' from the consistent query.
-spec txn_pending(ra:server_id(), rabbit_txn_log:txn_id(), timeout()) ->
    boolean() | {error, term()}.
txn_pending(ServerId, TxnId, Timeout) ->
    case txn_query(ServerId, query_txn_pending, TxnId, Timeout) of
        {ok, Pending} ->
            Pending;
        {error, _} = Err ->
            Err
    end.

%% @doc The work that the queue holds for the transaction, see
%% txn_pending/3.
-spec txn_info(ra:server_id(), rabbit_txn_log:txn_id(), timeout()) ->
    {ok, map()} | {error, term()}.
txn_info(ServerId, TxnId, Timeout) ->
    txn_query(ServerId, query_txn_info, TxnId, Timeout).

txn_query(ServerId, Fun, TxnId, Timeout) ->
    Query = {?MODULE, query_machine_version, [], [with_context]},
    case ra:leader_query(ServerId, Query, Timeout) of
        {ok, {_IdxTerm, Vsn}, _Leader} when Vsn >= ?TXN_MACHINE_VERSION ->
            case ra:consistent_query(ServerId, {rabbit_fifo, Fun, [TxnId]}, Timeout) of
                {ok, Result, _} ->
                    {ok, Result};
                {error, _} = Err ->
                    Err;
                {timeout, _} ->
                    {error, timeout}
            end;
        {ok, {_IdxTerm, _Vsn}, _Leader} ->
            {error, txn_not_supported};
        {error, undef} ->
            {error, txn_not_supported};
        {error, _} = Err ->
            Err;
        {timeout, _} ->
            {error, timeout}
    end.

-spec query_machine_version(ra:query_ctx(), term()) -> ra_machine:version().
query_machine_version(#{machine_version := Vsn}, _MachineState) ->
    Vsn.

%% The first publish, register an enqueuer for this process.
%% TODO: we _only_ need to pre-register an enqueuer to discover if the
%% queue overflow is `reject_publish` and the queue can accept new messages
%% if the queue does not have `reject_publish` set we can skip this step
register_enqueuer(QName, #state{cfg = #cfg{servers = Servers,
                                           timeout = Timeout}} = State0) ->
    Reg = rabbit_fifo:make_register_enqueuer(self()),
    case ra:process_command(Servers, Reg, Timeout) of
        {ok, reject_publish, Leader} ->
            {reject_publish, State0#state{leader = Leader,
                                          queue_status = reject_publish}};
        {ok, ok, Leader} ->
            {go, State0#state{leader = Leader,
                              queue_status = go}};
        {error, {no_more_servers_to_try, _Errs}} ->
            %% if we are not able to process the register command
            %% it is safe to reject the message as we never attempted
            %% to send it
            {reject_publish, State0};
        {error, {shutdown, delete}} ->
            ?LOG_DEBUG("~ts: QQ ~ts tried to register enqueuer during delete shutdown",
                       [?MODULE, rabbit_misc:rs(QName)]),
            {reject_publish, State0};
        {timeout, _} ->
            {reject_publish, State0};
        Err ->
            ?LOG_DEBUG("~ts: QQ ~ts error when registering enqueuer ~p",
                       [?MODULE, rabbit_misc:rs(QName), Err]),
            exit(Err)
    end.

%% @doc Enqueues a message.
%% @param QueueName Name of the queue.
%% @param Msg an arbitrary erlang term representing the message.
%% @param State the current {@module} state.
%% @return's
%% `{ok, State, Actions}' if the command was successfully sent.
%% {@module} assigns a sequence number to every raft command it issues. The
%% SequenceNumber can be correlated to the applied sequence numbers returned
%% by the {@link handle_ra_event/2. handle_ra_event/2} function.
%%
-spec enqueue(rabbit_amqqueue:name(), Msg :: term(), State :: state()) ->
    {ok, state(), rabbit_queue_type:actions()} | {reject_publish, state()}.
enqueue(QName, Msg, State) ->
    enqueue(QName, undefined, Msg, State).

%% @doc Dequeue a message from the queue.
%%
%% This is a synchronous call. I.e. the call will block until the command
%% has been accepted by the ra process or it times out.
%%
%% @param QueueName Name of the queue.
%% @param ConsumerTag a unique tag to identify this particular consumer.
%% @param Settlement either `settled' or `unsettled'. When `settled' no
%% further settlement needs to be done.
%%
%% @param State The {@module} state.
%%
%% @returns `{ok, IdMsg, State}' or `{error | timeout, term()}'
-spec dequeue(rabbit_amqqueue:name(), rabbit_types:ctag(),
              Settlement :: settled | unsettled,
              ConsumerTimeout :: non_neg_integer() | infinity | undefined,
              state()) ->
    {ok, non_neg_integer(), term(), non_neg_integer()}
     | {empty, state()} | {error | timeout, term()}.
dequeue(QueueName, ConsumerTag, Settlement, ConsumerTimeout,
        #state{cfg = #cfg{timeout = Timeout}} = State0) ->
    ServerId = pick_server(State0),
    %% dequeue never really needs to assign a consumer key so we just use
    %% the old ConsumerId format here
    ConsumerId = consumer_id(ConsumerTag),
    Meta = case ConsumerTimeout of
               undefined -> #{};
               _ -> #{timeout => ConsumerTimeout}
           end,
    case ra:process_command(ServerId,
                            rabbit_fifo:make_checkout(ConsumerId,
                                                      {dequeue, Settlement},
                                                      Meta),
                            Timeout) of
        {ok, {dequeue, empty}, Leader} ->
            {empty, State0#state{leader = Leader}};
        {ok, {dequeue, {MsgId, {MsgHeader, Msg0}}, MsgsReady}, Leader} ->
            {Msg, Redelivered} = add_delivery_count_header(Msg0, MsgHeader),
            {ok, MsgsReady,
             {QueueName, qref(Leader), MsgId, Redelivered, Msg},
             State0#state{leader = Leader}};
        {ok, {error, _} = Err, _Leader} ->
            Err;
        Err ->
            Err
    end.

add_delivery_count_header(Msg0, #{acquired_count := AcqCount} = Header)
  when is_integer(AcqCount) ->
    Msg = case mc:is(Msg0) of
              true ->
                  Msg1 = mc:set_annotation(<<"x-acquired-count">>, AcqCount, Msg0),
                  Msg2 = case Header of
                            #{delivery_count := DelCnt} ->
                                mc:set_annotation(<<"x-delivery-count">>,
                                                  DelCnt, Msg1);
                            _ ->
                                Msg1
                        end,
                  rabbit_fifo:annotate_msg(Header, Msg2);
              false ->
                  Msg0
          end,
    Redelivered = AcqCount > 0,
    {Msg, Redelivered};
add_delivery_count_header(Msg, #{delivery_count := DC} = Header) ->
    %% there was a delivery count but no acquired count, this means the message
    %% was delivered from a quorum queue running v3 so we patch this up here
    add_delivery_count_header(Msg, Header#{acquired_count => DC});
add_delivery_count_header(Msg, _Header) ->
    {Msg, false}.

%% @doc Settle a message. Permanently removes message from the queue.
%% @param ConsumerTag the tag uniquely identifying the consumer.
%% @param MsgIds the message ids received with the {@link rabbit_fifo:delivery/0.}
%% @param State the {@module} state
%%
-spec settle(rabbit_types:ctag(), [rabbit_fifo:msg_id()], state()) ->
    {state(), list()}.
settle(ConsumerTag, [_|_] = MsgIds, #state{slow = false} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    ServerId = pick_server(State0),
    Cmd = rabbit_fifo:make_settle(ConsumerKey, MsgIds),
    {send_command(ServerId, undefined, Cmd, normal, State0), []};
settle(ConsumerTag, [_|_] = MsgIds,
       #state{unsent_commands = Unsent0} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    %% we've reached the soft limit so will stash the command to be
    %% sent once we have seen enough notifications
    Unsent = maps:update_with(ConsumerKey,
                              fun ({Settles, Returns, Discards}) ->
                                      %% MsgIds has fewer elements than Settles.
                                      %% Therefore put it on the left side of the ++ operator.
                                      %% The order in which messages are settled does not matter.
                                      {MsgIds ++ Settles, Returns, Discards}
                              end, {MsgIds, [], []}, Unsent0),
    {State0#state{unsent_commands = Unsent}, []}.

%% @doc Return a message to the queue.
%% @param ConsumerTag the tag uniquely identifying the consumer.
%% @param MsgIds the message ids to return received
%% from {@link rabbit_fifo:delivery/0.}
%% @param State the {@module} state
%% @returns
%% `{State, list()}' if the command was successfully sent.
%%
-spec return(rabbit_types:ctag(), [rabbit_fifo:msg_id()], state()) ->
    {state(), list()}.
return(ConsumerTag, [_|_] = MsgIds, #state{slow = false} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    ServerId = pick_server(State0),
    Cmd = rabbit_fifo:make_return(ConsumerKey, MsgIds),
    {send_command(ServerId, undefined, Cmd, normal, State0), []};
return(ConsumerTag, [_|_] = MsgIds,
       #state{unsent_commands = Unsent0} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    %% we've reached the soft limit so will stash the command to be
    %% sent once we have seen enough notifications
    %% MsgIds has fewer elements than Returns, so put it on the left side
    %% of the ++ operator: Returns accumulates in reverse-chronological
    %% batch order (most recent first), unreversed once in add_command/4,
    %% since rabbit_fifo relies on this list's order to redeliver and
    %% dead-letter messages in the order they were returned.
    RevMsgIds = lists:reverse(MsgIds),
    Unsent = maps:update_with(ConsumerKey,
                              fun ({Settles, Returns, Discards}) ->
                                      {Settles, RevMsgIds ++ Returns, Discards}
                              end, {[], RevMsgIds, []}, Unsent0),
    State1 = State0#state{unsent_commands = Unsent},
    {State1, []}.

%% @doc Discards a checked out message.
%% If the queue has a dead_letter_handler configured this will be called.
%% @param ConsumerTag the tag uniquely identifying the consumer.
%% @param MsgIds the message ids to discard
%% from {@link rabbit_fifo:delivery/0.}
%% @param State the {@module} state
-spec discard(rabbit_types:ctag(), [rabbit_fifo:msg_id()], state()) ->
    {state(), list()}.
discard(ConsumerTag, [_|_] = MsgIds, #state{slow = false} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    ServerId = pick_server(State0),
    Cmd = rabbit_fifo:make_discard(ConsumerKey, MsgIds),
    {send_command(ServerId, undefined, Cmd, normal, State0), []};
discard(ConsumerTag, [_|_] = MsgIds,
        #state{unsent_commands = Unsent0} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    %% we've reached the soft limit so will stash the command to be
    %% sent once we have seen enough notifications
    %% MsgIds has fewer elements than Discards, so put it on the left side
    %% of the ++ operator: Discards accumulates in reverse-chronological
    %% batch order (most recent first), unreversed once in add_command/4,
    %% since rabbit_fifo dead-letters messages in the order they were
    %% discarded (see discard_or_dead_letter/4).
    RevMsgIds = lists:reverse(MsgIds),
    Unsent = maps:update_with(ConsumerKey,
                              fun ({Settles, Returns, Discards}) ->
                                      {Settles, Returns, RevMsgIds ++ Discards}
                              end, {[], [], RevMsgIds}, Unsent0),
    {State0#state{unsent_commands = Unsent}, []}.

-spec modify(rabbit_types:ctag(), [rabbit_fifo:msg_id()],
             boolean(), boolean(), mc:annotations(), state()) ->
    {state(), list()}.
modify(ConsumerTag, [_|_] = MsgIds, DelFailed, Undel, Anns,
       #state{} = State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    %% we need to send any pending settles, discards or returns before we
    %% send the modify as this cannot be batched
    %% as it contains message specific annotations
    State1 = send_pending(ConsumerKey, State0),
    ServerId = pick_server(State1),
    Cmd = rabbit_fifo:make_modify(ConsumerKey, MsgIds, DelFailed, Undel, Anns),
    {send_command(ServerId, undefined, Cmd, normal, State1), []}.

%% @doc Register with the rabbit_fifo queue to "checkout" messages as they
%% become available.
%%
%% This is a synchronous call. I.e. the call will block until the command
%% has been accepted by the ra process or it times out.
%%
%% @param ConsumerTag a unique tag to identify this particular consumer.
%% @param NumUnsettled the maximum number of in-flight messages. Once this
%% number of messages has been received but not settled no further messages
%% will be delivered to the consumer.
%% @param CreditMode The credit mode to use for the checkout.
%%     simple_prefetch: credit is auto topped up as deliveries are settled
%%     credited: credit is only increased by sending credit to the queue
%% @param State The {@module} state.
%%
%% @returns `{ok, State}' or `{error | timeout, term()}'
-spec checkout(rabbit_types:ctag(),
               rabbit_fifo:credit_mode(),
               Meta :: rabbit_fifo:consumer_meta(),
               state()) ->
    {ok, ConsumerInfos :: map(), state()} |
    {error | timeout, term()}.
checkout(ConsumerTag, CreditMode, #{} = Meta,
         #state{consumers = CDels0} = State0)
  when is_binary(ConsumerTag) andalso
       is_tuple(CreditMode) ->
    Servers = sorted_servers(State0),
    ConsumerId = consumer_id(ConsumerTag),
    Spec = case CreditMode of
               {simple_prefetch, 0} ->
                   {auto, {simple_prefetch,
                           ?UNLIMITED_PREFETCH_COUNT}};
               _ ->
                   {auto, CreditMode}
           end,
    Cmd = rabbit_fifo:make_checkout(ConsumerId, Spec, Meta),
    %% ???
    Ack = maps:get(ack, Meta, true),

    case try_process_command(Servers, Cmd, State0) of
        {ok, {ok, Reply}, Leader} ->
            LastMsgId = case Reply of
                            #{resumed := true,
                              last_msg_id := Last} ->
                                Last;
                            #{num_checked_out := NumChecked,
                              next_msg_id := NextMsgId} ->
                                case NumChecked > 0 of
                                    true ->
                                        %% we cannot know if the pending messages
                                        %% have been delivered to the client or they
                                        %% are on their way to the current process.
                                        %% We set `undefined' to signal this uncertainty
                                        %% and will just accept the next arriving message
                                        %% irrespective of message id
                                        undefined;
                                    false ->
                                        NextMsgId - 1
                                end
                        end,
            ConsumerKey = maps:get(key, Reply, ConsumerId),
            Resuming = maps:get(resume_pending, Reply, []),
            SDels = maps:update_with(ConsumerTag,
                                     fun (C) -> C#consumer{ack = Ack} end,
                                     #consumer{key = ConsumerKey,
                                               last_msg_id = LastMsgId,
                                               ack = Ack,
                                               resuming = Resuming},
                                     CDels0),
            {ok, Reply, State0#state{leader = Leader,
                                     consumers = SDels}};
        Err ->
            Err
    end.

-spec query_single_active_consumer(state()) ->
    {ok, term()} | {error, term()} | {timeout, term()}.
query_single_active_consumer(#state{leader = undefined}) ->
    {error, leader_not_known};
query_single_active_consumer(#state{leader = Leader}) ->
    case local_query(Leader, query_single_active_consumer, ?COMMAND_TIMEOUT) of
        {ok, {_, Reply}, _} ->
            {ok, Reply};
        Err ->
            Err
    end.

%% @doc Runs a read-only query function against the state machine.
%%
%% Queries the queue's own (latest) machine module first. In a mixed-version
%% cluster the queue may still be running at an older machine version whose
%% state shape does not match the latest module, in which case the query
%% crashes with a (caught) `function_clause' and we retry against whichever
%% frozen module that version is served by, resolved on the queried server.
-spec local_query(ra:server_id(), atom()) ->
    {ok, {ra:idxterm(), term()}, ra:server_id()} |
    {error, term()} | {timeout, ra:server_id()}.
local_query(Server, QueryFun) ->
    local_query(Server, QueryFun, 5000).

-spec local_query(ra:server_id(), atom(), timeout()) ->
    {ok, {ra:idxterm(), term()}, ra:server_id()} |
    {error, term()} | {timeout, ra:server_id()}.
local_query(Server, QueryFun, Timeout) when is_atom(QueryFun) ->
    case ra:local_query(Server, fun rabbit_fifo:QueryFun/1, Timeout) of
        {error, function_clause} ->
            %% The queried server's effective machine version is older than
            %% this module, so its machine state has the shape of one of the
            %% frozen rabbit_fifo_vN modules and the pattern above did not
            %% match it. Resolve the module the state actually belongs to.
            ra:local_query(Server,
                           {?MODULE, versioned_query, [QueryFun],
                            [with_context]},
                           Timeout);
        Other ->
            Other
    end.

%% @doc Apply a query function using whichever rabbit_fifo module serves the
%% queried server's effective machine version.
%%
%% Passed to ra as an MFA rather than a closure on purpose: an MFA is
%% resolved by name on the queried server, whereas a closure carries a hash
%% of the defining module and fails to load where that module differs. That
%% difference is the norm during a rolling upgrade, which is exactly when
%% this fallback is reached.
-spec versioned_query(atom(), ra:query_ctx(), term()) -> term().
versioned_query(QueryFun, #{machine_version := Vsn}, State) ->
    Mod = rabbit_fifo:which_module(Vsn),
    Mod:QueryFun(State).

%% @doc Provide credit to the queue
%%
%% This only has an effect if the consumer uses credit mode: credited
%% @param ConsumerTag a unique tag to identify this particular consumer.
%% @param Credit the amount of credit to provide to the queue
%% @param Drain tells the queue to use up any credit that cannot be immediately
%% fulfilled. (i.e. there are not enough messages on queue to use up all the
%% provided credit).
%% @param Reply true if the queue client requests a credit_reply queue action
-spec credit(rabbit_types:ctag(),
             rabbit_queue_type:delivery_count(),
             rabbit_queue_type:credit(),
             Drain :: boolean(),
             state()) ->
    {state(), rabbit_queue_type:actions()}.
credit(ConsumerTag, DeliveryCount, Credit, Drain, State)
  when is_boolean(Drain) ->
    ConsumerKey = consumer_key(ConsumerTag, State),
    ServerId = pick_server(State),
    Cmd = rabbit_fifo:make_credit(ConsumerKey, Credit, DeliveryCount, Drain),
    {send_command(ServerId, undefined, Cmd, normal, State), []}.

%% @doc Cancels a checkout with the rabbit_fifo queue for the consumer tag
%%
%% This is a synchronous call. I.e. the call will block until the command
%% has been accepted by the ra process or it times out.
%%
%% @param ConsumerTag a unique tag to identify this particular consumer.
%% @param State The {@module} state.
%%
%% @returns `{ok, State}' or `{error | timeout, term()}'
-spec cancel_checkout(rabbit_types:ctag(), rabbit_queue_type:cancel_reason(), state()) ->
    {ok, state()} | {error | timeout, term()}.
cancel_checkout(ConsumerTag, Reason,
                #state{consumers = Consumers} = State0)
  when is_atom(Reason) ->
    case Consumers of
        #{ConsumerTag := #consumer{key = Cid}} ->
            Servers = sorted_servers(State0),
            ConsumerId = {ConsumerTag, self()},
            State1 = send_pending(Cid, State0),
            Cmd = rabbit_fifo:make_checkout(ConsumerId, Reason, #{}),
            State = State1#state{consumers = maps:remove(ConsumerTag, Consumers)},
            case try_process_command(Servers, Cmd, State) of
                {ok, _, Leader} ->
                    {ok, State#state{leader = Leader}};
                Err ->
                    Err
            end;
        _ ->
            %% TODO: when we implement the `delete' checkout spec we could
            %% fallback to that to make sure there is little chance a consumer
            %% sticks around in the machine
            {ok, State0}
    end.

%% @doc Purges all the messages from a rabbit_fifo queue and returns the number
%% of messages purged.
-spec purge(ra:server_id()) -> {ok, non_neg_integer()} | {error | timeout, term()}.
purge(Server) ->
    case ra:process_command(Server, rabbit_fifo:make_purge(), ?COMMAND_TIMEOUT) of
        {ok, {purge, Reply}, _} ->
            {ok, Reply};
        Err ->
            Err
    end.

%% @doc Retry delayed messages immediately by adding them to the return queue.
%% @param Server the Ra server id.
%% @param Mode `all' to retry all delayed messages, or a non-negative integer
%%   to retry at most that many messages (in order of scheduled ready time).
%% @returns `{ok, NumRetried}' on success.
-spec retry_delayed(ra:server_id(), all | non_neg_integer()) ->
    {ok, non_neg_integer()} | {error | timeout, term()}.
retry_delayed(Server, Mode) when Mode =:= all orelse
                                 (is_integer(Mode) andalso Mode >= 0) ->
    Cmd = rabbit_fifo:make_delayed({retry, Mode}),
    case ra:process_command(Server, Cmd, ?COMMAND_TIMEOUT) of
        {ok, {ok, Num}, _} ->
            {ok, Num};
        Err ->
            Err
    end.

%% @doc Claim the deferred messages parked under the given tokens for a
%% consumer.
%%
%% This is fire-and-forget and says nothing about link credit. The queue
%% moves the messages' keys onto the consumer and then delivers them ahead
%% of the ready backlog as the consumer's credit allows, so the caller does
%% not have to make the claim and the credit top-up atomic.
%%
%% @param ConsumerTag the tag uniquely identifying the consumer.
%% @param Tokens list of deferral tokens (from x-opt-deferral-token).
%% @param State the {@module} state
%% @returns `{state(), actions()}' - claimed messages arrive as normal deliveries.
-spec assign_deferred(rabbit_types:ctag(), [binary()], state()) ->
    {state(), rabbit_queue_type:actions()}.
assign_deferred(ConsumerTag, [_|_] = Tokens, State0) ->
    ConsumerKey = consumer_key(ConsumerTag, State0),
    ServerId = pick_server(State0),
    Cmd = rabbit_fifo:make_delayed({assign_deferred, ConsumerKey, Tokens}),
    {send_command(ServerId, undefined, Cmd, normal, State0), []};
assign_deferred(_ConsumerTag, [], State) ->
    {State, []}.

-spec pending_size(state()) -> non_neg_integer().
pending_size(#state{pending = Pend}) ->
    maps:size(Pend).

-spec num_cached_segments(state()) -> non_neg_integer().
num_cached_segments(#state{cached_segments = CachedSegments}) ->
    case CachedSegments of
        undefined ->
            0;
        {_, _, Cached} ->
            ra_flru:size(Cached)
    end.

-spec stat(ra:server_id()) ->
    {ok, non_neg_integer(), non_neg_integer()}
    | {error | timeout, term()}.
stat(Leader) ->
    %% short timeout as we don't want to spend too long if it is going to
    %% fail anyway
    stat(Leader, 250).

-spec stat(ra:server_id(), non_neg_integer()) ->
    {ok, non_neg_integer(), non_neg_integer()}
    | {error | timeout, term()}.
stat(Leader, Timeout) ->
    %% short timeout as we don't want to spend too long if it is going to
    %% fail anyway
    case local_query(Leader, query_stat, Timeout) of
        {ok, {_, {R, C}}, _} ->
            {ok, R, C};
        {error, _} = Error ->
            Error;
        {timeout, _} = Error ->
            Error
    end.

update_machine_state(Server, Conf) ->
    case ra:process_command(Server, rabbit_fifo:make_update_config(Conf), ?COMMAND_TIMEOUT) of
        {ok, ok, _} ->
            ok;
        Err ->
            Err
    end.

%% @doc Handles incoming `ra_events'. Events carry both internal "bookeeping"
%% events emitted by the `ra' leader as well as `rabbit_fifo' emitted events such
%% as message deliveries. All ra events need to be handled by {@module}
%% to ensure bookeeping, resends and flow control is correctly handled.
%%
%% If the `ra_event' contains a `rabbit_fifo' generated message it will be returned
%% for further processing.
%%
%% Example:
%%
%% ```
%%  receive
%%     {ra_event, From, Evt} ->
%%         case rabbit_fifo_client:handle_ra_event(QName, From, Evt, State0) of
%%             {ok, State, Actions} ->
%%                  handle_actions(Actions),
%%                  ...
%%         end
%%  end
%% '''
%%
%% @param QName Name of the queue.
%% @param From the {@link ra:server_id().} of the sending process.
%% @param Event the body of the `ra_event'.
%% @param State the current {@module} state.
%%
%% @returns
%% `{ok, State, Actions}' after the event has been applied to the client state.
%% `Actions' carries any deliveries, settled correlations and flow control
%% signals (such as `block', `unblock') the caller might need to handle.
%%
%% `{eol, Actions}' if the queue has been deleted.
%%
%% `{protocol_error, Type, Reason, Args}' if the event could not be handled.
-spec handle_ra_event(rabbit_amqqueue:name(), ra:server_id(),
                      ra_server_proc:ra_event_body() | {retry_txn, reference()}, state()) ->
    {ok, state(), rabbit_queue_type:actions()} |
    {eol, rabbit_queue_type:actions()} |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.
handle_ra_event(QName, Leader, {applied, Seqs},
                #state{leader = OldLeader,
                       cfg = #cfg{soft_limit = SftLmt}} = State0) ->

    {Corrs, ActionsRev, State1} = lists:foldl(fun(S, Acc) ->
                                                      seq_applied(QName, S, Acc)
                                              end,
                                              {[], [], State0#state{leader = Leader}},
                                              Seqs),

    %% if the leader has changed we need to resend any pending commands remaining
    %% after the applied processing
    State2a = if OldLeader =/= Leader ->
                    %% double check before resending as applied notifications
                    %% can arrive from old leaders in any order
                    case ra:members(Leader) of
                        {ok, _, ActualLeader}
                          when ActualLeader =/= OldLeader ->
                            %% there is a new leader
                            ?LOG_DEBUG("~ts: Detected QQ leader change (applied) "
                                       "from ~w to ~w, "
                                       "resending ~b pending commands",
                                       [?MODULE, OldLeader, ActualLeader,
                                        maps:size(State1#state.pending)]),
                            resend_all_pending(State1#state{leader = ActualLeader});
                        _ ->
                            State1
                    end;
                true ->
                    State1
             end,
    State2 = maybe_activate_txn(State2a),

    Actions0 = lists:reverse(ActionsRev),
    Actions = case Corrs of
                  [] ->
                      Actions0;
                  _ ->
                      %%TODO: consider using lists:foldr/3 above because
                      %% Corrs is returned in the wrong order here.
                      %% The wrong order does not matter much because the channel sorts the
                      %% sequence numbers before confirming to the client. But rabbit_fifo_client
                      %% is sequence numer agnostic: it handles any correlation terms.
                      [{settled, QName, Corrs} | Actions0]
              end,
    case map_size(State2#state.pending) < SftLmt of
        true when State2#state.slow == true ->
            % we have exited soft limit state
            % send any unsent commands and cancel the time as
            % TODO: really the timer should only be cancelled when the channel
            % exits flow state (which depends on the state of all queues the
            % channel is interacting with)
            % but the fact the queue has just applied suggests
            % it's ok to cancel here anyway
            State3 = State2#state{slow = false,
                                  unsent_commands = #{}},
            % build up a list of commands to issue
            Commands = maps:fold(
                         fun (Cid, {Settled, Returns, Discards}, Acc) ->
                                 add_command(Cid, settle, Settled,
                                             add_command(Cid, return, Returns,
                                                         add_command(Cid, discard,
                                                                     Discards, Acc)))
                         end, [], State2#state.unsent_commands),
            ServerId = pick_server(State3),
            %% send all the settlements and returns
            State = lists:foldl(fun (C, S0) ->
                                        send_command(ServerId, undefined, C,
                                                     normal, S0)
                                end, State3, Commands),
            {ok, State, [{unblock, cluster_name(State)} | Actions]};
        _ ->
            {ok, State2, Actions}
    end;
handle_ra_event(QName, From, {machine, Del}, State0)
      when element(1, Del) == delivery ->
    handle_delivery(QName, From, Del, State0);
handle_ra_event(_QName, _, {machine, {queue_status, Status}},
                #state{} = State) ->
    %% just set the queue status
    {ok, State#state{queue_status = Status}, []};
handle_ra_event(QName, Leader, {machine, leader_change},
                #state{leader = OldLeader,
                       pending = Pending} = State0) ->
    %% we need to update leader
    %% and resend any pending commands
    ?LOG_DEBUG("~ts: ~s Detected QQ leader change from ~w to ~w, "
               "resending ~b pending commands",
               [rabbit_misc:rs(QName), ?MODULE, OldLeader,
                Leader, maps:size(Pending)]),
    State = resend_all_pending(State0#state{leader = Leader}),
    {ok, State, []};
handle_ra_event(QName, From, {retry_txn, Ref}, #state{txn_retry = Ref} = State0) ->
    State = State0#state{txn_retry = undefined},
    %% XA recovery sessions do not receive the queue's leader-change events.
    case has_pending_discharge(State) of
        true ->
            Server = next_server(From, State),
            Retried = resend_all_pending(State#state{leader = Server}),
            {ok, schedule_txn_retry(QName, Retried), []};
        false ->
            {ok, State, []}
    end;
handle_ra_event(_QName, _From, {retry_txn, _Ref}, State) ->
    {ok, State, []};
handle_ra_event(_QName, _From, {rejected, {not_leader, undefined, _Seq}}, State) ->
    {ok, State, []};
handle_ra_event(_QName, _From, {rejected, {not_leader, Leader, _Seq}},
                #state{leader = Leader} = State) ->
    {ok, State, []};
handle_ra_event(QName, _From, {rejected, {not_leader, Leader, _Seq}},
                #state{leader = OldLeader,
                       pending = Pending} = State0) ->
    ?LOG_DEBUG("~ts: ~s Detected QQ leader change (rejection) from ~w to ~w, "
               "resending ~b pending commands",
               [rabbit_misc:rs(QName), ?MODULE, OldLeader,
                Leader, maps:size(Pending)]),
    State = resend_all_pending(State0#state{leader = Leader}),
    {ok, State, []};
handle_ra_event(QName, Leader, close_cached_segments,
                #state{cached_segments = CachedSegments} = State) ->
    {ok,
     case CachedSegments of
         undefined ->
             %% timer didn't get cancelled so just ignore this
             State;
         {_TRef, Last, Cache} ->
             case now_ms() > Last + ?CACHE_SEG_TIMEOUT of
                 true ->
                     ?LOG_DEBUG("~ts: closing_cached_segments",
                                [rabbit_misc:rs(QName)]),
                     %% its been long enough, evict all
                     _ = ra_flru:evict_all(Cache),
                     State#state{cached_segments = undefined};
                 false ->
                     %% set another timer
                     Ref = erlang:send_after(?CACHE_SEG_TIMEOUT, self(),
                                             {'$gen_cast',
                                              {queue_event, QName,
                                               {Leader, close_cached_segments}}}),
                     State#state{cached_segments = {Ref, Last, Cache}}
             end
     end, []};
handle_ra_event(_QName, _Leader, {machine,
                                  {released, _, _, _, _} = Action}, State) ->
            {ok, State, [Action]};
handle_ra_event(_QName, _Leader, {machine, eol}, State) ->
    {eol, [{unblock, cluster_name(State)}]};
handle_ra_event(_QName, _Leader, {machine, Action}, State) ->
    {ok, State, [Action]}.

-spec close(state()) -> ok.
close(#state{cached_segments = undefined}) ->
    ok;
close(#state{cached_segments = {_, _, Flru}}) ->
    _ = ra_flru:evict_all(Flru),
    ok.

%% @doc Attempts to enqueue a message using cast semantics. This provides no
%% guarantees or retries if the message fails to achieve consensus or if the
%% servers sent to happens not to be available. If the message is sent to a
%% follower it will attempt the deliver it to the leader, if known. Else it will
%% drop the messages.
%%
%% NB: only use this for non-critical enqueues where a full rabbit_fifo_client state
%% cannot be maintained.
%%
%% @param CusterId  the cluster id.
%% @param Servers the known servers in the cluster.
%% @param Msg the message to enqueue.
%%
%% @returns `ok'
-spec untracked_enqueue([ra:server_id()], term()) ->
    ok.
untracked_enqueue([ServerId | _], Msg) ->
    Cmd = rabbit_fifo:make_enqueue(undefined, undefined, Msg),
    ok = ra:pipeline_command(ServerId, Cmd),
    ok.

%% Internal

try_process_command([Server | Rem], Cmd,
                    #state{cfg = #cfg{timeout = Timeout}} = State) ->
    case ra:process_command(Server, Cmd, Timeout) of
        {ok, _, _} = Res ->
            Res;
        Err when length(Rem) =:= 0 ->
            Err;
        _ ->
            try_process_command(Rem, Cmd, State)
    end.

seq_applied(QName, {Seq, Response},
            {Corrs, Actions0, #state{} = State0}) ->
    %% sequences aren't guaranteed to be applied in order as enqueues are
    %% low priority commands and may be overtaken by others with a normal priority.
    %%
    %% if the response is 'not_enqueued' we need to still keep the pending
    %% command for a later resend
    {Actions, State} = maybe_add_action(Response, Actions0, State0),
    case maps:take(Seq, State#state.pending) of
        {{Corr, Cmd}, Pending}
          when Response =/= not_enqueued ->
            State1 = State#state{pending = Pending},
            case rabbit_fifo:txn_command(Cmd) of
                undefined when Corr =:= undefined ->
                    {Corrs, Actions, State1};
                undefined ->
                    {[Corr | Corrs], Actions, State1};
                {enqueue, _TxnId} when Corr =:= undefined ->
                    {Corrs, Actions, State1};
                {enqueue, _TxnId} ->
                    case Response of
                        {txn_rejected, Reason} ->
                            {Corrs, [{rejected, QName, Reason, [Corr]} | Actions], State1};
                        _ ->
                            {[Corr | Corrs], Actions, State1}
                    end;
                {settle, _TxnId} ->
                    case Response of
                        {txn_rejected, Reason} ->
                            {Corrs, [{txn_rejected, QName, Reason, [Corr]} | Actions], State1};
                        _ ->
                            {Corrs, [{txn_settled, QName, [Corr]} | Actions], State1}
                    end;
                {discharge, TxnId} ->
                    {Corrs1, State2} = drop_txn(TxnId, Corrs, State1),
                    {Corrs1, [{txn_discharged, QName, TxnId} | Actions], State2};
                {prepare, TxnId} ->
                    {Corrs1, State2} = drop_txn(TxnId, Corrs, State1),
                    {Corrs1, [{txn_prepared, QName, TxnId} | Actions], State2}
            end;
        _ ->
            {Corrs, Actions, State}
    end;
seq_applied(_QName, _Seq, Acc) ->
    Acc.

%% Sends a command while a transaction is open, see #state.txn.
txn_send(Corr, Cmd, #state{txn = {active, _}} = State) ->
    send_command(pick_server(State), Corr, Cmd, normal, State);
txn_send(Corr, Cmd, #state{txn = {draining, TxnId, Held}} = State) ->
    State#state{txn = {draining, TxnId, queue:in({Corr, Cmd}, Held)}}.

txn_send(TxnId, Corr, Cmd, #state{txn = none} = State) ->
    maybe_activate_txn(State#state{txn = {draining, TxnId,
                                          queue:from_list([{Corr, Cmd}])}});
txn_send(TxnId, Corr, Cmd, #state{txn = {active, _}} = State0) ->
    State = send_command(pick_server(State0), Corr, Cmd, normal, State0),
    State#state{txn = {active, TxnId}};
txn_send(TxnId, Corr, Cmd, #state{txn = {draining, _, Held}} = State) ->
    State#state{txn = {draining, TxnId, queue:in({Corr, Cmd}, Held)}}.

%% Sends the held back commands once no low priority enqueue is pending,
%% because a normal priority command can overtake a low priority one.
maybe_activate_txn(#state{txn = {draining, TxnId, Held},
                          pending = Pending} = State0) ->
    case has_pending_enqueue(maps:iterator(Pending)) of
        true ->
            State0;
        false ->
            ServerId = pick_server(State0),
            lists:foldl(fun({Corr, Cmd}, S) ->
                                send_command(ServerId, Corr, Cmd, normal, S)
                        end, State0#state{txn = {active, TxnId}},
                        queue:to_list(Held))
    end;
maybe_activate_txn(State) ->
    State.

has_pending_enqueue(Iter0) ->
    case maps:next(Iter0) of
        {_Seq, {_Corr, Cmd}, Iter} ->
            rabbit_fifo:is_enqueue(Cmd) orelse has_pending_enqueue(Iter);
        none ->
            false
    end.

%% The queue has applied the discharge. Commands of the transaction that are
%% still pending were lost, refused as `not_enqueued', or their confirmation
%% was lost. We confirm the enqueues, because the publisher waits for it.
%%
%% The enqueues stay pending, because the queue expects their sequence
%% numbers before later enqueues. Their resend creates pending work again, so
%% an abort follows them, which is sent only with the resends.
drop_txn(TxnId, Corrs0, #state{pending = Pending0,
                               next_seq = Seq,
                               txn = Txn} = State) ->
    {Pending1, Corrs, Kept} =
        maps:fold(fun(S, {Corr, Cmd}, {P, C, K}) ->
                          case rabbit_fifo:txn_command(Cmd) of
                              {enqueue, TxnId} when Corr =:= undefined ->
                                  {P, C, true};
                              {enqueue, TxnId} ->
                                  {P#{S := {undefined, Cmd}}, [Corr | C], true};
                              {settle, TxnId} ->
                                  {maps:remove(S, P), C, K};
                              _ ->
                                  {P, C, K}
                          end
                  end, {Pending0, Corrs0, false}, Pending0),
    {Pending, NextSeq} =
        case Kept of
            true ->
                Abort = rabbit_fifo:make_tx_discharge(TxnId, abort),
                {Pending1#{Seq => {undefined, Abort}}, Seq + 1};
            false ->
                {Pending1, Seq}
        end,
    Mode = case Txn of
               {active, TxnId} -> none;
               _ -> Txn
           end,
    {Corrs, State#state{pending = Pending,
                        next_seq = NextSeq,
                        txn = Mode}}.

maybe_add_action(ok, Acc, State) ->
    {Acc, State};
maybe_add_action(not_enqueued, Acc, State) ->
    {Acc, State};
maybe_add_action({txn_rejected, _Reason}, Acc, State) ->
    %% This is handled in seq_applied/3.
    {Acc, State};
maybe_add_action({multi, Actions}, Acc0, State0) ->
    lists:foldl(fun (Act, {Acc, State}) ->
                        maybe_add_action(Act, Acc, State)
                end, {Acc0, State0}, Actions);
maybe_add_action(Action, Acc, State) ->
    %% anything else is assumed to be an action
    {[Action | Acc], State}.

% resends a command with a new sequence number
resend(InTxn, OldSeq, #state{pending = Pending0, leader = Leader} = State) ->
    case maps:take(OldSeq, Pending0) of
        {{Corr, Cmd}, Pending} ->
            %% resends aren't subject to flow control here
            resend_command(Leader, Corr, Cmd, resend_priority(Cmd, InTxn),
                           State#state{pending = Pending});
        error ->
            State
    end.

resend_all_pending(#state{pending = Pend, txn = Txn} = State) ->
    Seqs = lists:sort(maps:keys(Pend)),
    %% A transaction that has been discharged can have pending
    %% commands, see `drop_txn/3'.
    InTxn = Txn =/= none orelse
            lists:any(fun({_Corr, Cmd}) ->
                              rabbit_fifo:txn_command(Cmd) =/= undefined
                      end, maps:values(Pend)),
    lists:foldl(fun(Seq, S) -> resend(InTxn, Seq, S) end, State, Seqs).

maybe_auto_ack(true, Deliver, State0) ->
    %% manual ack is enabled
    {ok, State0, [Deliver]};
maybe_auto_ack(false, {deliver, Tag, _Ack, Msgs} = Deliver, State0) ->
    %% we have to auto ack these deliveries
    MsgIds = [I || {_, _, I, _, _} <- Msgs],
    {State, Actions} = settle(Tag, MsgIds, State0),
    {ok, State, [Deliver] ++ Actions}.

handle_delivery(QName, Leader, {delivery, Tag, [{FstId, _} | _] = IdMsgs},
                #state{consumers = CDels0} = State0)
  when is_map_key(Tag, CDels0) ->
    QRef = qref(Leader),
    {LastId, _} = lists:last(IdMsgs),
    Consumer = #consumer{ack = Ack} = maps:get(Tag, CDels0),
    %% format as a deliver action
    Del = {deliver, Tag, Ack, transform_msgs(QName, QRef, IdMsgs)},
    %% TODO: remove potential default allocation
    case Consumer of
        #consumer{last_msg_id = Prev} = C
          when Prev =:= undefined orelse FstId =:= Prev+1 ->
            %% Prev =:= undefined is a special case where a checkout was done
            %% for a previously cancelled consumer that still had pending messages
            %% In this case we can't reliably know what the next expected message
            %% id should be so have to accept whatever message comes next
            Cons = update_consumer(Tag, LastId, C, CDels0),
            maybe_auto_ack(Ack, Del, State0#state{consumers = Cons});
        #consumer{last_msg_id = Prev} = C
          when FstId > Prev+1 ->
            %% there may actually be fewer missing messages returned than expected
            %% This can happen when a node the channel is on gets disconnected
            %% from the node the leader is on and then reconnected afterwards.
            %% When the node is disconnected the leader will return all checked
            %% out messages to the main queue to ensure they don't get stuck in
            %% case the node never comes back.
            case get_missing_deliveries(State0, Prev+1, FstId-1, Tag) of
                {protocol_error, _, _, _} = Err ->
                    Err;
                Missing ->
                    XDel = {deliver, Tag, Ack, transform_msgs(QName, QRef,
                                                              Missing ++ IdMsgs)},
                    Cons = update_consumer(Tag, LastId, C, CDels0),
                    maybe_auto_ack(Ack, XDel, State0#state{consumers = Cons})
            end;
        #consumer{last_msg_id = Prev,
                  resuming = Resuming} = C
          when FstId =< Prev ->
            {Resumed, IdMsgs1} = lists:partition(
                                   fun({Id, _}) -> lists:member(Id, Resuming) end,
                                   IdMsgs),
            {ok, State1, Actions1} =
                case Resumed of
                    [] ->
                        {ok, State0, []};
                    _ ->
                        ResumedIds = [Id || {Id, _} <- Resumed],
                        Cons = maps:update(
                                 Tag, C#consumer{resuming = Resuming -- ResumedIds},
                                 CDels0),
                        RDel = {deliver, Tag, Ack,
                                transform_msgs(QName, QRef, Resumed)},
                        maybe_auto_ack(Ack, RDel, State0#state{consumers = Cons})
                end,
            case lists:dropwhile(fun({Id, _}) -> Id =< Prev end, IdMsgs1) of
                [] ->
                    {ok, State1, Actions1};
                IdMsgs2 ->
                    case handle_delivery(QName, Leader, {delivery, Tag, IdMsgs2},
                                         State1) of
                        {ok, State2, Actions2} ->
                            {ok, State2, Actions1 ++ Actions2};
                        Err ->
                            Err
                    end
            end;
        C when FstId =:= 0 ->
            % the very first delivery
            Cons = update_consumer(Tag, LastId, C#consumer{last_msg_id = LastId},
                                   CDels0),
            maybe_auto_ack(Ack, Del, State0#state{consumers = Cons})
    end;
handle_delivery(_QName, _Leader, {delivery, Tag, [_ | _] = IdMsgs},
                #state{consumers = CDels0} = State0)
  when not is_map_key(Tag, CDels0) ->
    %% Note:
    %% https://github.com/rabbitmq/rabbitmq-server/issues/3729
    %% If the consumer is no longer in the deliveries map,
    %% we should return all messages.
    MsgIntIds = [Id || {Id, _} <- IdMsgs],
    {State1, Deliveries} = return(Tag, MsgIntIds, State0),
    {ok, State1, Deliveries};
handle_delivery(QName, Leader, {delivery, Tag, ReadPlan, Msgs},
                #state{cached_segments = CachedSegments} = State) ->
    {TRef, Cached0} = case CachedSegments of
                          undefined ->
                              {undefined, undefined};
                          {R, _, C} ->
                              {R, C}
                      end,
    {MsgIds, Cached1} = rabbit_fifo:exec_read(Cached0, ReadPlan, Msgs),
    %% if there are cached segments after a read and there
    %% is no current timer set, set a timer
    %% send a message to evict cache after some time
    Cached = case ra_flru:size(Cached1) > 0 of
                 true when TRef == undefined ->
                     Ref = erlang:send_after(?CACHE_SEG_TIMEOUT, self(),
                                             {'$gen_cast',
                                              {queue_event, QName,
                                               {Leader, close_cached_segments}}}),
                     {Ref, now_ms(), Cached1};
                 true ->
                     {TRef, now_ms(), Cached1};
                 false when is_reference(TRef) ->
                     %% the time is (potentially) alive and may as well be
                     %% cancelled here
                     _ = erlang:cancel_timer(TRef, [{async, true},
                                                    {info, false}]),
                     undefined;
                 false  ->
                     undefined
             end,
    handle_delivery(QName, Leader, {delivery, Tag, MsgIds},
                    State#state{cached_segments = Cached}).

transform_msgs(QName, QRef, Msgs) ->
    lists:map(
      fun({MsgId, {MsgHeader, Msg0}}) ->
              {Msg, Redelivered} = add_delivery_count_header(Msg0, MsgHeader),
              {QName, QRef, MsgId, Redelivered, Msg}
      end, Msgs).

update_consumer(Tag, LastId, Consumer, Consumers) ->
    maps:update(Tag, Consumer#consumer{last_msg_id = LastId}, Consumers).

get_missing_deliveries(State, From, To, ConsumerTag) ->
    %% find local server
    ConsumerKey = consumer_key(ConsumerTag, State),
    ?LOG_DEBUG("get_missing_deliveries for consumer '~s' from ~b to ~b",
                     [ConsumerTag, From, To]),
    Cmd = {get_checked_out, ConsumerKey, lists:seq(From, To)},
    ServerId = find_local_or_leader(State),
    case ra:aux_command(ServerId, Cmd) of
        {ok, Missing} ->
            Missing;
        {error, Error} ->
            {protocol_error, internal_error, "Cannot query missing deliveries from ~tp: ~tp",
             [ServerId, Error]};
        {timeout, _} ->
            {protocol_error, internal_error, "Cannot query missing deliveries from ~tp: timeout",
             [ServerId]}
    end.

pick_server(#state{leader = undefined,
                   cfg = #cfg{servers = [N | _]}}) ->
    %% TODO: pick random rather that first?
    N;
pick_server(#state{leader = Leader}) ->
    Leader.

% servers sorted by last known leader
sorted_servers(#state{leader = undefined,
                      cfg = #cfg{servers = Servers}}) ->
    Servers;
sorted_servers(#state{leader = Leader,
                      cfg = #cfg{servers = Servers}}) ->
    [Leader | lists:delete(Leader, Servers)].

consumer_key(ConsumerTag, #state{consumers = Consumers}) ->
    case Consumers of
        #{ConsumerTag := #consumer{key = Key}} ->
            Key;
        _ ->
            %% if no consumer found fall back to using the ConsumerId
            consumer_id(ConsumerTag)
    end.

consumer_id(ConsumerTag) when is_binary(ConsumerTag) ->
    {ConsumerTag, self()}.

send_command(Server, Correlation, Command, Priority,
             #state{pending = Pending,
                    next_seq = Seq,
                    cfg = #cfg{soft_limit = SftLmt}} = State) ->
    % ok = case rabbit_fifo:is_return(Command) of
    %          true ->
    %              %% returns are sent to the aux machine for pre-evaluation
    %              ra:cast_aux_command(Server, {Command, Seq, self()});
    %          _ ->
    %              ra:pipeline_command(Server, Command, Seq, Priority)
    %      end,
    ok = ra:pipeline_command(Server, Command, Seq, Priority),
    State#state{pending = Pending#{Seq => {Correlation, Command}},
                next_seq = Seq + 1,
                slow = map_size(Pending) >= SftLmt}.

resend_command(ServerId, Correlation, Command, Priority,
               #state{pending = Pending,
                      next_seq = Seq} = State) ->
    ok = ra:pipeline_command(ServerId, Command, Seq, Priority),
    State#state{pending = Pending#{Seq => {Correlation, Command}},
                next_seq = Seq + 1}.

%% Resends keep the priority the commands of an open transaction need,
%% see #state.txn.
resend_priority(Command, InTxn) ->
    case rabbit_fifo:txn_command(Command) of
        undefined when InTxn ->
            case rabbit_fifo:is_enqueue(Command) of
                true -> normal;
                false -> low
            end;
        undefined ->
            low;
        _ ->
            normal
    end.

add_command(_, _, [], Acc) ->
    Acc;
add_command(Cid, settle, MsgIds, Acc) ->
    [rabbit_fifo:make_settle(Cid, MsgIds) | Acc];
add_command(Cid, return, MsgIds, Acc) ->
    %% MsgIds was accumulated in reverse-chronological order; see return/3.
    [rabbit_fifo:make_return(Cid, lists:reverse(MsgIds)) | Acc];
add_command(Cid, discard, MsgIds, Acc) ->
    %% MsgIds was accumulated in reverse-chronological order; see discard/3.
    [rabbit_fifo:make_discard(Cid, lists:reverse(MsgIds)) | Acc].

find_local_or_leader(#state{leader = Leader,
                            cfg = #cfg{servers = Servers}}) ->
    case find_local(Servers) of
        undefined ->
            Leader;
        ServerId ->
            ServerId
    end.

find_local([{_, N} = ServerId | _]) when N == node() ->
    ServerId;
find_local([_ | Rem]) ->
    find_local(Rem);
find_local([]) ->
    undefined.

qref({Ref, _}) -> Ref;
qref(Ref) -> Ref.

-spec cluster_name(state()) ->
    atom().
cluster_name(#state{cfg = #cfg{servers = [{Name, _Node} | _]}}) ->
    Name.

send_pending(Cid, #state{unsent_commands = Unsent} = State0) ->
    Commands = case Unsent of
                   #{Cid := {Settled, Returns, Discards}} ->
                       add_command(Cid, settle, Settled,
                                   add_command(Cid, return, Returns,
                                               add_command(Cid, discard,
                                                           Discards, [])));
                   _ ->
                       []
               end,
    ServerId = pick_server(State0),
    %% send all the settlements, discards and returns
    State1 = lists:foldl(fun (C, S0) ->
                                 send_command(ServerId, undefined, C,
                                              normal, S0)
                         end, State0, Commands),
    State1#state{unsent_commands = maps:remove(Cid, Unsent)}.

now_ms() ->
    erlang:system_time(millisecond).
