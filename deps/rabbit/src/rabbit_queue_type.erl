%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_queue_type).

-behaviour(rabbit_registry_class).

-include("amqqueue.hrl").
-include("vhost.hrl").
-include("rabbit_queue_type.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-export([
         init/0,
         close/1,
         discover/1,
         short_alias_of/1,
         default/0,
         default_alias/0,
         fallback/0,
         inject_dqt/1,
         vhosts_with_dqt/1,
         is_enabled/1,
         is_compatible/4,
         declare/2,
         delete/4,
         is_recoverable/1,
         recover/2,
         purge/1,
         policy_changed/1,
         stat/1,
         format/2,
         remove/2,
         info/2,
         get_nodes/1,
         state_info/1,
         format_status/1,
         info_down/2,
         info_down/3,
         %% stateful client API
         new/2,
         consume/3,
         cancel/3,
         handle_down/4,
         handle_event/3,
         module/2,
         deliver/4,
         settle/5,
         credit/6,
         assign_deferred/4,
         discharge_txn/4,
         prepare_txn/3,
         txn_pending/2,
         txn_info/2,
         supports_transactions/1,
         holds_txn_work/1,
         dequeue/5,
         fold_state/3,
         is_policy_applicable/2,
         is_server_named_allowed/1,
         amqp_link_capabilities/1,
         amqp_source_capabilities/1,
         distribution_modes/1,
         arguments/1,
         arguments/2,
         notify_decorators/1,
         publish_at_most_once/2,
         can_redeliver/2,
         rebalance_module/1,
         is_replicable/1,
         stop/1,
         list_with_minimum_quorum/0,
         drain/1,
         revive/0,
         queue_vm_stats_sups/0,
         queue_vm_ets/0
         ]).

-export([
         added_to_rabbit_registry/2,
         removed_from_rabbit_registry/1,
         known_queue_type_names/0,
         known_queue_type_modules/0,
         validate_default_queue_type/1
        ]).

-type queue_name() :: rabbit_amqqueue:name().
-type queue_state() :: term().
-type reject_reason() :: maxlen | msg_property_limit | down |
                         %% The owner holds a different pending transaction.
                         txn_conflict |
                         %% A transactional settlement of messages that are
                         %% not checked out to the consumer.
                         not_checked_out |
                         %% The queue does not run a version that applies
                         %% transactional commands yet.
                         txn_not_supported.
%% sequence number typically
-type correlation() :: term().
-type arguments() :: queue_arguments | consumer_arguments.
-type queue_type() ::  module().
%% The default distribution-mode must be listed first.
-type distribution_modes() :: [distribution_mode(), ...].

-define(STATE, ?MODULE).

-define(DOWN_KEYS, [name, durable, auto_delete, arguments, pid, type, state]).

-type credit_reply_action() :: #credit_reply{} |
                               %% old 6-tuple format for backward compatibility
                               {credit_reply, rabbit_types:ctag(), delivery_count(), credit(),
                                Available :: non_neg_integer(), Drain :: boolean()}.

%% anything that the host process needs to do on behalf of the queue type session
-type action() ::
    %% indicate to the queue type module that a message has been delivered
    %% fully to the queue
    {settled, queue_name(), [correlation()]} |
    {rejected, queue_name(), reject_reason(), [correlation()]} |
    {queue_deleted, queue_name()} |
    {deliver, rabbit_types:ctag(), boolean(), [rabbit_amqqueue:qmsg()]} |
    {block | unblock, QueueName :: term()} |
    %% The queue recorded transactional settlements.
    {txn_settled, queue_name(), [correlation()]} |
    {txn_rejected, queue_name(), reject_reason(), [correlation()]} |
    %% The queue applied the outcome of a transaction.
    {txn_discharged, queue_name(), rabbit_txn_log:txn_id()} |
    %% The queue detached the work of a prepared XA branch from its owner.
    {txn_prepared, queue_name(), rabbit_txn_log:txn_id()} |
    {txn_prepare_failed, queue_name(), rabbit_txn_log:txn_id()} |
    credit_reply_action().

-type actions() :: [action()].

-type event() ::
    {down, pid(), Info :: term()} |
    term().

-record(ctx, {module :: module(),
              state :: queue_state()}).

-record(?STATE, {ctxs = #{} :: #{queue_name() => #ctx{}}
                }).

-opaque state() :: #?STATE{}.

-type consume_mode() :: {simple_prefetch, Prefetch :: non_neg_integer()} |
                        {credited, Initial :: delivery_count()}.
-type consume_spec() :: #{no_ack := boolean(),
                          channel_pid := pid(),
                          limiter_pid => pid() | none,
                          limiter_active => boolean(),
                          mode := consume_mode(),
                          consumer_tag := rabbit_types:ctag(),
                          exclusive_consume => boolean(),
                          args := rabbit_framing:amqp_table(),
                          filter => rabbit_amqp_filter:expression(),
                          ok_msg := term(),
                          acting_user := rabbit_types:username(),
                          timeout => non_neg_integer(),
                          distribution_mode => distribution_mode(),
                          %% Quorum queues only.
                          resume => #{id := binary(),
                                      timeout := non_neg_integer()},
                          recover => map()}.
-type consume_info() :: #{resumable := boolean(),
                          atom() => term()}.
-type cancel_reason() :: cancel | remove | detach.
-type cancel_spec() :: #{consumer_tag := rabbit_types:ctag(),
                         reason => cancel_reason(),
                         ok_msg => term(),
                         user := rabbit_types:username()}.

-type delivery_options() :: #{correlation => correlation(),
                              report_deleted_queues => boolean(),
                              %% Only passed to queue types that support
                              %% transactions, see supports_transactions/1.
                              txn_id => rabbit_txn_log:txn_id(),
                              atom() => term()}.

-type settle_op() :: complete |
                     requeue |
                     discard |
                     {modify,
                      DeliveryFailed :: boolean(),
                      UndeliverableHere :: boolean(),
                      Annotations :: mc:annotations()} |
                     %% Only passed to queue types that support transactions.
                     %% The queue type returns txn_settled or txn_rejected
                     %% with the correlation.
                     {txn, rabbit_txn_log:txn_id(), correlation(), txn_settle_op()}.

-type txn_settle_op() :: complete |
                         requeue |
                         discard |
                         {modify, boolean(), boolean(), mc:annotations()}.

-type txn_outcome() :: commit | abort.

-export_type([state/0,
              consume_mode/0,
              consume_spec/0,
              cancel_reason/0,
              cancel_spec/0,
              delivery_options/0,
              credit_reply_action/0,
              action/0,
              actions/0,
              reject_reason/0,
              settle_op/0,
              txn_settle_op/0,
              queue_type/0,
              credit/0,
              correlation/0,
              delivery_count/0,
              txn_outcome/0]).

-callback is_enabled() -> boolean().

-callback is_compatible(Durable :: boolean(),
                        Exclusive :: boolean(),
                        AutoDelete :: boolean()) ->
    boolean().

-callback declare(amqqueue:amqqueue(), node()) ->
    {'new' | 'existing' | 'owner_died', amqqueue:amqqueue()} |
    {'absent', amqqueue:amqqueue(), rabbit_amqqueue:absent_reason()} |
    {'protocol_error', Type :: atom(), Reason :: string(), Args :: term()} |
    {'error', Err :: term() }.

-callback delete(amqqueue:amqqueue(),
                 boolean(),
                 boolean(),
                 rabbit_types:username()) ->
    rabbit_types:ok(non_neg_integer()) |
    rabbit_types:error(in_use | not_empty) |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.

%% checks if the queue should be recovered
-callback is_recoverable(amqqueue:amqqueue()) ->
    boolean().

-callback recover(rabbit_types:vhost(), [amqqueue:amqqueue()]) ->
    {Recovered :: [amqqueue:amqqueue()],
     Failed :: [amqqueue:amqqueue()]}.

-callback purge(amqqueue:amqqueue()) ->
    {ok, non_neg_integer()} | {error, term()}.

-callback policy_changed(amqqueue:amqqueue()) -> ok.

%% intitialise and return a queue type specific session context
-callback init(amqqueue:amqqueue()) ->
    {ok, queue_state()} | {error, Reason :: term()}.

-callback close(queue_state()) -> ok.

-callback consume(amqqueue:amqqueue(),
                  consume_spec(),
                  queue_state()) ->
    {ok, queue_state()} |
    %% Only when the spec asks for a resumable consumer.
    {ok, queue_state(), consume_info()} |
    {error, Type :: atom(), Format :: string(), FormatArgs :: [term()]}.

-callback cancel(amqqueue:amqqueue(),
                 cancel_spec(),
                 queue_state()) ->
    {ok, queue_state()} | {error, term()}.

%% any async events returned from the queue system should be processed through
%% this
-callback handle_event(queue_name(),
                       Event :: event(),
                       queue_state()) ->
    {ok, queue_state(), actions()} | {error, term()} | {eol, actions()} |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.

-callback supports_stateful_delivery() -> boolean().

-callback deliver([{amqqueue:target(), queue_state()}],
                  Message :: mc:state(),
                  Options :: delivery_options()) ->
    {[{amqqueue:target(), queue_state()}], actions()}.

-callback settle(queue_name(), settle_op(), rabbit_types:ctag(),
                 [non_neg_integer()], queue_state()) ->
    {queue_state(), actions()} |
    {'protocol_error', Type :: atom(), Reason :: string(), Args :: term()}.

-callback credit(queue_name(), rabbit_types:ctag(), delivery_count(), credit(),
                 Drain :: boolean(), queue_state()) ->
    {queue_state(), actions()}.

-optional_callbacks([assign_deferred/4,
                     discharge_txn/4,
                     prepare_txn/3,
                     txn_pending/2,
                     txn_info/2,
                     holds_txn_work/1]).

-type txn_info() :: #{held := boolean(),
                      %% whether the queue detached the work of a prepared
                      %% XA branch from its owner
                      prepared => boolean(),
                      enqueues => non_neg_integer(),
                      enqueue_bytes => non_neg_integer(),
                      settlements => non_neg_integer()}.

%% The work that the queue holds for the transaction: the pending posts and
%% the messages with a pending settlement. Must be a consistent read.
-callback txn_info(amqqueue:amqqueue(), rabbit_txn_log:txn_id()) ->
    {ok, txn_info()} | {error, term()}.

%% Whether a queue of a type that supports transactions holds the work of a
%% transaction until it is discharged. Without the callback, it does.
-callback holds_txn_work(amqqueue:amqqueue() | amqqueue:target()) -> boolean().

%% Detaches the pending work of a prepared XA branch from the session that
%% owns it. The queue type returns a txn_prepared action once the queue has
%% done so. For a transaction the queue holds nothing for, it is a no-op that
%% still results in txn_prepared.
-callback prepare_txn(queue_name(), rabbit_txn_log:txn_id(), queue_state()) ->
    {queue_state(), actions()}.

%% Applies the outcome of a transaction to the work the queue holds for it.
%% Asynchronous: the queue type returns a txn_discharged action once the queue
%% has applied it. For a transaction the queue holds nothing for, the outcome
%% is a no-op that still results in txn_discharged.
-callback discharge_txn(queue_name(), rabbit_txn_log:txn_id(),
                        txn_outcome(), queue_state()) ->
    {queue_state(), actions()}.

%% Whether the queue still holds pending work of the transaction.
%% Must be a consistent read.
-callback txn_pending(amqqueue:amqqueue(), rabbit_txn_log:txn_id()) ->
    boolean() | {error, term()}.

%% Claim, for a consumer, the messages that were deferred (via
%% x-opt-deferral-token) under the given tokens. Only supported by quorum
%% queues. The call is fire-and-forget and says nothing about link credit:
%% claimed messages arrive as normal deliveries, ahead of the ready backlog,
%% as the consumer's credit allows.
-callback assign_deferred(queue_name(), rabbit_types:ctag(), Tokens :: [binary()],
                          queue_state()) ->
    {queue_state(), actions()}.

-callback dequeue(amqqueue:amqqueue(), NoAck :: boolean(), LimiterPid :: pid(),
                  rabbit_types:ctag(),
                  Timeout :: non_neg_integer() | infinity | undefined,
                  queue_state()) ->
    {ok, Count :: non_neg_integer(), rabbit_amqqueue:qmsg(), queue_state()} |
    {empty, queue_state()} |
    {error, term()} |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.

%% return a map of state summary information
-callback state_info(queue_state()) ->
    #{atom() := term()}.

%% general queue info
-callback info(amqqueue:amqqueue(), all_keys | rabbit_types:info_keys()) ->
    rabbit_types:infos().

-callback stat(amqqueue:amqqueue()) ->
    {'ok', non_neg_integer(), non_neg_integer()}.

-callback format(amqqueue:amqqueue(), Context :: map()) ->
    [{atom(), term()}].

-callback capabilities() ->
    #{unsupported_policies := [binary()],
      queue_arguments := [binary()],
      consumer_arguments := [binary()],
      %% will be advertised in the offered-capabilities field of the AMQP attach frame
      amqp_link_capabilities => [binary()],
      %% wll be advertised in the capabilities field of the AMQP source
      amqp_source_capabilities => [binary()],
      server_named := boolean(),
      rebalance_module := module() | undefined,
      can_redeliver := boolean(),
      is_replicable := boolean(),
      distribution_modes := distribution_modes(),
      %% whether the queue type supports AMQP 1.0 transactions
      transactions => boolean()
     }.

-callback notify_decorators(amqqueue:amqqueue()) ->
    ok.

-callback policy_apply_to_name() -> binary().

%% -callback on_node_up(node()) -> ok.

%% -callback on_node_down(node()) -> ok.

-callback stop(rabbit_types:vhost()) -> ok.

-callback list_with_minimum_quorum() -> [amqqueue:amqqueue()].

-callback drain([node()]) -> ok.

-callback revive() -> ok.

%% used by rabbit_vm to emit queue process
%% (currently memory and binary) stats
-callback queue_vm_stats_sups() -> {StatsKeys :: [atom()], SupsNames:: [[atom()]]}.

-callback queue_vm_ets() -> {StatsKeys :: [atom()], ETSNames:: [[atom()]]}.

-spec discover(binary() | atom()) -> queue_type().
discover(<<"undefined">>) ->
    fallback();
discover(<<>>) ->
    fallback();
discover(undefined) ->
    fallback();
discover(TypeDescriptor) ->
    case rabbit_registry:lookup_type_module(queue, TypeDescriptor) of
        {ok, TypeModule} ->
            TypeModule;
        {error, not_found} ->
            rabbit_misc:protocol_error(
              precondition_failed, "unknown queue type '~ts'",
              [rabbit_data_coercion:to_binary(TypeDescriptor)])
    end.

-spec short_alias_of(TypeDescriptor) -> Ret when
      TypeDescriptor :: {utf8, binary()} | atom() | binary(),
      Ret :: binary() | undefined.
%% AMQP 1.0 management client
short_alias_of({utf8, TypeName}) ->
    short_alias_of(TypeName);
short_alias_of(TypeDescriptor) ->
    case rabbit_registry:lookup_type_name(queue, TypeDescriptor) of
        {ok, TypeName} -> TypeName;
        _ -> undefined
    end.

%% If the client does not specify the type, the virtual host does not have any
%% metadata default, and rabbit.default_queue_type is not set in the application env,
%% use this type as the last resort.
-spec fallback() -> queue_type().
fallback() ->
    rabbit_classic_queue.

-spec default() -> queue_type().
default() ->
    V = rabbit_misc:get_env(rabbit,
                            default_queue_type,
                            fallback()),
    rabbit_data_coercion:to_atom(V).

-spec default_alias() -> binary().
default_alias() ->
    short_alias_of(default()).

%% is a specific queue type implementation enabled
-spec is_enabled(module()) -> boolean().
is_enabled(Type) when is_atom(Type) ->
    Type:is_enabled().

-spec is_compatible(module(), boolean(), boolean(), boolean()) ->
    boolean().
is_compatible(Type, Durable, Exclusive, AutoDelete) ->
    Type:is_compatible(Durable, Exclusive, AutoDelete).

-spec declare(amqqueue:amqqueue(), node() | {'ignore_location', node()}) ->
    {'new' | 'existing' | 'owner_died', amqqueue:amqqueue()} |
    {'absent', amqqueue:amqqueue(), rabbit_amqqueue:absent_reason()} |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()} |
    {'error', Type :: atom(), Reason :: string(), Args :: term()} |
    {'error', Err :: term() }.
declare(Q0, Node) ->
    Q = rabbit_queue_decorator:set(rabbit_policy:set(Q0)),
    Mod = amqqueue:get_type(Q),
    case check_queue_limits(Q) of
        ok ->
            Mod:declare(Q, Node);
        Error ->
            Error
    end.

-spec delete(amqqueue:amqqueue(), boolean(),
             boolean(), rabbit_types:username()) ->
    rabbit_types:ok(non_neg_integer()) |
    rabbit_types:error(in_use | not_empty) |
    rabbit_types:error(timeout) |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.
delete(Q, IfUnused, IfEmpty, ActingUser) ->
    Mod = amqqueue:get_type(Q),
    Mod:delete(Q, IfUnused, IfEmpty, ActingUser).

-spec purge(amqqueue:amqqueue()) ->
    {'ok', non_neg_integer()} | {error, term()}.
purge(Q) ->
    Mod = amqqueue:get_type(Q),
    Mod:purge(Q).

-spec policy_changed(amqqueue:amqqueue()) -> 'ok'.
policy_changed(Q) ->
    Mod = amqqueue:get_type(Q),
    Mod:policy_changed(Q).

-spec stat(amqqueue:amqqueue()) ->
    {'ok', non_neg_integer(), non_neg_integer()}.
stat(Q) ->
    Mod = amqqueue:get_type(Q),
    Mod:stat(Q).

-spec format(amqqueue:amqqueue(), map()) ->
    [{atom(), term()}].
format(Q, Context) ->
    Mod = amqqueue:get_type(Q),
    Mod:format(Q, Context).

-spec remove(queue_name(), state()) -> state().
remove(QRef, #?STATE{ctxs = Ctxs0} = State) ->
    case maps:take(QRef, Ctxs0) of
        error ->
            State;
        {#ctx{module = Mod,
              state = S}, Ctxs} ->
            ok = Mod:close(S),
            State#?STATE{ctxs = Ctxs}
    end.

-spec info(amqqueue:amqqueue(), all_keys | rabbit_types:info_keys()) ->
    rabbit_types:infos().
info(Q, Items) when ?amqqueue_state_is(Q, crashed) ->
    info_down(Q, Items, crashed);
info(Q, Items) when ?amqqueue_state_is(Q, stopped) ->
    info_down(Q, Items, stopped);
info(Q, Items) ->
    Mod = amqqueue:get_type(Q),
    Mod:info(Q, Items).

-spec get_nodes(amqqueue:amqqueue_v2()) -> [node()].
get_nodes(Q) ->
    case info(Q, [members]) of
        [{members, Nodes}] ->
            Nodes;
        [] ->
            []
    end.

fold_state(Fun, Acc, #?STATE{ctxs = Ctxs}) ->
    maps:fold(Fun, Acc, Ctxs).

state_info(#ctx{state = S,
                module = Mod}) ->
    Mod:state_info(S);
state_info(_) ->
    #{}.

-spec format_status(state()) -> map().
format_status(#?STATE{ctxs = Ctxs}) ->
    #{num_queue_clients => maps:size(Ctxs)}.

down_keys() -> ?DOWN_KEYS.

info_down(Q, DownReason) ->
    info_down(Q, down_keys(), DownReason).

info_down(Q, all_keys, DownReason) ->
    info_down(Q, down_keys(), DownReason);
info_down(Q, Items, DownReason) ->
    [{Item, i_down(Item, Q, DownReason)} || Item <- Items].

i_down(name,               Q, _) -> amqqueue:get_name(Q);
i_down(durable,            Q, _) -> amqqueue:is_durable(Q);
i_down(auto_delete,        Q, _) -> amqqueue:is_auto_delete(Q);
i_down(arguments,          Q, _) -> amqqueue:get_arguments(Q);
i_down(pid,                Q, _) -> amqqueue:get_pid(Q);
i_down(type,               Q, _) -> amqqueue:get_type(Q);
i_down(state, _Q, DownReason)    -> DownReason;
i_down(_K, _Q, _DownReason) -> ''.

is_policy_applicable(Q, Policy) ->
    Mod = amqqueue:get_type(Q),
    Capabilities = Mod:capabilities(),
    NotApplicable = maps:get(unsupported_policies, Capabilities, []),
    lists:all(fun({P, _}) ->
                      not lists:member(P, NotApplicable)
              end, Policy).

-spec is_server_named_allowed(queue_type()) -> boolean().
is_server_named_allowed(Type) ->
    Capabilities = Type:capabilities(),
    maps:get(server_named, Capabilities, false).

-spec amqp_link_capabilities(queue_type()) ->
    [binary()].
amqp_link_capabilities(Type) ->
    Capabilities = Type:capabilities(),
    maps:get(?FUNCTION_NAME, Capabilities, []).

-spec amqp_source_capabilities(queue_type()) ->
    [binary()].
amqp_source_capabilities(Type) ->
    Capabilities = Type:capabilities(),
    maps:get(?FUNCTION_NAME, Capabilities, []).

-spec distribution_modes(queue_type()) ->
    distribution_modes().
distribution_modes(Type) ->
    maps:get(?FUNCTION_NAME, Type:capabilities()).

-spec arguments(arguments()) -> [binary()].
arguments(ArgumentType) ->
    Args0 = lists:map(fun(T) ->
                              maps:get(ArgumentType, T:capabilities(), [])
                      end, known_queue_type_modules()),
    Args = lists:flatten(Args0),
    lists:usort(Args).

-spec arguments(arguments(), queue_type()) -> [binary()].
arguments(ArgumentType, QueueType) ->
    Capabilities = QueueType:capabilities(),
    maps:get(ArgumentType, Capabilities, []).

notify_decorators(Q) ->
    Mod = amqqueue:get_type(Q),
    Mod:notify_decorators(Q).

-spec init() -> state().
init() ->
    #?STATE{}.

-spec close(state()) -> ok.
close(#?STATE{ctxs = Contexts}) ->
    maps:foreach(fun (_, #ctx{module = Mod,
                              state = S}) ->
                         ok = Mod:close(S)
                 end, Contexts).

-spec new(amqqueue:amqqueue(), state()) -> state().
new(Q, State) when ?is_amqqueue(Q) ->
    Ctx = get_ctx(Q, State),
    set_ctx(Q, Ctx, State).

-spec consume(amqqueue:amqqueue(), consume_spec(), state()) ->
    {ok, state()} |
    {ok, state(), consume_info()} |
    {error, Type :: atom(), Format :: string(), FormatArgs :: [term()]}.
consume(Q, Spec0, State) ->
    #ctx{state = CtxState0} = Ctx = get_ctx(Q, State),
    Mod = amqqueue:get_type(Q),
    Timeout0 = get_consumer_timeout(Spec0, Q),
    Timeout = table_lookup(maps:get(args, Spec0, []),
                           <<"x-consumer-timeout">>, Timeout0),
    Spec = Spec0#{timeout => Timeout},
    case Mod:consume(Q, Spec, CtxState0) of
        {ok, CtxState} ->
            {ok, set_ctx(Q, Ctx#ctx{state = CtxState}, State)};
        {ok, CtxState, Info} ->
            {ok, set_ctx(Q, Ctx#ctx{state = CtxState}, State), Info};
        {error, _Type, _Fmt, _FmtArgs} = Err->
            Err
    end.

-spec cancel(amqqueue:amqqueue(),
             cancel_spec(),
             state()) ->
    {ok, state()} | {error, term()}.
cancel(Q, Spec, Ctxs) ->
    #ctx{state = State0} = Ctx = get_ctx(Q, Ctxs),
    Mod = amqqueue:get_type(Q),
    case Mod:cancel(Q, Spec, State0) of
        {ok, State} ->
            {ok, set_ctx(Q, Ctx#ctx{state = State}, Ctxs)};
        Err ->
            Err
    end.

-spec is_recoverable(amqqueue:amqqueue()) ->
    boolean().
is_recoverable(Q) ->
    Mod = amqqueue:get_type(Q),
    Mod:is_recoverable(Q).

-spec recover(rabbit_types:vhost(), [amqqueue:amqqueue()]) ->
    {Recovered :: [amqqueue:amqqueue()],
     Failed :: [amqqueue:amqqueue()]}.
recover(VHost, Qs) ->
    ByType0 = maps:from_keys(known_queue_type_modules(), []),
    ByType = lists:foldl(
               fun (Q, Acc) ->
                       T = amqqueue:get_type(Q),
                       maps:update_with(T, fun (X) ->
                                                   [Q | X]
                                           end, [Q], Acc)
               end, ByType0, Qs),
    maps:fold(fun(Mod, Queues, {R0, F0}) ->
                      {Time, {R, F}} = timer:tc(Mod, recover, [VHost, Queues],
                                                millisecond),
                      ?LOG_INFO("Recovering ~b queues of type ~ts took ~bms",
                                [length(Queues), Mod, Time]),
                      {R0 ++ R, F0 ++ F}
              end, {[], []}, ByType).

-spec handle_down(pid(), queue_name(), term(), state()) ->
    {ok, state(), actions()} | {eol, state(), queue_name()} | {error, term()}.
handle_down(Pid, QName, Info, State0) ->
    case handle_event(QName, {down, Pid, Info}, State0) of
        {ok, State, Actions} ->
            {ok, State, Actions};
        {eol, []} ->
            {eol, State0, QName};
        Err ->
            Err
    end.

%% messages sent from queues
-spec handle_event(queue_name(), term(), state()) ->
    {ok, state(), actions()} | {eol, actions()} | {error, term()} |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.
handle_event(QRef, Evt, Ctxs) ->
    %% We are defensive here and do not want to crash because
    %% 1. Events can arrive after a queue state has been cleared up, and
    %% 2. Direct Reply-to responder might send to a non-existing queue name
    %%    by using correctly encoded channel/session pid but wrong key.
    case get_ctx(QRef, Ctxs, undefined) of
        #ctx{module = Mod,
             state = State0} = Ctx  ->
            case Mod:handle_event(QRef, Evt, State0) of
                {ok, State, Actions} ->
                    {ok, set_ctx(QRef, Ctx#ctx{state = State}, Ctxs), Actions};
                Other ->
                    Other
            end;
        undefined ->
            {ok, Ctxs, []}
    end.

-spec module(queue_name(), state()) ->
    {ok, module()} | {error, not_found}.
module(QRef, State) ->
    %% events can arrive after a queue state has been cleared up
    %% so need to be defensive here
    case get_ctx(QRef, State, undefined) of
        #ctx{module = Mod} ->
            {ok, Mod};
        undefined ->
            {error, not_found}
    end.

%% convenience function for throwaway publishes
-spec publish_at_most_once(rabbit_types:exchange() |
                           rabbit_exchange:name(),
                           mc:state()) ->
    ok | {error, not_found}.
publish_at_most_once(#resource{} = XName, Msg) ->
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            publish_at_most_once(X, Msg);
        Err ->
            Err
    end;
publish_at_most_once(X, Msg)
  when element(1, X) == exchange -> % hacky but good enough
    QNames = rabbit_exchange:route(X, Msg, #{return_binding_keys => true}),
    Qs = rabbit_db_queue:get_targets(QNames),
    _ = deliver(Qs, Msg, #{}, stateless),
    ok.

-spec deliver([amqqueue:target() |
               {amqqueue:target(), rabbit_exchange:route_infos()}],
              Message :: mc:state(),
              delivery_options(),
              stateless | state()) ->
    {ok, state(), actions()} | {error, Reason :: term()}.
deliver(Qs, Message, Options, State) ->
    try
        deliver0(Qs, Message, Options, State)
    catch
        %% A queue was deleted before it could be delivered to.
        %% See rabbitmq/rabbitmq-server#17645 for one such example.
        %%
        %% Only `get_ctx_with/3' raises this, before `deliver0/4' calls any
        %% queue type's `deliver/3', so the retry cannot duplicate a delivery.
        exit:{target_queue_not_found, QName} ->
            case deliver(without_queue(QName, Qs), Message, Options, State) of
                {ok, State1, Actions} ->
                    {ok, State1, deleted_queue_actions(QName, Options) ++ Actions};
                Err ->
                    Err
            end;
        exit:Reason ->
            {error, Reason}
    end.

without_queue(QName, Qs) ->
    lists:filter(fun(Elem) ->
                         {Q, _BKeys} = queue_binding_keys(Elem),
                         amqqueue:get_name(Q) =/= QName
                 end, Qs).

deleted_queue_actions(QName, #{report_deleted_queues := true}) ->
    [{queue_deleted, QName}];
deleted_queue_actions(QName, #{correlation := Corr}) ->
    [{settled, QName, [Corr]}];
deleted_queue_actions(_QName, _Options) ->
    [].

deliver0(Qs, Message0, Options, stateless) ->
    ByTypeAndBindingKeys =
    lists:foldl(fun(Elem, Acc) ->
                        {Q, BKeys} = queue_binding_keys(Elem),
                        Mod = amqqueue:get_type(Q),
                        maps:update_with(
                          {Mod, BKeys}, fun(A) ->
                                                [{Q, stateless} | A]
                                        end, [{Q, stateless}], Acc)
                end, #{}, Qs),
    maps:foreach(fun({Mod, BKeys}, QSs) ->
                         Message = add_binding_keys(Message0, BKeys),
                         _ = Mod:deliver(QSs, Message, type_delivery_options(Mod, Options))
                 end, ByTypeAndBindingKeys),
    {ok, stateless, []};
deliver0(Qs, Message0, Options, #?STATE{} = State0) ->
    %% TODO: optimise single queue case?
    %% sort by queue type - then dispatch each group
    ByTypeAndBindingKeys =
    lists:foldl(
      fun (Elem, Acc) ->
              {Q, BKeys} = queue_binding_keys(Elem),
              Mod = amqqueue:get_type(Q),
              QState = case Mod:supports_stateful_delivery() of
                           true ->
                               #ctx{state = S} = get_ctx(Q, State0),
                               S;
                           false ->
                               stateless
                       end,
              maps:update_with(
                {Mod, BKeys}, fun (A) ->
                                      [{Q, QState} | A]
                              end, [{Q, QState}], Acc)
      end, #{}, Qs),
    %%% dispatch each group to queue type interface?
    {Xs, Actions} = maps:fold(
                      fun({Mod, BKeys}, QSs, {X0, A0}) ->
                              Message = add_binding_keys(Message0, BKeys),
                              {X, A} = Mod:deliver(QSs, Message,
                                                   type_delivery_options(Mod, Options)),
                              {X0 ++ X, A0 ++ A}
                      end, {[], []}, ByTypeAndBindingKeys),
    State = lists:foldl(
              fun({Q, S}, Acc) ->
                      Ctx = get_ctx_with(Q, Acc, S),
                      set_ctx(qref(Q), Ctx#ctx{state = S}, Acc)
              end, State0, Xs),
    {ok, State, Actions}.

%% A queue type that does not support transactions gets a transactional
%% message as a plain delivery.
type_delivery_options(Mod, #{txn_id := _} = Options) ->
    case supports_transactions(Mod) of
        true -> Options;
        false -> maps:remove(txn_id, Options)
    end;
type_delivery_options(_Mod, Options) ->
    Options.

queue_binding_keys({Q, #{binding_keys := BindingKeys}})
  when is_map(BindingKeys) ->
    {Q, BindingKeys};
queue_binding_keys({Q, RouteInfos})
  when is_map(RouteInfos) ->
    {Q, #{}};
queue_binding_keys(Q) ->
    {Q, #{}}.

add_binding_keys(Message, BindingKeys)
  when map_size(BindingKeys) =:= 0 ->
    Message;
add_binding_keys(Message, BindingKeys) ->
    mc:set_annotation(binding_keys, maps:keys(BindingKeys), Message).

-spec settle(queue_name(), settle_op(), rabbit_types:ctag(),
             [non_neg_integer()], state()) ->
          {ok, state(), actions()} |
          {'protocol_error', Type :: atom(), Reason :: string(), Args :: term()}.
settle(#resource{kind = queue} = QRef, Op, CTag, MsgIds, Ctxs) ->
    case get_ctx(QRef, Ctxs, undefined) of
        undefined ->
            %% if we receive a settlement and there is no queue state it means
            %% the queue was deleted with active consumers
            {ok, Ctxs, []};
        #ctx{state = State0,
             module = Mod} = Ctx ->
            case Mod:settle(QRef, Op, CTag, MsgIds, State0) of
                {State, Actions} ->
                    {ok, set_ctx(QRef, Ctx#ctx{state = State}, Ctxs), Actions};
                Err ->
                    Err
            end
    end.

-spec credit(queue_name(), rabbit_types:ctag(), delivery_count(),
             credit(), boolean(), state()) ->
    {ok, state(), actions()}.
credit(QName, CTag, DeliveryCount, Credit, Drain, Ctxs) ->
    #ctx{state = State0,
         module = Mod} = Ctx = get_ctx(QName, Ctxs),
    {State, Actions} = Mod:credit(QName, CTag, DeliveryCount, Credit,
                                  Drain, State0),
    {ok, set_ctx(QName, Ctx#ctx{state = State}, Ctxs), Actions}.

-spec assign_deferred(queue_name(), rabbit_types:ctag(), [binary()], state()) ->
    {ok, state(), actions()}.
assign_deferred(QName, CTag, Tokens, Ctxs) ->
    case get_ctx(QName, Ctxs, undefined) of
        undefined ->
            {ok, Ctxs, []};
        #ctx{state = State0, module = Mod} = Ctx ->
            case erlang:function_exported(Mod, assign_deferred, 4) of
                true ->
                    {State, Actions} = Mod:assign_deferred(QName, CTag, Tokens, State0),
                    {ok, set_ctx(QName, Ctx#ctx{state = State}, Ctxs), Actions};
                false ->
                    {ok, Ctxs, []}
            end
    end.

-spec discharge_txn(queue_name(), rabbit_txn_log:txn_id(),
                    txn_outcome(), state()) ->
    {ok, state(), actions()}.
discharge_txn(QName, TxnId, Outcome, Ctxs) ->
    case get_ctx(QName, Ctxs, undefined) of
        #ctx{state = State0, module = Mod} = Ctx ->
            {State, Actions} = Mod:discharge_txn(QName, TxnId, Outcome, State0),
            {ok, set_ctx(QName, Ctx#ctx{state = State}, Ctxs), Actions};
        undefined ->
            %% The queue was deleted, so there is nothing left to discharge.
            {ok, Ctxs, [{txn_discharged, QName, TxnId}]}
    end.

-spec prepare_txn(queue_name(), rabbit_txn_log:txn_id(), state()) ->
    {ok, state(), actions()}.
prepare_txn(QName, TxnId, Ctxs) ->
    case get_ctx(QName, Ctxs, undefined) of
        #ctx{state = State0, module = Mod} = Ctx ->
            {State, Actions} = Mod:prepare_txn(QName, TxnId, State0),
            {ok, set_ctx(QName, Ctx#ctx{state = State}, Ctxs), Actions};
        undefined ->
            {ok, Ctxs, [{txn_prepared, QName, TxnId}]}
    end.

-spec txn_info(amqqueue:amqqueue(), rabbit_txn_log:txn_id()) ->
    {ok, txn_info()} | {error, term()}.
txn_info(Q, TxnId) ->
    Mod = amqqueue:get_type(Q),
    case supports_transactions(Mod) andalso
         erlang:function_exported(Mod, txn_info, 2) of
        true ->
            Mod:txn_info(Q, TxnId);
        false ->
            {ok, #{held => false}}
    end.

-spec txn_pending(amqqueue:amqqueue(), rabbit_txn_log:txn_id()) ->
    boolean() | {error, term()}.
txn_pending(Q, TxnId) ->
    Mod = amqqueue:get_type(Q),
    case supports_transactions(Mod) of
        true ->
            Mod:txn_pending(Q, TxnId);
        false ->
            false
    end.

%% Whether the queue type can keep transactional work pending
%% until the transaction is discharged.
-spec supports_transactions(amqqueue:amqqueue() | amqqueue:target() | queue_type()) ->
    boolean().
supports_transactions(TypeModule) when is_atom(TypeModule) ->
    maps:get(transactions, TypeModule:capabilities(), false);
supports_transactions(Q) ->
    supports_transactions(amqqueue:get_type(Q)).

-spec holds_txn_work(amqqueue:amqqueue() | amqqueue:target()) -> boolean().
holds_txn_work(Q) ->
    Mod = amqqueue:get_type(Q),
    supports_transactions(Mod) andalso
        (not erlang:function_exported(Mod, holds_txn_work, 1) orelse
         Mod:holds_txn_work(Q)).

-spec dequeue(amqqueue:amqqueue(), boolean(),
              pid(), rabbit_types:ctag(), state()) ->
    {ok, non_neg_integer(), term(), state()}  |
    {empty, state()} |
    rabbit_types:error(term()) |
    {protocol_error, Type :: atom(), Reason :: string(), Args :: term()}.
dequeue(Q, NoAck, LimiterPid, CTag, Ctxs)
  when ?is_amqqueue(Q) ->
    #ctx{state = State0} = Ctx = get_ctx(Q, Ctxs),
    Mod = amqqueue:get_type(Q),
    Timeout = get_consumer_timeout(#{}, Q),
    case Mod:dequeue(Q, NoAck, LimiterPid, CTag, Timeout, State0) of
        {ok, Num, Msg, State} ->
            {ok, Num, Msg, set_ctx(Q, Ctx#ctx{state = State}, Ctxs)};
        {empty, State} ->
            {empty, set_ctx(Q, Ctx#ctx{state = State}, Ctxs)};
        {error, _} = Err ->
            Err;
        {timeout, _} = Err ->
            {error, Err};
        {protocol_error, _, _, _} = Err ->
            Err
    end.

-spec added_to_rabbit_registry(atom(), atom()) -> ok.
added_to_rabbit_registry(_Type, _ModuleName) -> ok.

-spec removed_from_rabbit_registry(atom()) -> ok.
removed_from_rabbit_registry(_Type) -> ok.

get_ctx(QOrQref, State) ->
    get_ctx_with(QOrQref, State, undefined).

get_ctx_with(#resource{kind = queue} = QRef, Contexts, undefined) ->
    case get_ctx(QRef, Contexts, undefined) of
        undefined ->
            exit({queue_context_not_found, QRef});
        Ctx ->
            Ctx
    end;
get_ctx_with(Q, #?STATE{ctxs = Contexts}, InitState) ->
    Ref = amqqueue:get_name(Q),
    case Contexts of
        #{Ref := Ctx} ->
            Ctx;
        _ when InitState =:= undefined ->
            %% not found and no initial state passed - initialize new state
            Mod = amqqueue:get_type(Q),
            maybe
                {ok, Q1} ?= to_queue(Q),
                {ok, QState} ?= Mod:init(Q1),
                #ctx{module = Mod,
                     state = QState}
            else
                {error, not_found} ->
                    exit({target_queue_not_found, Ref});
                {error, Reason} ->
                    exit({Reason, Ref})
            end;
        _  ->
            %% not found - initialize with supplied initial state
            Mod = amqqueue:get_type(Q),
            #ctx{module = Mod,
                 state = InitState}
    end.

get_ctx(QRef, #?STATE{ctxs = Contexts}, Default) ->
    Ref = qref(QRef),
    %% if we use a QRef it should always be initialised
    maps:get(Ref, Contexts, Default).

set_ctx(QRef, Ctx, #?STATE{ctxs = Contexts} = State) ->
    Ref = qref(QRef),
    State#?STATE{ctxs = maps:put(Ref, Ctx, Contexts)}.

qref(#resource{kind = queue} = QName) ->
    QName;
qref(Q) ->
    amqqueue:get_name(Q).

to_queue(Q) when ?is_amqqueue(Q) ->
    {ok, Q};
to_queue(Target) ->
    QName = amqqueue:get_name(Target),
    rabbit_amqqueue:lookup(QName).

-spec known_queue_type_modules() -> [module()].
known_queue_type_modules() ->
    Registered = rabbit_registry:lookup_all(queue),
    {_, Modules} = lists:unzip(Registered),
    Modules.

-spec known_queue_type_names() -> [binary()].
known_queue_type_names() ->
    Registered = rabbit_registry:lookup_all(queue),
    {QueueTypes, _} = lists:unzip(Registered),
    lists:map(fun(X) -> atom_to_binary(X) end, QueueTypes).

-spec validate_default_queue_type(Value) -> Ret when
      Value :: any(),
      Ret :: ok | {error, binary()}.
validate_default_queue_type(undefined) -> ok;
validate_default_queue_type(null) -> ok;
validate_default_queue_type(nil) -> ok;
validate_default_queue_type(<<"undefined">>) -> ok;
validate_default_queue_type(<<>>) ->
    {error, <<"default_queue_type must not be an empty string">>};
validate_default_queue_type(Value) when is_binary(Value); is_atom(Value) ->
    ValBin = rabbit_data_coercion:to_binary(Value),
    try discover(Value) of
        QueueType when is_atom(QueueType) ->
            case is_enabled(QueueType) of
                true ->
                    ok;
                false ->
                    Msg = rabbit_data_coercion:to_binary(
                            rabbit_misc:format(
                              "queue type ~ts is not enabled", [ValBin])),
                    {error, Msg}
            end
    catch _:_ ->
              Msg = rabbit_data_coercion:to_binary(
                      rabbit_misc:format("~ts is not a valid queue type", [ValBin])),
              {error, Msg}
    end;
validate_default_queue_type(Other) ->
    Msg = rabbit_data_coercion:to_binary(
            rabbit_misc:format("~tp is not a valid default_queue_type value", [Other])),
    {error, Msg}.

inject_dqt(VHost) when ?is_vhost(VHost) ->
    inject_dqt(vhost:to_map(VHost));
inject_dqt(VHost) when is_list(VHost) ->
    inject_dqt(rabbit_data_coercion:to_map(VHost));
inject_dqt(M) when is_map(M) ->
    RawDQT = maps:get(default_queue_type, M, undefined),
    %% See rabbitmq/rabbitmq-server#10469
    DQT = case RawDQT of
        undefined -> default();
        null -> default();
        nil -> default();
        <<"undefined">> -> default();
        "undefined" -> default();
        <<>> -> default();
        Valid -> Valid
    end,
    NQT = short_alias_of(DQT),
    Meta0 = maps:get(metadata, M, #{}),
    Meta = Meta0#{default_queue_type => NQT},
    M#{default_queue_type => NQT, metadata => Meta}.

-spec vhosts_with_dqt([any()]) -> [map()].
vhosts_with_dqt(List) when is_list(List) ->
    %% inject DQT (default queue type) at the top level and
    %% its metadata
    lists:map(fun inject_dqt/1, List).

-spec check_queue_limits(amqqueue:amqqueue()) ->
          ok |
          {error, queue_limit_exceeded, Reason :: string(), Args :: term()}.
check_queue_limits(Q) ->
    maybe
        ok ?= check_vhost_queue_limit(Q),
        ok ?= check_cluster_queue_limit(Q)
    end.

%% A declare of a queue that is being deleted replaces its record, so it does
%% not add a queue.
is_being_deleted(Q) ->
    case rabbit_db_queue:get(amqqueue:get_name(Q)) of
        {ok, Existing} -> ?amqqueue_state_is(Existing, deleting);
        _ -> false
    end.

check_vhost_queue_limit(Q) ->
    #resource{name = QueueName} = amqqueue:get_name(Q),
    VHost = amqqueue:get_vhost(Q),
    case rabbit_vhost_limit:is_over_queue_limit(VHost) of
        false ->
            ok;
        {true, Limit} ->
            case is_being_deleted(Q) of
                true ->
                    ok;
                false ->
                    queue_limit_error("cannot declare queue '~ts': "
                                      "queue limit in vhost '~ts' (~tp) is reached",
                                      [QueueName, VHost, Limit])
            end
    end.

get_consumer_timeout(#{timeout := Timeout}, _Q)
  when is_integer(Timeout) ->
    %% a user provided value always overrides the configured value
    Timeout;
get_consumer_timeout(_, Q) ->
    case rabbit_queue_type_util:args_policy_lookup(<<"consumer-timeout">>,
                                                   fun erlang:min/2, Q) of
        undefined ->
            case application:get_env(rabbit, consumer_timeout) of
                {ok, MS} when is_integer(MS) ->
                    MS;
                {ok, Other} ->
                    %% Non-integer values (e.g. undefined) are not valid.
                    %% Default to 24 hours.
                    ?LOG_WARNING("consumer_timeout is set to an invalid value: ~tp, "
                                 "defaulting to 86400000ms (24 hours)",
                                 [Other]),
                    86_400_000;
                undefined ->
                    %% The application default in rabbit.app is 1800000, so this
                    %% branch is unreachable in practice unless explicitly configured.
                    %% Default to 24 hours
                    86_400_000
            end;
        Val when is_integer(Val) ->
            Val
    end.

check_cluster_queue_limit(Q) ->
    #resource{name = QueueName} = amqqueue:get_name(Q),
    case rabbit_misc:get_env(rabbit, cluster_queue_limit, infinity) of
        infinity ->
            ok;
        Limit ->
            case rabbit_db_queue:count() >= Limit of
                true ->
                    case is_being_deleted(Q) of
                        true ->
                            ok;
                        false ->
                            queue_limit_error("cannot declare queue '~ts': "
                                              "queue limit in cluster (~tp) is reached",
                                              [QueueName, Limit])
                    end;
                false ->
                    ok
            end
    end.

queue_limit_error(Reason, ReasonArgs) ->
    {error, queue_limit_exceeded, Reason, ReasonArgs}.

-spec can_redeliver(queue_name(), state()) ->
    {ok, module()} | {error, not_found}.
can_redeliver(Q, State) ->
    case module(Q, State) of
        {ok, TypeModule} ->
            Capabilities = TypeModule:capabilities(),
            maps:get(can_redeliver, Capabilities, false);
        _ -> false
    end.

-spec rebalance_module(amqqueue:amqqueue()) -> undefine | module().
rebalance_module(Q) ->
    TypeModule = amqqueue:get_type(Q),
    Capabilities = TypeModule:capabilities(),
    maps:get(rebalance_module, Capabilities, undefined).

-spec is_replicable(amqqueue:amqqueue()) -> undefine | module().
is_replicable(Q) ->
    TypeModule = amqqueue:get_type(Q),
    Capabilities = TypeModule:capabilities(),
    maps:get(is_replicable, Capabilities, false).

-spec stop(rabbit_types:vhost()) -> ok.
stop(VHost) ->
    %% original rabbit_amqqueue:stop doesn't do any catches or try after
    _ = [TypeModule:stop(VHost) || {_Type, TypeModule} <- rabbit_registry:lookup_all(queue)],
    ok.

list_with_minimum_quorum() ->
    lists:append([TypeModule:list_with_minimum_quorum()
                  || {_Type, TypeModule} <- rabbit_registry:lookup_all(queue)]).

drain(TransferCandidates) ->
    _ = [TypeModule:drain(TransferCandidates) ||
            {_Type, TypeModule} <- rabbit_registry:lookup_all(queue)],
    ok.

revive() ->
    _ = [TypeModule:revive() ||
            {_Type, TypeModule} <- rabbit_registry:lookup_all(queue)],
    ok.

queue_vm_stats_sups() ->
    lists:foldl(fun({_TypeName, TypeModule}, {KeysAcc, SupsAcc}) ->
                        {Keys, Sups} = TypeModule:queue_vm_stats_sups(),
                        {KeysAcc ++ Keys, SupsAcc ++ Sups}
                end,
                {[], []}, rabbit_registry:lookup_all(queue)).

queue_vm_ets() ->
    lists:foldl(fun({_TypeName, TypeModule}, {KeysAcc, SupsAcc}) ->
                        {Keys, Tables} = TypeModule:queue_vm_ets(),
                        {KeysAcc ++ Keys, SupsAcc ++ Tables}
                end,
                {[], []}, rabbit_registry:lookup_all(queue)).

table_lookup(Tbl, Key, Default)
  when is_list(Tbl) andalso
       is_binary(Key) ->
    case rabbit_misc:table_lookup(Tbl, Key) of
        {_Type, Value} ->
            Value;
        _ ->
            Default
    end.
