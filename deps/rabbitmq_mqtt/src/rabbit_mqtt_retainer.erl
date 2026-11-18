%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_retainer).

-include("rabbit_mqtt.hrl").
-include("rabbit_mqtt_packet.hrl").
-include_lib("kernel/include/logger.hrl").

-behaviour(gen_batch_server).

-export([init/1, handle_batch/2, handle_continue/2, terminate/2, format_status/1, start_link/1]).
-export([retain/3, fetch/2, fetch/4, fetch/5, fetch_page/4, cancel_fetch/2, clear/2, store_confirmed/5,
         store/5, info/1, purge/1, whereis/1]).

-define(TIMEOUT, 30_000).
-define(DEADLINE_CHECK_MS, 1_000).
-define(WRITE_DELTAS, {?MODULE, write_deltas}).
-define(WRITE_OUTCOMES, {?MODULE, write_outcomes}).
-define(MAX_READ_WORKERS, 64).
-define(STORE_RETRY_MS, 5_000).
-define(LIMIT_LOG_INTERVAL_MS, 60_000).
-ifdef(TEST).
-define(EXPIRY_RETRY_MS, 1_000).
-else.
-define(EXPIRY_RETRY_MS, 10_000).
-endif.
-type limit() :: non_neg_integer() | infinity.
-opaque cursor() :: {pid(), pid(), topic_filter(), rabbit_mqtt_retained_msg_store:cursor()}.
-type continuation() :: start | done | cursor().
-export_type([continuation/0, cursor/0]).

-record(fetch, {from, monitor, worker}).

-record(write, {ref, topic, bytes = 0, from = async, reply_to,
                correlation, confirm = false, deadline, message,
                status = waiting, seq, notified = false, replaced_delete = false,
                quota_count = 0, quota_bytes = 0}).
-define(STATE, ?MODULE).
%% `store_state` is `undefined` while the store cannot be started.
-record(?STATE, {store_state :: undefined | rabbit_mqtt_retained_msg_store:state(),
                 expire = #{} :: #{topic() := reference()},
                 vhost :: rabbit_types:vhost(),
                 max_messages :: limit(), max_size_bytes :: limit(),
                 last_limit_log, last_write_log,
                 max_in_flight = 10000, max_in_flight_bytes = 67108864,
                 in_flight = 0, in_flight_bytes = 0, admitted_bytes = 0,
                 %% A topic in `topics` has a granted write, or is once in `ready` or `deferred`.
                 writes = #{}, topics = #{}, ready = queue:new(), deferred = [],
                 staged = [], replies = [],
                 quota_count = 0, quota_bytes = 0,
                 fetches = #{}, read_workers = #{}, ready_reads = queue:new(),
                 seq = 0, unresolved = gb_sets:empty(),
                 %% Unresolved writes by the process that gets their result, and the first
                 %% pages that wait for the earlier writes of their owner.
                 owner_writes = #{} :: #{pid() => gb_sets:set(pos_integer())},
                 owner_reads = #{} :: #{pid() => queue:queue()},
                 %% Queued purges with their barriers, oldest first.
                 purges = queue:new(),
                 stopping = false,
                 deadline_check :: undefined | reference(),
                 usage :: undefined | rabbit_mqtt_retained_msg_store:store_info(),
                 %% Calls and casts received while the store is unavailable, newest first.
                 held = [] :: [{call, gen_server:from(), term()} | {cast, term()}]}).
-type state() :: #?STATE{}.

start_link(VHost) ->
    gen_batch_server:start_link(undefined, ?MODULE, {VHost, register}, [{max_batch_size, 256}]).

-spec whereis(rabbit_types:vhost()) -> pid() | undefined.
whereis(VHost) ->
    erlang:whereis(rabbit_mqtt_util:vhost_name_to_table_name(VHost)).

retain(Pid, Topic, Msg) -> cast_store(Pid, make_ref(), Topic, Msg, false, undefined, undefined).
clear(Pid, Topic) -> cast_store(Pid, make_ref(), Topic, undefined, false, undefined, undefined).
store_confirmed(Pid, Topic, Msg, ReplyTo, Correlation) ->
    cast_store(Pid, make_ref(), Topic, Msg, true, ReplyTo, Correlation).

%% The result is sent to the caller as `{queue_event, retained, {Correlation, Result}}`.
-spec store(pid(), topic(), mqtt_msg() | undefined, boolean(), term()) ->
    {reference(), Correlation :: term()}.
store(Pid, Topic, Msg, Confirm, Correlation0) ->
    Ref = make_ref(),
    Correlation = case Confirm of true -> Correlation0; false -> {qos0, Ref} end,
    ok = cast_store(Pid, Ref, Topic, Msg, Confirm, self(), Correlation),
    {Ref, Correlation}.

info(Pid) -> gen_batch_server:call(Pid, info, ?TIMEOUT).

-spec purge(rabbit_types:vhost() | pid()) -> ok | {error, term()}.
purge(VHost) when is_binary(VHost) ->
    case {rabbit_vhost:exists(VHost), erlang:whereis(rabbit_mqtt_retainer_sup)} of
        {false, _} -> {error, {no_such_vhost, VHost}};
        {true, undefined} -> {error, mqtt_not_running};
        {true, _} ->
            case rabbit_mqtt_retainer_sup:start_child_for_vhost(VHost) of
                {error, _} = Error -> Error;
                Pid when is_pid(Pid) -> purge(Pid)
            end
    end;
purge(Pid) when is_pid(Pid) ->
    Ref = make_ref(),
    try gen_batch_server:call(Pid, {purge, Ref}, ?TIMEOUT)
    catch exit:Reason ->
        gen_batch_server:cast(Pid, {cancel_purge, Ref}),
        {error, Reason}
    end.

fetch(Pid, Filter) -> fetch_all(Pid, Filter, start, []).

fetch_all(Pid, Filter, Cursor, Acc) ->
    case fetch(Pid, Filter, #{limit => 128}, Cursor) of
        {ok, Msgs, done} -> lists:reverse(Acc, Msgs);
        {ok, Msgs, Next} -> fetch_all(Pid, Filter, Next, lists:reverse(Msgs, Acc));
        {error, _} = Error -> Error
    end.

%% Continuations belong to the calling process and this filter.
-spec fetch(pid(), topic_filter(), rabbit_mqtt_retained_msg_store:match_options(), continuation()) ->
    {ok, [{topic(), mqtt_msg()}], continuation()} | {error, term()}.
fetch(Pid, Filter, Options, Cursor) -> fetch(Pid, Filter, Options, Cursor, ?TIMEOUT).

-spec fetch(pid(), topic_filter(), rabbit_mqtt_retained_msg_store:match_options(), continuation(),
            timeout()) ->
    {ok, [{topic(), mqtt_msg()}], continuation()} | {error, term()}.
fetch(_Pid, _Filter, _Options, done, _Timeout) -> {ok, [], done};
fetch(Pid, Filter, Options, Cursor, Timeout) ->
    case fetch_request(Pid, Filter, Options, Cursor) of
        {error, _} = Error -> Error;
        Request = {fetch, Ref, _, _, _} ->
            try gen_batch_server:call(Pid, Request, Timeout)
            catch exit:Reason ->
                gen_batch_server:cast(Pid, {cancel_fetch, self(), Ref}),
                {error, Reason}
            end
    end.

%% The page is cast to the caller as `{queue_event, retained_replay, {page, Ref, Result}}`.
-spec fetch_page(pid(), topic_filter(), rabbit_mqtt_retained_msg_store:match_options(),
                 start | cursor()) -> {ok, reference()} | {error, invalid_continuation}.
fetch_page(Pid, Filter, Options, Cursor) ->
    case fetch_request(Pid, Filter, Options, Cursor) of
        {error, _} = Error -> Error;
        Request = {fetch, Ref, _, _, _} ->
            ok = gen_batch_server:cast(Pid, {fetch_page, self(), Request}),
            {ok, Ref}
    end.

-spec cancel_fetch(pid(), reference()) -> ok.
cancel_fetch(Pid, Ref) ->
    gen_batch_server:cast(Pid, {cancel_fetch, self(), Ref}).

fetch_request(_Pid, Filter, Options, start) -> {fetch, make_ref(), Filter, Options, start};
fetch_request(Pid, Filter, Options, {Pid, Owner, Filter, Cursor}) when Owner =:= self() ->
    {fetch, make_ref(), Filter, Options, Cursor};
fetch_request(_, _, _, _) -> {error, invalid_continuation}.

cast_store(Pid, Ref, Topic, Msg0, Confirm, ReplyTo, Correlation) ->
    Msg = stamp_message(Msg0),
    W = #write{ref = Ref, topic = Topic, message = Msg, bytes = byte_size(Topic) + write_size(Msg),
               reply_to = ReplyTo, correlation = Correlation, confirm = Confirm},
    gen_batch_server:cast(Pid, {store, W}).

stamp_message(undefined) -> undefined;
stamp_message(Msg = #mqtt_msg{props = Props, timestamp = undefined}) ->
    case maps:is_key('Message-Expiry-Interval', Props) of
        true -> Msg#mqtt_msg{timestamp = os:system_time(second)};
        false -> Msg
    end;
stamp_message(Msg) -> Msg.

write_size(undefined) -> 0;
write_size(Msg) -> erlang:external_size(Msg).

init({VHost, register}) ->
    {ok, State} = init(VHost),
    true = register(rabbit_mqtt_util:vhost_name_to_table_name(VHost), self()),
    {ok, State};
init(VHost) ->
    process_flag(trap_exit, true),
    %% Many connections call this process at the same time. `off_heap` reduces
    %% the lock contention between them.
    process_flag(message_queue_data, off_heap),
    rabbit_mqtt_retained_metrics:init_vhost(VHost),
    Max = application:get_env(?APP_NAME, retained_message_store_max_in_flight, 10000),
    MaxBytes = application:get_env(?APP_NAME, retained_message_store_max_in_flight_bytes, 67108864),
    true = is_integer(Max) andalso Max > 0,
    true = is_integer(MaxBytes) andalso MaxBytes > 0,
    {ok, start_store(#?STATE{vhost = VHost,
                             max_messages = get_limit(retained_message_store_max_messages),
                             max_size_bytes = get_limit(retained_message_store_max_size_bytes),
                             max_in_flight = Max, max_in_flight_bytes = MaxBytes})}.

%% A retainer whose store cannot be started stays up and fails retained writes and
%% reads, so that the vhost's other MQTT traffic is not affected.
start_store(State = #?STATE{vhost = VHost}) ->
    try rabbit_mqtt_retained_msg_store:start(VHost) of
        {Store, Expire} ->
            rabbit_mqtt_retained_metrics:store(VHost,
                rabbit_mqtt_retained_msg_store:metrics_reader(Store),
                #{count => State#?STATE.max_messages, size_bytes => State#?STATE.max_size_bytes}),
            State#?STATE{store_state = Store, expire = start_timers(Expire)}
    catch Class:Reason:Stacktrace ->
        ?LOG_ERROR("Failed to start MQTT retained message store for vhost '~ts', "
                   "retrying in ~b ms: ~tp",
                   [VHost, ?STORE_RETRY_MS, {Class, Reason, Stacktrace}]),
        _ = erlang:send_after(?STORE_RETRY_MS, self(), {?MODULE, start_store}),
        State
    end.

start_timers(Expire) ->
    Now = os:system_time(second),
    maps:map(fun(Topic, {Ts, Interval}) -> start_timer(max(0, Interval - (Now - Ts)), Topic) end,
             Expire).

handle_batch(Ops, State0) ->
    State1 = lists:foldl(fun handle_op/2, State0#?STATE{replies = [], usage = undefined}, Ops),
    Result = handle_batch_result(State1),
    flush_metrics(State1),
    Result.

handle_batch_result(State1) ->
    case State1#?STATE.stopping of
        {true, Reason} ->
            %% A direct stop makes `gen_batch_server` terminate with the previous state.
            {ok, lists:reverse(State1#?STATE.replies), State1, {continue, {stop, Reason}}};
        false when State1#?STATE.store_state =:= undefined ->
            {ok, lists:reverse(State1#?STATE.replies), State1#?STATE{replies = []}};
        false ->
            State2 = flush(State1),
            State = pump(start_reads(drain_purges(State2))),
            case wakeup_needed(State) of true -> gen_batch_server:cast(self(), flush); false -> ok end,
            {ok, lists:reverse(State#?STATE.replies), State#?STATE{replies = []}}
    end.

handle_continue({stop, Reason}, _State) -> {stop, Reason}.

wakeup_needed(#?STATE{staged = [_ | _]}) -> true;
wakeup_needed(_) -> false.

handle_op({call, From, _}, State = #?STATE{stopping = {true, _}}) ->
    reply(From, {error, store_stopped}, State);
handle_op({cast, {store, W}}, State = #?STATE{stopping = {true, _}}) ->
    metric_result(W, {error, store_stopped}),
    notify(W, {error, store_stopped}), State;
handle_op({cast, {fetch_page, Owner, {fetch, Ref, _, _, _}}}, State = #?STATE{stopping = {true, _}}) ->
    send_page(Owner, Ref, {error, store_stopped}), State;
handle_op(_, State = #?STATE{stopping = {true, _}}) -> State;

handle_op({call, From, info}, State) -> reply(From, format_status(State), State);
handle_op({info, stop}, State) -> State#?STATE{stopping = {true, normal}};
%% Requests wait for the next attempt to start the store, so that a store that starts
%% within a few seconds does not fail them, and clients that are disconnected because
%% of the failure do not reconnect at once.
handle_op({info, {?MODULE, start_store}}, State0 = #?STATE{store_state = undefined, held = Held}) ->
    case start_store(State0#?STATE{held = [], writes = #{}, admitted_bytes = 0}) of
        State = #?STATE{store_state = undefined} ->
            lists:foldl(fun fail_held/2, State, lists:reverse(Held));
        State ->
            lists:foldl(fun handle_op/2, State, lists:reverse(Held))
    end;
handle_op(Op = {cast, {store, W}}, State = #?STATE{store_state = undefined, held = Held}) ->
    case admit(W, State) of
        full -> reject(W, overloaded, State);
        Admitted -> Admitted#?STATE{held = [Op | Held]}
    end;
handle_op(Op, State = #?STATE{store_state = undefined, held = Held})
  when element(1, Op) =:= call; element(1, Op) =:= cast ->
    State#?STATE{held = [Op | Held]};
handle_op(_, State = #?STATE{store_state = undefined}) -> State;

handle_op({cast, {store, W}}, State) -> reserve(W, State);
handle_op({cast, {cancel_fetch, Owner, Ref}}, State = #?STATE{fetches = Fetches}) ->
    case Fetches of
        #{Ref := #fetch{from = From}} ->
            case owner(From) of
                Owner -> cancel_page(Ref, State);
                _ -> State
            end;
        _ -> State
    end;
handle_op({cast, flush}, State) -> State;
handle_op({cast, {cancel_purge, Ref}}, State = #?STATE{purges = Purges}) ->
    Remaining = queue:filter(fun({_, _, Id}) -> Id =/= Ref end, Purges),
    resume_deferred(State#?STATE{purges = Remaining});
handle_op({call, From, {purge, Ref}}, State = #?STATE{seq = Barrier, purges = Purges}) ->
    drain_purges(State#?STATE{purges = queue:in({Barrier, From, Ref}, Purges)});
handle_op({cast, {fetch_page, Owner, Request}}, State) ->
    fetch_op({page, Owner}, Request, State);
handle_op({call, From, Request = {fetch, _, _, _, _}}, State) ->
    fetch_op(From, Request, State);
handle_op({info, {?MODULE, read_result, Worker, Result}}, State = #?STATE{read_workers = Workers}) ->
    case Workers of
        #{Worker := Ref} when is_reference(Ref) ->
            finish_fetch(Ref, Result, State#?STATE{read_workers = Workers#{Worker := done}});
        _ -> State
    end;
handle_op({info, {'EXIT', Worker, Reason}}, State = #?STATE{read_workers = Workers})
  when is_map_key(Worker, Workers) ->
    {Ref, Rest} = maps:take(Worker, Workers),
    Next = State#?STATE{read_workers = Rest},
    case Ref of
        done -> Next;
        _ -> finish_fetch(Ref, {error, {read_worker_down, Reason}}, Next)
    end;
handle_op({info, {{?MODULE, fetch_down, Ref}, _, process, _, _}}, State) ->
    cancel_page(Ref, State);
handle_op({info, {timeout, Timer, {?MODULE, expire, Topic}}}, State = #?STATE{expire = Expire}) ->
    case Expire of
        #{Topic := Timer} -> expire_topic(Topic, State);
        _ -> State
    end;
handle_op({info, {?MODULE, check_deadlines}}, State = #?STATE{writes = Writes}) ->
    Now = erlang:monotonic_time(millisecond),
    Expired = [Ref || Ref := #write{deadline = Deadline} <- Writes,
                      is_integer(Deadline), Deadline =< Now],
    State1 = lists:foldl(fun write_timeout/2, State#?STATE{deadline_check = undefined}, Expired),
    case has_deadline(maps:iterator(State1#?STATE.writes)) of
        true -> arm_deadline_check(State1);
        false -> State1
    end;
handle_op({info, {mqtt_retained_store, Results}}, State) -> complete(Results, State);
handle_op({info, Event}, State = #?STATE{store_state = Store}) ->
    case rabbit_mqtt_retained_msg_store:handle_event(Event, Store) of
        unhandled -> State#?STATE{stopping = {true, {unknown_info, Event}}};
        {stop, Reason} -> State#?STATE{stopping = {true, Reason}};
        {NewStore, Results} -> complete(Results, State#?STATE{store_state = NewStore})
    end.

fetch_op(From, Request = {fetch, Ref, _, _, Cursor},
         State0 = #?STATE{fetches = Fetches, owner_reads = OwnerReads, seq = Barrier}) ->
    Owner = owner(From),
    Mon = monitor(process, Owner, [{tag, {?MODULE, fetch_down, Ref}}]),
    State = State0#?STATE{fetches = Fetches#{Ref => #fetch{from = From, monitor = Mon}}},
    case Cursor of
        %% The first page waits for the earlier writes of its owner, so that a client
        %% that publishes and then subscribes gets what it published.
        start ->
            Queue = queue:in({Barrier, From, Request}, maps:get(Owner, OwnerReads, queue:new())),
            drain_owner_reads(Owner, State#?STATE{owner_reads = OwnerReads#{Owner => Queue}});
        _ ->
            read(From, Request, State)
    end.

owner({page, Owner}) -> Owner;
owner({Owner, _}) -> Owner.

admit(#write{bytes = Bytes, ref = Ref} = W,
      State = #?STATE{writes = Writes, admitted_bytes = Used,
                      max_in_flight = Max, max_in_flight_bytes = MaxBytes})
  when map_size(Writes) < Max, Used + Bytes =< MaxBytes ->
    State#?STATE{writes = Writes#{Ref => W}, admitted_bytes = Used + Bytes};
admit(_, _) -> full.

reserve(W0 = #write{ref = Ref, topic = Topic}, State0) ->
    {W, State1} = supersede(W0, State0),
    case admit(W, State1) of
        full -> reject(W, overloaded, State1);
        State = #?STATE{topics = Topics} ->
            metric_transition(none, waiting, W),
            Deadline = erlang:monotonic_time(millisecond) + ?TIMEOUT,
            Seq = State#?STATE.seq + 1,
            W1 = W#write{deadline = Deadline, seq = Seq},
            State2 = unresolved(W1, (arm_deadline_check(State))#?STATE{
                                      writes = (State#?STATE.writes)#{Ref := W1}, seq = Seq}),
            case Topics of
                #{Topic := Queue} -> State2#?STATE{topics = Topics#{Topic := queue:in(Ref, Queue)}};
                _ -> pump(ready_topic(Topic, State2#?STATE{topics = Topics#{Topic => queue:from_list([Ref])}}))
            end
    end.

%% Writes are checked against their deadlines periodically, which is cheaper than a timer
%% per write.
arm_deadline_check(State = #?STATE{deadline_check = undefined}) ->
    Timer = erlang:send_after(?DEADLINE_CHECK_MS, self(), {?MODULE, check_deadlines}),
    State#?STATE{deadline_check = Timer};
arm_deadline_check(State) ->
    State.

has_deadline(Iterator) ->
    case maps:next(Iterator) of
        none -> false;
        {_, #write{deadline = Deadline}, Next} -> is_integer(Deadline) orelse has_deadline(Next)
    end.

write_timeout(Ref, State = #?STATE{writes = Writes}) ->
    case Writes of
        #{Ref := #write{status = submitted}} -> uncertain(Ref, timeout, State);
        #{Ref := W = #write{status = waiting}} -> dequeue(W, reject(W, timeout, State));
        _ -> State
    end.

%% Only the latest retained message of a topic is kept, so a later unconfirmed write
%% replaces an unconfirmed write that still waits for its topic.
%%
%% The replaced write may be a delete. `stage/3` applies it if the store quota rejects
%% the write that replaced it, so that the topic does not keep the value that was deleted.
supersede(W = #write{topic = Topic, bytes = Bytes, confirm = false, from = async},
          State = #?STATE{topics = Topics, writes = Writes}) ->
    case maps:find(Topic, Topics) of
        {ok, Queue} ->
            case queue:peek_r(Queue) of
                empty -> {W, State};
                {value, Ref} ->
                    case maps:get(Ref, Writes) of
                        Old = #write{status = waiting, confirm = false, from = async}
                          when State#?STATE.admitted_bytes - Old#write.bytes + Bytes =< State#?STATE.max_in_flight_bytes ->
                            metric_result(Old, {error, superseded}),
                            notify(Old, ok),
                            ReplacedDelete = Old#write.message =:= undefined orelse
                                             Old#write.replaced_delete,
                            {W#write{replaced_delete = ReplacedDelete}, dequeue(Old, State)};
                        _ -> {W, State}
                    end
            end;
        error -> {W, State}
    end;
supersede(W, State) -> {W, State}.

ready_topic(Topic, State = #?STATE{ready = Ready}) ->
    State#?STATE{ready = queue:in(Topic, Ready)}.

pump(State = #?STATE{ready = Ready0, topics = Topics, writes = Writes,
                     in_flight_bytes = Used, purges = Purges, deferred = Deferred}) ->
    case queue:out(Ready0) of
        {empty, _} -> State;
        {{value, Topic}, Ready} ->
            case queue:out(maps:get(Topic, Topics)) of
                {empty, _} ->
                    pump(State#?STATE{ready = Ready, topics = maps:remove(Topic, Topics)});
                {{value, Ref}, Queue} ->
                    case {maps:get(Ref, Writes), queue:peek(Purges)} of
                        %% A write received after a queued purge waits for it, so that
                        %% the purge does not remove it.
                        {#write{seq = Seq}, {value, {Barrier, _, _}}} when Seq > Barrier ->
                            pump(State#?STATE{ready = Ready, deferred = [Topic | Deferred]});
                        {W = #write{bytes = Bytes}, _} ->
                            Granted = W#write{status = granted},
                            State1 = State#?STATE{ready = Ready, topics = Topics#{Topic := Queue},
                                writes = Writes#{Ref => Granted},
                                in_flight = State#?STATE.in_flight + 1,
                                in_flight_bytes = Used + Bytes},
                            pump(stage(Granted, Granted#write.message, State1))
                    end
            end
    end.

resume_deferred(State = #?STATE{deferred = Deferred, ready = Ready}) ->
    State#?STATE{deferred = [], ready = queue:join(queue:from_list(lists:reverse(Deferred)), Ready)}.

stage(W = #write{from = internal, topic = Topic}, _Msg,
      State = #?STATE{expire = Expire}) when not is_map_key(Topic, Expire) ->
    release(W, State);
stage(W = #write{from = internal, topic = Topic, correlation = Timer}, _Msg,
      State = #?STATE{expire = Expire}) when map_get(Topic, Expire) =/= Timer ->
    release(W, State);
stage(W = #write{ref = Ref, topic = Topic}, Msg0, State0) ->
    Msg = case Msg0 of
              undefined -> undefined;
              _ -> case rabbit_mqtt_retained_msg_store:expired(Msg0) of true -> undefined; false -> Msg0 end
          end,
    {Permitted, State} = try retain_permitted(Topic, Msg, State0)
                         catch Class:Reason -> {{error, {Class, Reason}}, State0} end,
    case Permitted of
        {ok, Count, Bytes} ->
            metric_transition(metric_status(W), submitted, W),
            Submitted = W#write{message = Msg, status = submitted,
                                quota_count = Count, quota_bytes = Bytes},
            State#?STATE{writes = (State#?STATE.writes)#{Ref => Submitted},
                         quota_count = State#?STATE.quota_count + Count,
                         quota_bytes = State#?STATE.quota_bytes + Bytes,
                         staged = [Ref | State#?STATE.staged]};
        {error, quota_exceeded} when W#write.replaced_delete ->
            stage(W#write{replaced_delete = false}, undefined, log_limit_reached(State));
        {error, quota_exceeded} ->
            finish_write(Ref, {error, quota_exceeded}, log_limit_reached(State));
        {error, Reason1} -> finish_write(Ref, {error, Reason1}, State)
    end.

flush(State = #?STATE{staged = []}) -> State;
flush(State = #?STATE{staged = Refs0, writes = Writes, store_state = Store}) ->
    Refs = lists:reverse(Refs0),
    Batch = [#{ref => Ref, topic => W#write.topic, message => W#write.message, confirm => W#write.confirm}
             || Ref <- Refs, W <- [maps:get(Ref, Writes)]],
    {NewStore, Results} = rabbit_mqtt_retained_msg_store:store_batch(Batch, Store),
    complete(Results, State#?STATE{store_state = NewStore, staged = []}).

complete(Results, State) ->
    lists:foldl(fun({_Ref, pending}, S) -> S;
                   ({Ref, {uncertain, Reason}}, S) -> uncertain(Ref, Reason, S);
                   ({Ref, Result}, S) -> finish_write(Ref, Result, S)
                end, State, Results).

uncertain(Ref, Reason, State = #?STATE{writes = Writes}) ->
    case Writes of
        #{Ref := W = #write{notified = false}} ->
            metric_result(W, {error, Reason}),
            metric_transition(submitted, uncertain, W),
            notify(W, {error, Reason}),
            State1 = log_write_error(W, Reason, State),
            %% Reads can proceed after notification, but a purge must wait for the final outcome.
            Pending = W#write{notified = true, deadline = undefined},
            release_owner_write(W, State1#?STATE{writes = Writes#{Ref := Pending}});
        _ -> State
    end.

finish_write(Ref, Result, State = #?STATE{writes = Writes}) ->
    case Writes of
        #{Ref := W = #write{status = Status}} when Status =/= waiting ->
            metric_result(W, Result),
            State1 = case Result of
                         ok -> add_usage(W, written(W, State));
                         {error, Reason} -> retry_expiry(W, log_write_error(W, Reason, State))
                     end,
            case W#write.notified of false -> notify(W, Result); true -> ok end,
            release(W, State1);
        _ -> State
    end.

release(W, State) -> release_topic(W, release_write(W, State)).

release_write(W = #write{ref = Ref}, State) ->
    metric_transition(metric_status(W), none, W),
    resolved(W, State#?STATE{writes = maps:remove(Ref, State#?STATE.writes),
        in_flight = State#?STATE.in_flight - 1,
        in_flight_bytes = State#?STATE.in_flight_bytes - W#write.bytes,
        admitted_bytes = State#?STATE.admitted_bytes - W#write.bytes,
        quota_count = State#?STATE.quota_count - W#write.quota_count,
        quota_bytes = State#?STATE.quota_bytes - W#write.quota_bytes}).

release_topic(#write{topic = Topic}, State = #?STATE{topics = Topics}) ->
    case queue:is_empty(maps:get(Topic, Topics)) of
        true -> State#?STATE{topics = maps:remove(Topic, Topics)};
        false -> ready_topic(Topic, State)
    end.

dequeue(W = #write{ref = Ref, topic = Topic}, State = #?STATE{topics = Topics}) ->
    metric_transition(waiting, none, W),
    resolved(W, State#?STATE{writes = maps:remove(Ref, State#?STATE.writes),
                             admitted_bytes = State#?STATE.admitted_bytes - W#write.bytes,
                             topics = Topics#{Topic := queue:delete(Ref, maps:get(Topic, Topics))}}).

reject(W, Reason, State) ->
    metric_result(W, {error, Reason}),
    notify(W, {error, Reason}),
    retry_expiry(W, log_write_error(W, Reason, State)).

notify(#write{reply_to = ReplyTo, correlation = Corr}, Result) ->
    case ReplyTo of undefined -> ok; _ -> gen_server:cast(ReplyTo, {queue_event, retained, {Corr, Result}}) end.

reply(From, Result, State) -> State#?STATE{replies = [{reply, From, Result} | State#?STATE.replies]}.

unresolved(#write{seq = Seq, reply_to = Owner},
           State = #?STATE{unresolved = Unresolved, owner_writes = OwnerWrites}) ->
    State1 = State#?STATE{unresolved = gb_sets:add(Seq, Unresolved)},
    case is_pid(Owner) of
        true ->
            Seqs = gb_sets:add(Seq, maps:get(Owner, OwnerWrites, gb_sets:empty())),
            State1#?STATE{owner_writes = OwnerWrites#{Owner => Seqs}};
        false ->
            State1
    end.

resolved(W = #write{seq = Seq}, State = #?STATE{unresolved = Unresolved}) ->
    release_owner_write(W, State#?STATE{unresolved = gb_sets:delete(Seq, Unresolved)}).

release_owner_write(#write{notified = true}, State) ->
    State;
release_owner_write(#write{seq = Seq, reply_to = Owner}, State = #?STATE{owner_writes = OwnerWrites}) ->
    case OwnerWrites of
        #{Owner := Seqs0} ->
            Seqs = gb_sets:delete_any(Seq, Seqs0),
            OwnerWrites1 = case gb_sets:is_empty(Seqs) of
                               true -> maps:remove(Owner, OwnerWrites);
                               false -> OwnerWrites#{Owner := Seqs}
                           end,
            drain_owner_reads(Owner, State#?STATE{owner_writes = OwnerWrites1});
        _ ->
            State
    end.

drain_purges(State = #?STATE{purges = Purges, unresolved = Seqs, store_state = Store}) ->
    case queue:out(Purges) of
        {empty, _} -> State;
        {{value, {Barrier, From, _}}, Rest} ->
            case gb_sets:is_empty(Seqs) orelse gb_sets:smallest(Seqs) > Barrier of
                false -> State;
                true ->
                    State1 = resume_deferred(State#?STATE{purges = Rest}),
                    drain_purges(purged(From, rabbit_mqtt_retained_msg_store:purge(Store), State1))
            end
    end.

drain_owner_reads(Owner, State = #?STATE{owner_reads = OwnerReads, owner_writes = OwnerWrites}) ->
    case OwnerReads of
        #{Owner := Queue} ->
            {{value, {Barrier, From, Request}}, Rest} = queue:out(Queue),
            Resolved = case OwnerWrites of
                           #{Owner := Seqs} -> gb_sets:smallest(Seqs) > Barrier;
                           _ -> true
                       end,
            case Resolved of
                false -> State;
                true ->
                    State1 = State#?STATE{owner_reads = put_owner_reads(Owner, Rest, OwnerReads)},
                    drain_owner_reads(Owner, read(From, Request, State1))
            end;
        _ -> State
    end.

put_owner_reads(Owner, Queue, OwnerReads) ->
    case queue:is_empty(Queue) of
        true -> maps:remove(Owner, OwnerReads);
        false -> OwnerReads#{Owner => Queue}
    end.

read(From, {fetch, Ref, Filter, Options, Cursor}, State = #?STATE{store_state = Store}) ->
    case rabbit_mqtt_retained_msg_store:read_handle(Store) of
        {error, _} = Error -> finish_fetch(Ref, Error, State);
        {ok, Handle} ->
            Read = {From, Ref, Filter, Options, Cursor, Handle},
            State#?STATE{ready_reads = queue:in(Read, State#?STATE.ready_reads)}
    end.

purged(From, ok, State = #?STATE{expire = Expire}) ->
    maps:foreach(fun(_, Timer) -> cancel_timer(Timer) end, Expire),
    reply(From, ok, State#?STATE{expire = #{}, usage = undefined});
purged(From, {error, _} = Error, State) ->
    reply(From, Error, State).

start_reads(State = #?STATE{read_workers = Workers}) when map_size(Workers) >= ?MAX_READ_WORKERS ->
    State;
start_reads(State = #?STATE{ready_reads = Ready}) ->
    case queue:out(Ready) of
        {empty, _} -> State;
        {{value, Read}, Rest} ->
            start_reads(start_read(Read, State#?STATE{ready_reads = Rest}))
    end.

start_read({From, Ref, Filter, Options, Cursor, Handle},
           State = #?STATE{fetches = Fetches, read_workers = Workers}) ->
    Parent = self(),
    Owner = owner(From),
    Worker = spawn_link(fun() ->
        Result = case rabbit_mqtt_retained_msg_store:match(Filter, Options, Cursor, Handle) of
                     {ok, Msgs, Next} when Next =/= done ->
                         {ok, Msgs, {Parent, Owner, Filter, Next}};
                     Other -> Other
                 end,
        Parent ! {?MODULE, read_result, self(), Result}
    end),
    Fetch = maps:get(Ref, Fetches),
    State#?STATE{fetches = Fetches#{Ref := Fetch#fetch{worker = Worker}},
                 read_workers = Workers#{Worker => Ref}}.

finish_fetch(Ref, Result, State = #?STATE{fetches = Fetches}) ->
    {#fetch{from = From, monitor = Mon}, Remaining} = maps:take(Ref, Fetches),
    demonitor(Mon, [flush]),
    case From of
        {page, Owner} -> send_page(Owner, Ref, Result), State#?STATE{fetches = Remaining};
        _ -> reply(From, Result, State#?STATE{fetches = Remaining})
    end.

send_page(Owner, Ref, Result) ->
    gen_server:cast(Owner, {queue_event, retained_replay, {page, Ref, Result}}).

cancel_page(Ref, State = #?STATE{fetches = Fetches, owner_reads = OwnerReads,
                                  ready_reads = Ready, read_workers = Workers}) ->
    case Fetches of
        #{Ref := #fetch{worker = undefined, from = From}} ->
            Owner = owner(From),
            Ready1 = queue:filter(fun({_, Id, _, _, _, _}) -> Id =/= Ref end, Ready),
            OwnerReads1 = case OwnerReads of
                              #{Owner := Queue} ->
                                  Rest = queue:filter(fun({_, _, {fetch, Id, _, _, _}}) -> Id =/= Ref end,
                                                      Queue),
                                  put_owner_reads(Owner, Rest, OwnerReads);
                              _ -> OwnerReads
                          end,
            finish_fetch(Ref, {error, fetch_cancelled},
                         State#?STATE{owner_reads = OwnerReads1, ready_reads = Ready1});
        #{Ref := #fetch{worker = Worker}} ->
            exit(Worker, kill),
            finish_fetch(Ref, {error, fetch_cancelled}, State#?STATE{read_workers = Workers#{Worker := done}});
        _ -> State
    end.

written(#write{topic = Topic, message = undefined}, State) -> cancel_expiry(Topic, State);
written(#write{topic = Topic, message = Msg = #mqtt_msg{props = Props}}, State0) ->
    State = cancel_expiry(Topic, State0),
    case {maps:find('Message-Expiry-Interval', Props), rabbit_mqtt_retained_msg_store:expires_internally(State#?STATE.store_state)} of
        {{ok, Interval}, false} ->
            Remaining = max(0, Interval - (os:system_time(second) - Msg#mqtt_msg.timestamp)),
            State#?STATE{expire = (State#?STATE.expire)#{Topic => start_timer(Remaining, Topic)}};
        _ -> State
    end.

cancel_expiry(Topic, State = #?STATE{expire = Expire}) ->
    case maps:find(Topic, Expire) of {ok, Timer} -> cancel_timer(Timer); error -> ok end,
    State#?STATE{expire = maps:remove(Topic, Expire)}.

retry_expiry(#write{from = internal, topic = Topic, correlation = Timer},
             State = #?STATE{expire = Expire}) ->
    case Expire of
        #{Topic := Timer} ->
            cancel_timer(Timer),
            Next = erlang:start_timer(?EXPIRY_RETRY_MS, self(), {?MODULE, expire, Topic}),
            State#?STATE{expire = Expire#{Topic => Next}};
        _ -> State
    end;
retry_expiry(_W, State) -> State.

expire_topic(Topic, State) ->
    Ref = make_ref(),
    W = #write{ref = Ref, topic = Topic, from = internal,
               correlation = maps:get(Topic, State#?STATE.expire)},
    reserve(W, State).

%% `log_limit_reached/1' reports quota rejections.
log_write_error(_W, quota_exceeded, State) -> State;
log_write_error(_W, Reason, State = #?STATE{vhost = VHost, last_write_log = Last}) ->
    Now = erlang:monotonic_time(millisecond),
    case Last =:= undefined orelse Now - Last >= ?LIMIT_LOG_INTERVAL_MS of
        true ->
            ?LOG_WARNING("Failed to store MQTT retained messages for virtual host '~ts': ~tp",
                         [VHost, Reason]),
            State#?STATE{last_write_log = Now};
        false -> State
    end.

fail_held({call, From, _}, State) ->
    reply(From, {error, store_unavailable}, State);
fail_held({cast, {store, W}}, State) ->
    metric_result(W, {error, store_unavailable}),
    notify(W, {error, store_unavailable}),
    State;
fail_held({cast, {fetch_page, Owner, {fetch, Ref, _, _, _}}}, State) ->
    send_page(Owner, Ref, {error, store_unavailable}),
    State;
fail_held(_, State) ->
    State.

format_status(State) ->
    #{store_available => State#?STATE.store_state =/= undefined,
      in_flight => State#?STATE.in_flight, in_flight_bytes => State#?STATE.in_flight_bytes,
      admitted_bytes => State#?STATE.admitted_bytes,
      waiting => map_size(State#?STATE.writes) - State#?STATE.in_flight,
      active_fetches => map_size(State#?STATE.fetches),
      active_read_workers => map_size(State#?STATE.read_workers),
      deferred_reads => queue:len(State#?STATE.purges) + queue:len(State#?STATE.ready_reads) +
          maps:fold(fun(_, Queue, N) -> N + queue:len(Queue) end, 0, State#?STATE.owner_reads)}.

terminate(_Reason, State = #?STATE{store_state = undefined, held = Held}) ->
    #?STATE{replies = Replies} = lists:foldl(fun fail_held/2, State#?STATE{replies = []}, Held),
    flush_metrics(State),
    lists:foreach(fun({reply, From, Reply}) -> gen:reply(From, Reply) end, Replies);
terminate(_Reason, State = #?STATE{store_state = Store, writes = Writes, purges = Purges, expire = Expire,
                         fetches = Fetches}) ->
    maps:foreach(fun(Worker, _) -> unlink(Worker), exit(Worker, kill) end, State#?STATE.read_workers),
    maps:foreach(fun(_Ref, W) ->
        metric_result(W, {error, store_stopped}),
        case W#write.notified of false -> notify(W, {error, store_stopped}); true -> ok end
    end, Writes),
    flush_metrics(State),
    maps:foreach(fun(_, Timer) -> cancel_timer(Timer) end, Expire),
    lists:foreach(fun({_, From, _}) -> gen:reply(From, {error, store_stopped}) end,
                  queue:to_list(Purges)),
    maps:foreach(fun(Ref, #fetch{from = From, monitor = Mon}) ->
        demonitor(Mon, [flush]),
        case From of
            {page, Owner} -> send_page(Owner, Ref, {error, store_stopped});
            _ -> gen:reply(From, {error, store_stopped})
        end
    end, Fetches),
    rabbit_mqtt_retained_msg_store:terminate(Store).

-spec get_limit(atom()) -> limit().
get_limit(Key) ->
    case application:get_env(?APP_NAME, Key, infinity) of
        infinity -> infinity;
        Int when is_integer(Int), Int >= 0 -> Int
    end.

-spec retain_permitted(topic(), mqtt_msg() | undefined, state()) ->
    {{ok, non_neg_integer(), non_neg_integer()} | {error, term()}, state()}.
retain_permitted(_Topic, undefined, State) -> {{ok, 0, 0}, State};
retain_permitted(_Topic, _Msg, State = #?STATE{max_messages = infinity, max_size_bytes = infinity}) ->
    {{ok, 0, 0}, State};
retain_permitted(Topic, Msg, State0 = #?STATE{store_state = Store}) ->
    case usage(State0) of
        {{error, _} = Error, State} -> {Error, State};
        {Info, State} ->
            NewBytes = quota_size(Msg, State),
            case rabbit_mqtt_retained_msg_store:stored_size(Topic, Store) of
                {error, _} = Error -> {Error, State};
                Size ->
                    {Count, Bytes} = case Size of
                                         undefined -> {1, NewBytes};
                                         _ -> {0, NewBytes - Size}
                                     end,
                    case quota_fits(Info, Count, Bytes, State) of
                        true -> {{ok, Count, max(0, Bytes)}, State};
                        false -> {{error, quota_exceeded}, State}
                    end
            end
    end.

%% Usage is read once per batch. Writes completed since then are added from their
%% reservations, which they no longer hold.
usage(State = #?STATE{usage = undefined, store_state = Store}) ->
    case rabbit_mqtt_retained_msg_store:info(Store) of
        {error, _} = Error -> {Error, State};
        Info -> {Info, State#?STATE{usage = Info}}
    end;
usage(State = #?STATE{usage = Info}) ->
    {Info, State}.

add_usage(#write{quota_count = 0, quota_bytes = 0}, State) ->
    State;
add_usage(_W, State = #?STATE{usage = undefined}) ->
    State;
add_usage(#write{quota_count = Count, quota_bytes = Bytes},
          State = #?STATE{usage = Info = #{count := C, size_bytes := B}}) ->
    State#?STATE{usage = Info#{count := C + Count, size_bytes := B + Bytes}}.

quota_fits(#{count := Count, size_bytes := Bytes}, CountGrowth, ByteGrowth,
           #?STATE{quota_count = ReservedCount, quota_bytes = ReservedBytes,
                   max_messages = MaxCount, max_size_bytes = MaxBytes}) ->
    (CountGrowth =:= 0 orelse within_limit(Count + ReservedCount + CountGrowth, MaxCount)) andalso
        (ByteGrowth =< 0 orelse within_limit(Bytes + ReservedBytes + ByteGrowth, MaxBytes)).

quota_size(_Msg, #?STATE{max_size_bytes = infinity}) -> 0;
quota_size(Msg, _State) -> entry_size(Msg).

entry_size(Msg) ->
    {MetadataSize, PayloadSize} = mc_mqtt:size(Msg),
    MetadataSize + PayloadSize.

-spec within_limit(non_neg_integer(), limit()) -> boolean().
within_limit(_Value, infinity) ->
    true;
within_limit(Value, Limit) ->
    Value =< Limit.

-spec log_limit_reached(state()) -> state().
log_limit_reached(State = #?STATE{vhost = VHost,
                                  max_messages = MaxMessages,
                                  max_size_bytes = MaxSizeBytes,
                                  last_limit_log = LastLog}) ->
    Now = erlang:monotonic_time(millisecond),
    case LastLog =:= undefined orelse Now - LastLog >= ?LIMIT_LOG_INTERVAL_MS of
        true ->
            ?LOG_WARNING(
               "MQTT retained message store for virtual host '~ts' reached its limit "
               "(max_messages: ~p, max_size_bytes: ~p), new retained messages are dropped",
               [VHost, MaxMessages, MaxSizeBytes]),
            State#?STATE{last_limit_log = Now};
        false ->
            State
    end.

-spec start_timer(integer(), topic()) -> reference().
start_timer(Seconds, Topic)
  when is_binary(Topic) ->
    erlang:start_timer(timer:seconds(Seconds), self(), {?MODULE, expire, Topic}).

-spec cancel_timer(undefined | reference()) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(TimerRef) ->
    ok = erlang:cancel_timer(TimerRef, [{async, true},
                                        {info, false}]).

metric_status(#write{status = submitted, notified = true}) -> uncertain;
metric_status(#write{status = granted}) -> waiting;
metric_status(#write{status = Status}) -> Status.

%% Metrics are buffered in the process dictionary and written once per batch.
metric_transition(_, _, #write{from = internal}) -> ok;
metric_transition(From, To, _) ->
    D0 = case get(?WRITE_DELTAS) of undefined -> #{}; D -> D end,
    D1 = case From of none -> D0; _ -> D0#{From => maps:get(From, D0, 0) - 1} end,
    _ = put(?WRITE_DELTAS, case To of none -> D1; _ -> D1#{To => maps:get(To, D1, 0) + 1} end),
    ok.

metric_result(#write{from = internal}, _) -> ok;
metric_result(#write{notified = true}, _) -> ok;
metric_result(_, Result) ->
    Outcome = case Result of
                  ok -> ok;
                  {error, Reason} when Reason =:= quota_exceeded; Reason =:= overloaded;
                                       Reason =:= timeout; Reason =:= superseded -> Reason;
                  _ -> error
              end,
    _ = put(?WRITE_OUTCOMES, case get(?WRITE_OUTCOMES) of
                                 undefined -> #{Outcome => 1};
                                 O -> O#{Outcome => maps:get(Outcome, O, 0) + 1}
                             end),
    ok.

flush_metrics(#?STATE{vhost = VHost}) ->
    case erase(?WRITE_DELTAS) of
        undefined -> ok;
        Deltas -> rabbit_mqtt_retained_metrics:write_deltas(VHost, Deltas)
    end,
    case erase(?WRITE_OUTCOMES) of
        undefined -> ok;
        Outcomes -> maps:foreach(fun(Outcome, N) ->
                                         rabbit_mqtt_retained_metrics:increment(VHost, writes_total, Outcome, N)
                                 end, Outcomes)
    end.
