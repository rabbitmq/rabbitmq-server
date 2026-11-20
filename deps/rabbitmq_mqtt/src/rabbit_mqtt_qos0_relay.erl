%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Delivers QoS 0 messages from publishers on other nodes to the
%% subscriptions in `rabbit_mqtt_qos0_registry' on this node.
%%
%% A publisher always uses the same process of the pool, and a process
%% delivers one message completely before it starts the next. This keeps
%% each publisher's messages in order.
%%
%% A process is overloaded when the estimated wait of its mailbox is above the
%% maximum, or when its mailbox holds more than half of the hard limit. It then
%% drops messages from publishers that took at least their fair share of its
%% time in the current interval. A message to many subscribers takes far longer
%% than a message to one, which is why shares are in time. A dropped message
%% counts with its publisher's average time, so that the share reflects what
%% the publisher sends. Above ten times the maximum wait, messages are also
%% dropped from publishers that are new in the interval. Above the hard limit,
%% all messages are dropped.

-module(rabbit_mqtt_qos0_relay).
-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include("rabbit_mqtt.hrl").

-export([start_link/1,
         name/1,
         pool_size/0,
         info/1]).

-export([init/1,
         handle_call/3,
         handle_cast/2,
         handle_info/2,
         format_status/1]).

-ifdef(TEST).
-export([replay/3]).
-endif.

-define(INTERVAL_MS, 1000).
-define(CHECK_EVERY, 100).
-define(CHECK_AFTER_MS, 10).
-define(DROP_LOG_INTERVAL_S, 60).

%% Times are in native time units.
-record(state, {max_wait :: non_neg_integer(),
                hard_limit :: non_neg_integer(),
                check_after :: pos_integer(),
                mode = normal :: normal | fair | drop_all,
                wait = 0 :: non_neg_integer(),
                until_check = 0 :: non_neg_integer(),
                since_check = 0 :: non_neg_integer(),
                interval_timer :: undefined | reference(),
                %% Time and number of messages per publisher in the current
                %% interval.
                publishers = #{} :: #{pid() => {non_neg_integer(), pos_integer()}},
                total = 0 :: non_neg_integer(),
                %% Time and number of deliveries in the current and the
                %% previous interval.
                work = {0, 0} :: {non_neg_integer(), non_neg_integer()},
                previous_work = {0, 0} :: {non_neg_integer(), non_neg_integer()},
                delivered = 0 :: non_neg_integer(),
                dropped_fair = 0 :: non_neg_integer(),
                dropped_hard_limit = 0 :: non_neg_integer(),
                %% Time and drop counts of the last log message about drops.
                drops_logged = {undefined, 0, 0} ::
                    {undefined | integer(), non_neg_integer(), non_neg_integer()}}).

-spec start_link(pos_integer()) -> {ok, pid()} | {error, term()}.
start_link(Index) ->
    gen_server:start_link({local, name(Index)}, ?MODULE, [], []).

-spec name(pos_integer()) -> atom().
name(Index) ->
    % elp:ignore W0023 (atoms_exhaustion)
    list_to_atom("rabbit_mqtt_qos0_relay_" ++ integer_to_list(Index)).

-spec pool_size() -> pos_integer().
pool_size() ->
    N = case application:get_env(?APP_NAME, qos0_relay_pool_size, 0) of
            Size when is_integer(Size) andalso Size > 0 ->
                Size;
            _ ->
                2 * erlang:system_info(schedulers)
        end,
    min(N, ?QOS0_RELAY_MAX_POOL_SIZE).

-spec info(pos_integer()) -> map().
info(Index) ->
    gen_server:call(name(Index), info, infinity).

init([]) ->
    process_flag(message_queue_data, off_heap),
    {ok, MaxWait} = application:get_env(?APP_NAME, qos0_relay_max_wait_ms),
    {ok, Hard} = application:get_env(?APP_NAME, qos0_relay_mailbox_hard_limit),
    {ok, new_state(MaxWait, Hard)}.

new_state(MaxWaitMs, HardLimit) ->
    #state{max_wait = erlang:convert_time_unit(MaxWaitMs, millisecond, native),
           hard_limit = HardLimit,
           check_after = erlang:convert_time_unit(?CHECK_AFTER_MS, millisecond, native)}.

handle_call(info, _From, State = #state{mode = Mode,
                                        wait = Wait,
                                        delivered = Delivered,
                                        dropped_fair = DroppedFair,
                                        dropped_hard_limit = DroppedHard}) ->
    {message_queue_len, Len} = process_info(self(), message_queue_len),
    {reply, #{mode => Mode,
              message_queue_len => Len,
              estimated_wait_ms => erlang:convert_time_unit(Wait, native, millisecond),
              delivered => Delivered,
              dropped_fair => DroppedFair,
              dropped_hard_limit => DroppedHard}, State};
handle_call(Request, _From, State) ->
    ?LOG_WARNING("MQTT QoS 0 relay process received unexpected call: ~tp", [Request]),
    {reply, {error, {unexpected_call, Request}}, State}.

handle_cast(Msg, State) ->
    ?LOG_WARNING("MQTT QoS 0 relay process received unexpected cast: ~tp", [Msg]),
    {noreply, State}.

handle_info({deliver, Publisher, XSrc, Msg}, State0) ->
    T0 = erlang:monotonic_time(),
    ok = rabbit_mqtt_qos0_metrics:relay_received(),
    State = maybe_check_mailbox(start_interval(State0)),
    case drop(Publisher, State) of
        false ->
            rabbit_mqtt_qos0_registry:deliver_local(XSrc, mc:routing_keys(Msg), Msg, #{}),
            {noreply, account_delivery(Publisher, erlang:monotonic_time() - T0, State)};
        Reason ->
            dropped(Reason),
            {noreply, account_drop(Publisher, Reason, erlang:monotonic_time() - T0, State)}
    end;
handle_info(reset_interval, State0 = #state{publishers = Publishers, work = Work}) ->
    State = maybe_log_drops(State0#state{interval_timer = undefined,
                                         publishers = #{},
                                         total = 0,
                                         work = {0, 0},
                                         previous_work = Work}),
    #state{dropped_fair = Fair,
           dropped_hard_limit = Hard,
           drops_logged = {_, Fair0, Hard0}} = State,
    %% An idle relay process has no timer, so that it doesn't wake up a scheduler.
    case map_size(Publishers) =:= 0 andalso Fair + Hard =:= Fair0 + Hard0 of
        true -> {noreply, State, hibernate};
        false -> {noreply, start_interval(State)}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

format_status(Status) ->
    maps:update_with(
      state,
      fun(#state{mode = Mode,
                 wait = Wait,
                 publishers = Publishers,
                 delivered = Delivered,
                 dropped_fair = DroppedFair,
                 dropped_hard_limit = DroppedHard}) ->
              #{mode => Mode,
                estimated_wait_ms => erlang:convert_time_unit(Wait, native, millisecond),
                publishers => map_size(Publishers),
                delivered => Delivered,
                dropped_fair => DroppedFair,
                dropped_hard_limit => DroppedHard};
         (Other) ->
              Other
      end, Status).

start_interval(State = #state{interval_timer = undefined}) ->
    State#state{interval_timer = erlang:send_after(?INTERVAL_MS, self(), reset_interval)};
start_interval(State) ->
    State.

maybe_check_mailbox(State = #state{until_check = N,
                                   since_check = T,
                                   check_after = After})
  when N > 0 andalso T < After ->
    State#state{until_check = N - 1};
maybe_check_mailbox(State = #state{max_wait = MaxWait,
                                   hard_limit = Hard,
                                   work = {T1, N1},
                                   previous_work = {T0, N0}}) ->
    {message_queue_len, Len} = process_info(self(), message_queue_len),
    Wait = case N0 + N1 of
               0 -> 0;
               N -> Len * (T0 + T1) div N
           end,
    Mode = if Hard > 0 andalso Len > Hard ->
                  drop_all;
              MaxWait > 0 andalso Wait > MaxWait;
              Hard > 0 andalso Len > Hard div 2 ->
                  fair;
              true ->
                  normal
           end,
    %% Dropping is cheap, so an overloaded process checks before every message
    %% and stops dropping as soon as it's no longer overloaded.
    UntilCheck = case Mode of
                     normal -> ?CHECK_EVERY - 1;
                     _ -> 0
                 end,
    State#state{mode = Mode,
                wait = Wait,
                until_check = UntilCheck,
                since_check = 0}.

drop(_, #state{mode = normal}) ->
    false;
drop(_, #state{mode = drop_all}) ->
    hard_limit;
drop(Publisher, #state{mode = fair,
                       publishers = Publishers,
                       total = Total,
                       wait = Wait,
                       max_wait = MaxWait}) ->
    case Publishers of
        #{Publisher := {Time, _}} when Time * map_size(Publishers) >= Total ->
            fair;
        #{Publisher := _} ->
            false;
        _ when MaxWait > 0 andalso Wait > 10 * MaxWait ->
            fair;
        _ ->
            false
    end.

average_time(Publisher, #state{publishers = Publishers}) ->
    case Publishers of
        #{Publisher := {Time, N}} -> Time div N;
        _ -> 0
    end.

account_delivery(Publisher, Time, State = #state{publishers = Publishers,
                                                 total = Total,
                                                 since_check = Since,
                                                 work = {T, N},
                                                 delivered = Delivered}) ->
    State#state{publishers = add_time(Publisher, Time, Publishers),
                total = Total + Time,
                since_check = Since + Time,
                work = {T + Time, N + 1},
                delivered = Delivered + 1}.

account_drop(Publisher, Reason, Time, State0 = #state{publishers = Publishers,
                                                      total = Total,
                                                      since_check = Since}) ->
    Charged = average_time(Publisher, State0),
    State = State0#state{publishers = add_time(Publisher, Charged, Publishers),
                         total = Total + Charged,
                         since_check = Since + Time},
    count_drop(Reason, State).

add_time(Publisher, Time, Publishers) ->
    case Publishers of
        #{Publisher := {PT, PN}} -> Publishers#{Publisher := {PT + Time, PN + 1}};
        _ -> Publishers#{Publisher => {Time, 1}}
    end.

maybe_log_drops(State = #state{dropped_fair = Fair,
                                dropped_hard_limit = Hard,
                                drops_logged = {Last, Fair0, Hard0}}) ->
    Now = erlang:monotonic_time(second),
    case Fair + Hard > Fair0 + Hard0 andalso
         (Last =:= undefined orelse Now - Last >= ?DROP_LOG_INTERVAL_S) of
        true ->
            Since = case Last of
                        undefined -> "since it started";
                        _ -> io_lib:format("in the last ~b s", [Now - Last])
                    end,
            {registered_name, Name} = process_info(self(), registered_name),
            ?LOG_INFO("MQTT QoS 0 relay process ~ts dropped ~b messages ~ts: ~b while "
                      "its estimated wait was above mqtt.qos0_relay_max_wait_ms and ~b "
                      "while its mailbox was above mqtt.qos0_relay_mailbox_hard_limit",
                      [Name, Fair - Fair0 + Hard - Hard0, Since, Fair - Fair0, Hard - Hard0]),
            State#state{drops_logged = {Now, Fair, Hard}};
        false ->
            State
    end.

count_drop(fair, State = #state{dropped_fair = N}) ->
    State#state{dropped_fair = N + 1};
count_drop(hard_limit, State = #state{dropped_hard_limit = N}) ->
    State#state{dropped_hard_limit = N + 1}.

dropped(Reason) ->
    ok = rabbit_mqtt_qos0_metrics:relay_dropped(Reason),
    rabbit_global_counters:messages_dead_lettered(maxlen, ?QUEUE_TYPE_QOS_0, disabled, 1).

-ifdef(TEST).
%% Returns the decision of `handle_info/2' for each `{Publisher, CostUs}'
%% message in a full mailbox, where delivering a message takes `CostUs'
%% microseconds.
-spec replay([{term(), non_neg_integer()}], non_neg_integer(), non_neg_integer()) ->
    [deliver | fair | hard_limit].
replay(Msgs, MaxWaitMs, HardLimit) ->
    {_, Ref} = spawn_monitor(
                 fun() ->
                         [self() ! M || M <- Msgs],
                         exit({decisions, replay(new_state(MaxWaitMs, HardLimit), [])})
                 end),
    receive
        {'DOWN', Ref, process, _, Reason} ->
            {decisions, Decisions} = Reason,
            Decisions
    end.

replay(State0, Acc) ->
    receive
        {Publisher, CostUs} ->
            State = maybe_check_mailbox(State0),
            case drop(Publisher, State) of
                false ->
                    Cost = erlang:convert_time_unit(CostUs, microsecond, native),
                    replay(account_delivery(Publisher, Cost, State), [deliver | Acc]);
                Reason ->
                    replay(account_drop(Publisher, Reason, 0, State), [Reason | Acc])
            end
    after 0 ->
            lists:reverse(Acc)
    end.
-endif.
