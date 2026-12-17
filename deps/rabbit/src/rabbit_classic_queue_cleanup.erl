%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(rabbit_classic_queue_cleanup).

-behaviour(gen_server).

-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").
-include_lib("khepri/include/khepri.hrl").

-export([start_link/0, can_declare/1, schedule/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-ifdef(TEST).
-export([delete_records/1]).
-endif.

-rabbit_boot_step(
   {?MODULE,
    [{description, "Classic queue: clean up timed out declarations"},
     {mfa, {rabbit_sup, start_restartable_child, [?MODULE]}},
     {requires, rabbit_event},
     {enables, recovery}]}).

-define(PENDING_LIMIT, 10_000).
-define(RETRY_INTERVAL, 1000).

start_link() ->
    %% The supervisor owns the table so that it survives worker restarts.
    _ = case ets:whereis(?MODULE) of
            undefined -> ets:new(?MODULE, [named_table, public, bag]);
            _ -> ok
        end,
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec can_declare(rabbit_amqqueue:name()) -> boolean().
can_declare(Name) ->
    not ets:member(?MODULE, Name) andalso
    ets:info(?MODULE, size) < ?PENDING_LIMIT.

-spec schedule(rabbit_amqqueue:name(), pid()) -> ok.
schedule(Name, Pid) ->
    true = ets:insert(?MODULE, {Name, Pid}),
    gen_server:cast(?MODULE, cleanup).

init([]) ->
    {ok, undefined, retry_timeout()}.

handle_call(_Request, _From, State) ->
    {reply, {error, unsupported}, State, retry_timeout()}.

handle_cast(cleanup, State) ->
    {noreply, State, 0}.

handle_info(timeout, State) ->
    %% Take the snapshot first: an entry added during the fence needs
    %% another fence.
    Pending = ets:tab2list(?MODULE),
    case rabbit_khepri:fence(khepri_app:get_default_timeout()) of
        ok ->
            delete_records(Pending);
        {error, _} ->
            ok
    end,
    {noreply, State, retry_timeout()};
handle_info({ra_event, _, _} = RaEvent, State) ->
    _ = handle_replies(RaEvent, #{}, []),
    {noreply, State, retry_timeout()};
handle_info(_Msg, State) ->
    {noreply, State, retry_timeout()}.

retry_timeout() ->
    case ets:info(?MODULE, size) of
        0 -> infinity;
        _ -> ?RETRY_INTERVAL
    end.

delete_records(Pending) ->
    Requests = maps:from_list(
                 [{send_delete(Entry), Entry} || Entry <- Pending]),
    Deadline = erlang:monotonic_time(millisecond) +
               khepri_app:get_default_timeout(),
    Completed = await_deletes(Requests, Deadline, []),
    release_entries(Completed).

release_entries([]) ->
    ok;
release_entries(Entries) ->
    %% The Ra leader can acknowledge a delete before the local follower
    %% applies it.
    case rabbit_khepri:fence(khepri_app:get_default_timeout()) of
        ok ->
            lists:foreach(
              fun(Entry) -> ets:delete_object(?MODULE, Entry) end, Entries);
        {error, _} ->
            ok
    end.

send_delete({Name, Pid}) ->
    Correlation = make_ref(),
    ok = rabbit_db_queue:delete_if_async(Name, conditions(Pid), Correlation),
    Correlation.

await_deletes(Requests, _Deadline, Completed) when map_size(Requests) =:= 0 ->
    Completed;
await_deletes(Requests, Deadline, Completed) ->
    Timeout = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {ra_event, _, _} = RaEvent ->
            {Requests1, Completed1} = handle_replies(
                                        RaEvent, Requests, Completed),
            await_deletes(Requests1, Deadline, Completed1)
    after Timeout ->
              Completed
    end.

handle_replies(RaEvent, Requests, Completed) ->
    lists:foldl(fun handle_reply/2, {Requests, Completed},
                rabbit_khepri:handle_async_ret(RaEvent)).

handle_reply({Correlation, {error, _}}, {Requests, Completed}) ->
    {maps:remove(Correlation, Requests), Completed};
handle_reply({Correlation, {ok, _} = Ret}, {Requests, Completed}) ->
    %% Only the original reply contains the deleted bindings, even if a
    %% retry has already completed.
    try rabbit_amqqueue:internal_delete_if_ret(Ret, ?INTERNAL_USER) of
        ok ->
            case maps:take(Correlation, Requests) of
                {Entry, Requests1} -> {Requests1, [Entry | Completed]};
                error -> {Requests, Completed}
            end
    catch
        Class:Reason:Stacktrace ->
            ?LOG_WARNING("Failed to process a classic queue deletion: "
                         "~tp:~tP~n~tP",
                         [Class, Reason, ?FORMAT_DEPTH_LIMIT, Stacktrace, 30]),
            {maps:remove(Correlation, Requests), Completed}
    end.

conditions(Pid) ->
    [#if_data_matches{pattern = amqqueue:pattern_match_on_pid(Pid)}].
