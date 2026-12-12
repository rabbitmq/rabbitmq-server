%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% An in-memory transaction log for tests.
%%
%% It keeps its records in a single globally registered process, so it does
%% not survive restarts of the node it runs on. After a restart it would
%% answer `unknown' for transactions that committed. Only use it in tests
%% that do not restart that node.
-module(rabbit_txn_log_mem).

-behaviour(rabbit_txn_log).
-behaviour(gen_server).

%% test API
-export([start/0,
         stop/0,
         register/0,
         unregister/0,
         records/0]).

%% rabbit_txn_log callbacks
-export([declare/2,
         declare/3,
         prepare/2,
         xa_commit/2,
         xa_rollback/2,
         xa_forget/2,
         xa_recover/3,
         commit/2,
         forget/1,
         resolve/1]).

%% gen_server callbacks
-export([init/1,
         handle_call/3,
         handle_cast/2,
         handle_info/2]).

-define(SERVER, {global, ?MODULE}).
-define(TICK_MS, 500).

-record(rec, {owner :: pid(),
              status = open :: open | prepared | committed,
              xid :: undefined | rabbit_txn_log:xid(),
              participants = [] :: [rabbit_amqqueue:name()],
              owner_down = false :: boolean(),
              declared_at :: integer(),
              meta :: rabbit_txn_log:meta(),
              committed_at :: undefined | integer(),
              pending = [] :: [rabbit_amqqueue:name()]}).

%% Not linked to the caller, which is usually a short-lived RPC process.
start() ->
    case gen_server:start(?SERVER, ?MODULE, [], []) of
        {ok, _Pid} ->
            ok;
        {error, {already_started, _Pid}} ->
            ok
    end.

stop() ->
    gen_server:stop(?SERVER).

%% Must be called on every node that runs AMQP sessions or queues.
register() ->
    rabbit_txn_coordinator:register(?MODULE).

unregister() ->
    rabbit_txn_coordinator:unregister(?MODULE).

records() ->
    gen_server:call(?SERVER, records).

declare(Owner, Meta) ->
    call({declare, Owner, Meta, undefined}).

declare(Owner, Meta, Xid) ->
    call({declare, Owner, Meta, Xid}).

prepare(TxnId, Participants) ->
    call({prepare, TxnId, Participants}).

xa_commit(Scope, Xid) ->
    call({xa_commit, Scope, Xid}).

xa_rollback(Scope, Xid) ->
    call({xa_rollback, Scope, Xid}).

xa_forget(Scope, Xid) ->
    call({xa_forget, Scope, Xid}).

xa_recover(Scope, StartAfter, Max) ->
    call({xa_recover, Scope, StartAfter, Max}).

commit(TxnId, Participants) ->
    call({commit, TxnId, Participants}).

forget(TxnId) ->
    gen_server:cast(?SERVER, {forget, TxnId}).

resolve(TxnIds) ->
    call({resolve, TxnIds}).

call(Request) ->
    try gen_server:call(?SERVER, Request)
    catch exit:Reason ->
              {error, Reason}
    end.

init([]) ->
    _ = erlang:send_after(?TICK_MS, self(), tick),
    {ok, #{}}.

handle_call({declare, Owner, Meta, Xid}, _From, Records) ->
    case Xid =/= undefined andalso
         find_xid(maps:get(vhost, Meta), Xid, Records) =/= error of
        true ->
            {reply, {error, duplicate_xid}, Records};
        false ->
            TxnId = crypto:strong_rand_bytes(24),
            _ = erlang:monitor(process, Owner),
            Rec = #rec{owner = Owner,
                       xid = Xid,
                       declared_at = erlang:system_time(millisecond),
                       meta = Meta},
            {reply, {ok, TxnId}, Records#{TxnId => Rec}}
    end;
handle_call({prepare, TxnId, Participants}, _From, Records) ->
    case Records of
        #{TxnId := #rec{status = open} = Rec} ->
            {reply, ok, Records#{TxnId := Rec#rec{status = prepared,
                                                  participants = Participants}}};
        #{TxnId := #rec{status = prepared}} ->
            {reply, ok, Records};
        #{TxnId := #rec{status = committed}} ->
            {reply, {error, committed}, Records};
        _ ->
            {reply, {error, unknown_id}, Records}
    end;
handle_call({xa_commit, Scope, Xid}, _From, Records) ->
    case find_xid(Scope, Xid, Records) of
        {ok, TxnId, #rec{status = prepared, participants = Ps} = Rec} ->
            {reply, {ok, TxnId, Ps},
             Records#{TxnId := Rec#rec{status = committed,
                                       committed_at = erlang:system_time(millisecond),
                                       pending = Ps}}};
        {ok, TxnId, #rec{status = committed, pending = Pending}} ->
            {reply, {committed, TxnId, Pending}, Records};
        {ok, _TxnId, #rec{status = open}} ->
            {reply, {error, not_prepared}, Records};
        {error, _} = Err ->
            {reply, Err, Records}
    end;
handle_call({xa_rollback, Scope, Xid}, _From, Records) ->
    case find_xid(Scope, Xid, Records) of
        {ok, TxnId, #rec{status = Status, participants = Ps}}
          when Status =:= open orelse Status =:= prepared ->
            {reply, {ok, TxnId, Ps}, maps:remove(TxnId, Records)};
        {ok, _TxnId, #rec{status = committed}} ->
            {reply, {error, committed}, Records};
        {error, _} = Err ->
            {reply, Err, Records}
    end;
handle_call({xa_forget, Scope, Xid}, _From, Records) ->
    case find_xid(Scope, Xid, Records) of
        {ok, _TxnId, _Rec} ->
            %% This implementation does not complete branches heuristically.
            {reply, {error, not_heuristic}, Records};
        {error, _} = Err ->
            {reply, Err, Records}
    end;
handle_call({xa_recover, {Vhost, Username}, StartAfter, Max}, _From, Records) ->
    Xids = lists:sort([Xid || _ := #rec{status = prepared,
                                        xid = Xid,
                                        meta = #{vhost := V, username := U}} <- Records,
                              V =:= Vhost, U =:= Username,
                              StartAfter =:= undefined orelse Xid > StartAfter]),
    {Page, Rest} = case length(Xids) > Max of
                       true -> lists:split(Max, Xids);
                       false -> {Xids, []}
                   end,
    {reply, {ok, Page, Rest =/= []}, Records};
handle_call({commit, TxnId, Participants}, _From, Records) ->
    case Records of
        #{TxnId := #rec{status = open} = Rec} ->
            {reply, ok, Records#{TxnId := Rec#rec{status = committed,
                                                  participants = Participants,
                                                  committed_at = erlang:system_time(millisecond),
                                                  pending = Participants}}};
        #{TxnId := #rec{status = committed}} ->
            {reply, ok, Records};
        _ ->
            {reply, {error, unknown_id}, Records}
    end;
handle_call({resolve, TxnIds}, _From, Records) ->
    Resolutions = maps:from_list(
                    [{TxnId, case Records of
                                 #{TxnId := #rec{status = Status}} -> Status;
                                 _ -> unknown
                             end} || TxnId <- TxnIds]),
    {reply, {ok, Resolutions}, Records};
handle_call(records, _From, Records) ->
    Reply = maps:map(fun(_, #rec{status = Status,
                                 xid = Xid,
                                 participants = Participants,
                                 owner = Owner,
                                 owner_down = OwnerDown,
                                 meta = Meta,
                                 pending = Pending}) ->
                             #{status => Status,
                               xid => Xid,
                               participants => Participants,
                               owner => Owner,
                               owner_down => OwnerDown,
                               meta => Meta,
                               pending => Pending}
                     end, Records),
    {reply, Reply, Records}.

handle_cast({forget, TxnId}, Records) ->
    {noreply, maps:remove(TxnId, Records)}.

handle_info({'DOWN', _Ref, process, _Pid, noconnection}, Records) ->
    %% The owner may still be alive. The timeout covers a node
    %% that never comes back.
    {noreply, Records};
handle_info({'DOWN', _Ref, process, Pid, _Reason}, Records) ->
    {noreply, maps:filtermap(fun(_, #rec{owner = P, status = open}) when P =:= Pid ->
                                     false;
                                (_, #rec{owner = P} = Rec) when P =:= Pid ->
                                     {true, Rec#rec{owner_down = true}};
                                (_, _) ->
                                     true
                             end, Records)};
handle_info(tick, Records) ->
    _ = erlang:send_after(?TICK_MS, self(), tick),
    Timeout = rabbit_txn_coordinator:timeout(),
    Now = erlang:system_time(millisecond),
    {noreply, maps:filter(fun(_, #rec{status = open, declared_at = At}) ->
                                  Now - At < Timeout;
                             (_, _) ->
                                  true
                          end, Records)}.

%% Finds an XA branch by Xid. Scope is either a virtual host, or a virtual
%% host and a user name, which must match the user of the record.
find_xid({Vhost, Username}, Xid, Records) ->
    case find_xid(Vhost, Xid, Records) of
        {ok, _, #rec{meta = #{username := Username}}} = Found ->
            Found;
        {ok, _, _} ->
            {error, unauthorized};
        error ->
            {error, unknown_id}
    end;
find_xid(Vhost, Xid, Records) ->
    case [{TxnId, Rec} || TxnId := #rec{xid = X, meta = #{vhost := V}} = Rec <- Records,
                          X =:= Xid, V =:= Vhost] of
        [{TxnId, Rec}] -> {ok, TxnId, Rec};
        [] -> error
    end.
