%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Entry point for AMQP 1.0 transaction coordination. The AMQP session drives
%% each transaction; this module dispatches to the registered
%% `rabbit_txn_log' implementation, which records the commit decision.
-module(rabbit_txn_coordinator).

-export([register/1,
         unregister/1,
         implementation/0,
         is_enabled/0,
         declare/2,
         declare/3,
         supports_xa/0,
         prepare/2,
         xa_commit/2,
         xa_rollback/2,
         xa_forget/2,
         xa_recover/3,
         commit/2,
         forget/1,
         resolve/1,
         timeout/0]).

-define(PT_KEY, ?MODULE).
-define(DEFAULT_TIMEOUT_MS, 1_800_000).

-spec register(module()) -> ok.
register(Mod) when is_atom(Mod) ->
    persistent_term:put(?PT_KEY, Mod).

-spec unregister(module()) -> ok.
unregister(Mod) when is_atom(Mod) ->
    case implementation() of
        Mod ->
            _ = persistent_term:erase(?PT_KEY),
            ok;
        _ ->
            ok
    end.

-spec implementation() -> module() | undefined.
implementation() ->
    persistent_term:get(?PT_KEY, undefined).

%% Whether a coordinator attach can be accepted.
-spec is_enabled() -> boolean().
is_enabled() ->
    implementation() =/= undefined andalso
    rabbit_feature_flags:is_enabled('rabbitmq_5.0.0').

-spec declare(pid(), rabbit_txn_log:meta()) ->
    {ok, rabbit_txn_log:txn_id()} | {error, term()}.
declare(Owner, Meta) ->
    with_implementation(fun(Mod) -> Mod:declare(Owner, Meta) end).

-spec declare(pid(), rabbit_txn_log:meta(), rabbit_txn_log:xid()) ->
    {ok, rabbit_txn_log:txn_id()} | {error, term()}.
declare(Owner, Meta, Xid) ->
    with_implementation(fun(Mod) -> Mod:declare(Owner, Meta, Xid) end).

%% Whether the registered implementation supports XA branches.
-spec supports_xa() -> boolean().
supports_xa() ->
    case implementation() of
        undefined ->
            false;
        Mod ->
            _ = code:ensure_loaded(Mod),
            erlang:function_exported(Mod, prepare, 2) andalso
            erlang:function_exported(Mod, declare, 3) andalso
            erlang:function_exported(Mod, xa_commit, 2) andalso
            erlang:function_exported(Mod, xa_rollback, 2) andalso
            erlang:function_exported(Mod, xa_forget, 2) andalso
            erlang:function_exported(Mod, xa_recover, 3)
    end.

-spec prepare(rabbit_txn_log:txn_id(), [rabbit_amqqueue:name()]) ->
    ok | {error, unknown_id | term()}.
prepare(TxnId, Participants) ->
    with_implementation(fun(Mod) -> Mod:prepare(TxnId, Participants) end).

-spec xa_commit(rabbit_txn_log:scope(), rabbit_txn_log:xid()) ->
    {ok | committed, rabbit_txn_log:txn_id(), [rabbit_amqqueue:name()]} |
    {error, term()}.
xa_commit(Scope, Xid) ->
    with_implementation(fun(Mod) -> Mod:xa_commit(Scope, Xid) end).

-spec xa_rollback(rabbit_txn_log:scope(), rabbit_txn_log:xid()) ->
    {ok, rabbit_txn_log:txn_id(), [rabbit_amqqueue:name()]} | {error, term()}.
xa_rollback(Scope, Xid) ->
    with_implementation(fun(Mod) -> Mod:xa_rollback(Scope, Xid) end).

-spec xa_forget(rabbit_txn_log:scope(), rabbit_txn_log:xid()) ->
    ok | {error, term()}.
xa_forget(Scope, Xid) ->
    with_implementation(fun(Mod) -> Mod:xa_forget(Scope, Xid) end).

-spec xa_recover(rabbit_txn_log:scope(), undefined | rabbit_txn_log:xid(), pos_integer()) ->
    {ok, [rabbit_txn_log:xid()], boolean()} | {error, term()}.
xa_recover(Scope, StartAfter, Max) ->
    with_implementation(fun(Mod) -> Mod:xa_recover(Scope, StartAfter, Max) end).

-spec commit(rabbit_txn_log:txn_id(), [rabbit_amqqueue:name()]) ->
    ok | {error, unknown_id | term()}.
commit(TxnId, Participants) ->
    with_implementation(fun(Mod) -> Mod:commit(TxnId, Participants) end).

-spec forget(rabbit_txn_log:txn_id()) -> ok.
forget(TxnId) ->
    case with_implementation(fun(Mod) -> Mod:forget(TxnId) end) of
        ok ->
            ok;
        {error, no_implementation} ->
            %% Without an implementation there is no record to delete.
            ok
    end.

-spec resolve([rabbit_txn_log:txn_id()]) ->
    {ok, #{rabbit_txn_log:txn_id() => rabbit_txn_log:resolution()}} | {error, term()}.
resolve(TxnIds) ->
    with_implementation(fun(Mod) -> Mod:resolve(TxnIds) end).

%% How long a transaction may stay open. The log aborts open
%% transactions older than this, and participant queues ask the log
%% about pending transactions older than this.
-spec timeout() -> pos_integer().
timeout() ->
    application:get_env(rabbit, amqp_transaction_timeout, ?DEFAULT_TIMEOUT_MS).

with_implementation(Fun) ->
    case implementation() of
        undefined ->
            {error, no_implementation};
        Mod ->
            Fun(Mod)
    end.
