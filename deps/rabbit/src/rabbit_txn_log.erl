%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% The transaction log records whether an AMQP 1.0 local transaction
%% committed. Writing the commit record is the atomic commit point.
%% A transaction the log has no record of is treated as aborted.
%%
%% This module defines the behaviour of a transaction log implementation.
%% `rabbit_txn_coordinator' dispatches to the registered implementation;
%% callers never depend on how the implementation stores its records.
-module(rabbit_txn_log).

-export_type([txn_id/0,
              meta/0,
              xid/0,
              scope/0,
              resolution/0]).

-type txn_id() :: binary().

%% An XA branch identifier
-type xid() :: {FormatId :: integer(),
                GlobalTransactionId :: binary(),
                BranchQualifier :: binary()}.

-type meta() :: #{vhost := rabbit_types:vhost(),
                  username := rabbit_types:username(),
                  container_id := binary()}.

%% The virtual host and the user of the session that completes an XA branch.
-type scope() :: {rabbit_types:vhost(), rabbit_types:username()}.

%% `unknown` lets a participant abort pending work. A completed commit may
%% also have been forgotten, so it does not prove rollback to the controller.
-type resolution() :: committed | prepared | open | unknown.

%% Adds an open record owned by Owner and monitors Owner.
%% Blocks until the record has been written.
-callback declare(Owner :: pid(), meta()) ->
    {ok, txn_id()} | {error, term()}.

%% XA support is optional. An implementation that exports the callbacks
%% below, and `declare/3', supports XA branches.

%% As declare/2 for an XA branch. The Xid is unique per virtual host.
-callback declare(Owner :: pid(), meta(), xid()) ->
    {ok, txn_id()} | {error, duplicate_xid | term()}.

%% Moves an open record to prepared and stores the participants. A prepared
%% record survives its owner and is never timed out.
-callback prepare(txn_id(), Participants :: [rabbit_amqqueue:name()]) ->
    ok | {error, unknown_id | committed | term()}.

%% Moves a prepared or heuristically committed record to committed. Returns
%% `committed' for a record that was committed already, for example by a retry.
-callback xa_commit(scope(), xid()) ->
    {ok | committed, txn_id(), [rabbit_amqqueue:name()]} |
    {error, not_prepared | heuristic_rollback | unauthorized | unknown_id | term()}.

%% Deletes an open or prepared record.
-callback xa_rollback(scope(), xid()) ->
    {ok, txn_id(), [rabbit_amqqueue:name()]} |
    {error, committed | heuristic_rollback | heuristic_commit | unauthorized |
            unknown_id | term()}.

-callback xa_forget(scope(), xid()) ->
    ok | {error, not_heuristic | unauthorized | unknown_id | term()}.

%% Returns up to Max prepared Xids after StartAfter, in Xid order, and whether
%% there are more. Must be a consistent read.
-callback xa_recover(scope(), StartAfter :: undefined | xid(), Max :: pos_integer()) ->
    {ok, [xid()], More :: boolean()} | {error, term()}.

-optional_callbacks([declare/3,
                     prepare/2,
                     xa_commit/2,
                     xa_rollback/2,
                     xa_forget/2,
                     xa_recover/3]).

%% Moves an open record to committed. This is the atomic commit point.
%% Idempotent: returns ok for a record that is already committed.
-callback commit(txn_id(), Participants :: [rabbit_amqqueue:name()]) ->
    ok | {error, unknown_id | term()}.

%% Deletes the record. Returns without waiting for the log.
-callback forget(txn_id()) -> ok.

%% Must be a consistent read: a lagging replica could answer `unknown' for
%% a transaction that committed.
-callback resolve([txn_id()]) ->
    {ok, #{txn_id() => resolution()}} | {error, term()}.
