%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Resolution of the pending transactions of a queue that is a Ra machine.
%% The queue asks the transaction log for the outcomes and applies the ones
%% that are decided. It never decides to abort on its own.
-module(rabbit_txn_resolver).

-include_lib("kernel/include/logger.hrl").

-export([resolve/5]).

-define(COMMAND_TIMEOUT, 30_000).

%% Called by the aux handler of the leader with the aux cache of the queue.
%% Machine is the module that builds the `#tx_discharge{}' command.
-spec resolve(ra:server_id(), module(),
              Open :: [rabbit_txn_log:txn_id()],
              Prepared :: [rabbit_txn_log:txn_id()], map()) -> map().
resolve(ServerId, Machine, Open, Prepared, Cache0) ->
    %% Only the log completes a prepared transaction, so we ask about the
    %% prepared ones at most once per interval, with the open ones.
    Now = erlang:monotonic_time(millisecond),
    Interval = application:get_env(rabbit, xa_prepared_resolve_interval, 60_000),
    {TxnIds, Cache} =
        case Prepared =/= [] andalso
             Now - maps:get(prepared_resolved_at, Cache0, Now - Interval) >= Interval of
            true -> {Open ++ Prepared, Cache0#{prepared_resolved_at => Now}};
            false -> {Open, Cache0}
        end,
    %% One resolver at a time. The next tick asks again.
    case TxnIds =/= [] andalso
         not is_alive(maps:get(txn_resolver, Cache0, undefined)) of
        true ->
            Cache#{txn_resolver => spawn_resolver(ServerId, Machine, Open, TxnIds)};
        false ->
            Cache0
    end.

spawn_resolver(ServerId, Machine, Open, TxnIds) ->
    spawn(fun() ->
                  case rabbit_txn_coordinator:resolve(TxnIds) of
                      {ok, Resolutions} ->
                          maps:foreach(
                            fun(TxnId, committed) ->
                                    discharge(ServerId, Machine, TxnId, commit);
                               (TxnId, unknown) ->
                                    discharge(ServerId, Machine, TxnId, abort);
                               (_TxnId, open) ->
                                    ok;
                               (TxnId, prepared) ->
                                    %% The owner went down after the log stored
                                    %% the prepare record, but before the queue
                                    %% applied its prepare.
                                    case lists:member(TxnId, Open) of
                                        true -> prepare(ServerId, Machine, TxnId);
                                        false -> ok
                                    end
                            end, Resolutions);
                      {error, Reason} ->
                          ?LOG_DEBUG("~ts: failed to resolve transactions ~tp: ~tp",
                                     [?MODULE, TxnIds, Reason])
                  end
          end).

discharge(ServerId, Machine, TxnId, Outcome) ->
    command(ServerId, Machine:make_tx_discharge(TxnId, Outcome)).

prepare(ServerId, Machine, TxnId) ->
    command(ServerId, Machine:make_tx_prepare(TxnId)).

command(ServerId, Cmd) ->
    case ra:process_command(ServerId, Cmd, ?COMMAND_TIMEOUT) of
        {ok, _Reply, _Leader} ->
            ok;
        Err ->
            ?LOG_DEBUG("~ts: failed to apply ~W: ~tp", [?MODULE, Cmd, 5, Err])
    end.

is_alive(Pid) when is_pid(Pid) ->
    is_process_alive(Pid);
is_alive(undefined) ->
    false.
