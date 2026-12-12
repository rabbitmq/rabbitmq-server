%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(unit_fifo_client_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

all() ->
    [
     return_accumulation_is_not_quadratic,
     discard_accumulation_is_not_quadratic,
     return_and_discard_accumulation_preserves_order,
     credit_rejects_non_boolean_drain,
     discharge_retries_without_leader,
     discharge_retries_without_reply,
     discharge_retries_another_member,
     discharge_retry_to_follower_keeps_sequence
    ].

%% While a consumer is over the soft limit, return/3 and discard/3 stash
%% message ids into the client's own unsent_commands map instead of
%% sending them immediately. Each call must cost O(length(MsgIds)), not
%% O(length(already-accumulated ids)): a client that nacks one message at
%% a time for the whole session must not turn its own client-side state
%% into a quadratic-time structure.
return_accumulation_is_not_quadratic(_Config) ->
    accumulation_is_not_quadratic(return).

discard_accumulation_is_not_quadratic(_Config) ->
    accumulation_is_not_quadratic(discard).

accumulation_is_not_quadratic(Fun) ->
    ServerId = {unit_fifo_client_SUITE_fake_server, node()},
    State0 = rabbit_fifo_client:init([ServerId], 0),
    %% SoftLimit = 0 means the very next command already exceeds it,
    %% flipping the client into the "slow" accumulation path.
    {State1, []} = rabbit_fifo_client:settle(<<"tag">>, [0], State0),

    N = 150_000,
    {Time, _State2} =
        timer:tc(
          fun () ->
                  lists:foldl(
                    fun (I, State) ->
                            {S, []} = rabbit_fifo_client:Fun(<<"tag">>, [I], State),
                            S
                    end, State1, lists:seq(1, N))
          end),
    ct:pal("~b calls to ~p/3 while slow took ~b us", [N, Fun, Time]),
    %% O(n) accumulation comfortably finishes within a second; the
    %% quadratic bug did not for the same N on ordinary hardware.
    ?assert(Time < 1_000_000).

%% rabbit_fifo relies on a #return{}/#discard{} command's msg_ids order to
%% redeliver and dead-letter messages in the order they were returned or
%% discarded (see rabbit_fifo:return_multiple/8, discard_or_dead_letter/4).
%% Accumulating cheaply while slow must not scramble that order across
%% separate return/3 or discard/3 calls.
return_and_discard_accumulation_preserves_order(_Config) ->
    %% #return{} and #discard{} are {Tag, ConsumerKey, MsgIds} tuples;
    %% neither record is exported via a shared header, so msg_ids is read
    %% positionally here.
    order_is_preserved(return, 3),
    order_is_preserved(discard, 3).

order_is_preserved(Fun, MsgIdsFieldPos) ->
    Name = list_to_atom(
             "unit_fifo_client_SUITE_order_test_" ++ atom_to_list(Fun)),
    true = register(Name, self()),
    ServerId = {Name, node()},
    State0 = rabbit_fifo_client:init([ServerId], 0),
    {State1, []} = rabbit_fifo_client:settle(<<"tag">>, [0], State0),
    flush_gen_casts(),

    Other = case Fun of return -> discard; discard -> return end,
    {State2, []} = rabbit_fifo_client:Fun(<<"tag">>, [1, 2], State1),
    {State3, []} = rabbit_fifo_client:settle(<<"tag">>, [10], State2),
    {State4, []} = rabbit_fifo_client:Other(<<"tag">>, [11], State3),
    {State5, []} = rabbit_fifo_client:Fun(<<"tag">>, [3, 4], State4),
    %% modify/6 always flushes pending settles/returns/discards first.
    {_State6, []} = rabbit_fifo_client:modify(<<"tag">>, [5], false, false,
                                               #{}, State5),

    Cmds = [receive_command() || _ <- [settle, return, discard]],
    true = unregister(Name),
    ?assertEqual([10], element(MsgIdsFieldPos, lists:keyfind(settle, 1, Cmds))),
    ?assertEqual([11], element(MsgIdsFieldPos, lists:keyfind(Other, 1, Cmds))),
    ?assertEqual([1, 2, 3, 4],
                 element(MsgIdsFieldPos, lists:keyfind(Fun, 1, Cmds))).

receive_command() ->
    receive
        {'$gen_cast', {command, _Priority, {'$usr', Cmd, _Mode}}} ->
            Cmd
    after 1000 ->
            exit(command_not_sent)
    end.

flush_gen_casts() ->
    receive
        {'$gen_cast', _} -> flush_gen_casts()
    after 0 ->
            ok
    end.

credit_rejects_non_boolean_drain(_Config) ->
    ServerId = {unit_fifo_client_SUITE_fake_server, node()},
    State = rabbit_fifo_client:init([ServerId], 0),
    ?assertError(function_clause,
                 rabbit_fifo_client:credit(<<"tag">>, 0, 1, {ubyte, 1}, State)).

discharge_retries_without_leader(_Config) ->
    discharge_retries(true).

discharge_retries_without_reply(_Config) ->
    discharge_retries(false).

discharge_retries(Rejected) ->
    true = register(?MODULE, self()),
    Server = {?MODULE, node()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"q">>),
    TxnId = <<"txn">>,
    State0 = rabbit_fifo_client:init([Server]),
    {State1, []} = rabbit_fifo_client:discharge_txn(QName, TxnId, commit, State0),
    {Seq0, Cmd} = receive_correlated_command(),
    State2 = case Rejected of
                 true ->
                     {ok, S, []} = rabbit_fifo_client:handle_ra_event(
                                     QName, Server, {rejected, {not_leader, undefined, Seq0}}, State1),
                     S;
                 false -> State1
             end,
    State3 = receive_retry(QName, Server, State2),
    {Seq0, Cmd} = receive_correlated_command(),
    ?assertEqual(1, rabbit_fifo_client:pending_size(State3)),
    {ok, State4, []} = rabbit_fifo_client:handle_ra_event(
                        QName, Server, {rejected, {not_leader, undefined, Seq0}}, State3),
    {ok, State5, [{txn_discharged, QName, TxnId}]} =
        rabbit_fifo_client:handle_ra_event(QName, Server, {applied, [{Seq0, ok}]}, State4),
    State6 = receive_retry(QName, Server, State5),
    ?assertEqual(0, rabbit_fifo_client:pending_size(State6)),
    receive
        {'$gen_cast', {command, _, _}} -> ct:fail(command_already_applied)
    after 0 ->
              ok
    end,
    true = unregister(?MODULE).

discharge_retries_another_member(_Config) ->
    true = register(?MODULE, self()),
    Missing = {missing_txn_server, node()},
    Server = {?MODULE, node()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"q">>),
    TxnId = <<"txn">>,
    State0 = rabbit_fifo_client:init([Missing, Server]),
    {State1, []} = rabbit_fifo_client:discharge_txn(QName, TxnId, commit, State0),
    State2 = receive_retry(QName, Missing, State1),
    {Seq, Cmd} = receive_correlated_command(),
    ?assertEqual(rabbit_fifo:make_tx_discharge(TxnId, commit), Cmd),
    {ok, State3, [{txn_discharged, QName, TxnId}]} =
        rabbit_fifo_client:handle_ra_event(QName, Server, {applied, [{Seq, ok}]}, State2),
    State4 = receive_retry(QName, Server, State3),
    ?assertEqual(0, rabbit_fifo_client:pending_size(State4)),
    true = unregister(?MODULE).

%% A leader that applies the discharge after the retry is still heard.
discharge_retry_to_follower_keeps_sequence(_Config) ->
    true = register(?MODULE, self()),
    Self = self(),
    Forwarder = spawn_link(fun() -> forward(Self) end),
    true = register(follower_txn_server, Forwarder),
    Leader = {?MODULE, node()},
    Follower = {follower_txn_server, node()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"q">>),
    TxnId = <<"txn">>,
    State0 = rabbit_fifo_client:init([Leader, Follower]),
    {State1, []} = rabbit_fifo_client:discharge_txn(QName, TxnId, commit, State0),
    {Seq0, Cmd} = receive_correlated_command(),
    {ok, State2, []} = rabbit_fifo_client:handle_ra_event(
                         QName, Follower, {rejected, {not_leader, Leader, Seq0}}, State1),
    {Seq, Cmd} = receive_correlated_command(),
    State3 = receive_retry(QName, Leader, State2),
    receive
        {follower, {'$gen_cast', {command, normal, {'$usr', Cmd, {notify, Seq, _}}}}} -> ok
    after 1000 ->
              ct:fail(command_not_retried)
    end,
    {ok, State4, []} = rabbit_fifo_client:handle_ra_event(
                         QName, Follower, {rejected, {not_leader, Leader, Seq}}, State3),
    receive
        {'$gen_cast', {command, _, _}} -> ct:fail(command_resent)
    after 0 ->
              ok
    end,
    {ok, State5, [{txn_discharged, QName, TxnId}]} =
        rabbit_fifo_client:handle_ra_event(QName, Leader, {applied, [{Seq, ok}]}, State4),
    ?assertEqual(0, rabbit_fifo_client:pending_size(State5)),
    unlink(Forwarder),
    exit(Forwarder, kill),
    true = unregister(?MODULE).

forward(Pid) ->
    receive
        Msg -> Pid ! {follower, Msg},
               forward(Pid)
    end.

receive_correlated_command() ->
    receive
        {'$gen_cast', {command, normal, {'$usr', Cmd, {notify, Seq, _}}}} ->
            {Seq, Cmd}
    after 1000 ->
              ct:fail(command_not_sent)
    end.

receive_retry(QName, Server, State0) ->
    receive
        {'$gen_cast', {queue_event, QName, {Server, Event}}} ->
            {ok, State, []} = rabbit_fifo_client:handle_ra_event(QName, Server, Event, State0),
            State
    after 1000 ->
              ct:fail(command_not_retried)
    end.
