%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(pmon_SUITE).

-include_lib("stdlib/include/assert.hrl").

-export([suite/0, all/0, hidden/1, visible/1, disconnected/1]).
-export([check_peer/2]).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [hidden, visible, disconnected].

hidden(_) ->
    run_check(hidden, ["-hidden"]).

visible(_) ->
    run_check(visible, []).

disconnected(_) ->
    run_check(disconnected, ["-hidden"]).

run_check(Case, Args) ->
    Paths = ["-pa", filename:dirname(code:which(?MODULE)),
             filename:dirname(code:which(pmon))],
    with_peer(Paths, fun(Observer, _) ->
        with_peer(Args, fun(_, Node) ->
            peer:call(Observer, ?MODULE, check_peer, [Case, Node], 10000)
        end)
    end).

with_peer(Args, Check) ->
    {ok, Peer, Node} = peer:start_link(#{
        name => peer:random_name(),
        host => "localhost",
        longnames => false,
        connection => standard_io,
        args => Args
    }),
    try
        Check(Peer, Node)
    after
        peer:stop(Peer)
    end.

check_peer(Case, Node) ->
    true = net_kernel:connect_node(Node),
    Pid = spawn(Node, timer, sleep, [infinity]),
    case Case of
        disconnected ->
            true = erlang:disconnect_node(Node),
            check_disconnected(Pid);
        Visibility ->
            ?assert(lists:member(Node, nodes(Visibility))),
            check_monitor(Pid)
    end.

check_disconnected(Pid) ->
    State = pmon:monitor(Pid, pmon:new()),
    ?assert(pmon:is_empty(State)),
    ?assertNot(lists:member(node(Pid), nodes(connected))),
    receive
        {'DOWN', fake_ref, process, Pid, nodedown} -> ok
    after 0 ->
        ct:fail(missing_nodedown)
    end.

check_monitor(Pid) ->
    State = pmon:monitor(Pid, pmon:new()),
    ?assert(pmon:is_monitored(Pid, State)),
    exit(Pid, kill),
    receive
        {'DOWN', Ref, process, Pid, Reason} ->
            ?assert(is_reference(Ref)),
            ?assertEqual(killed, Reason)
    after 5000 ->
        ct:fail(missing_down)
    end.
