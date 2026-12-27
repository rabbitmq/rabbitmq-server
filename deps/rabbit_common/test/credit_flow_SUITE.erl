%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(credit_flow_SUITE).

-include_lib("eunit/include/eunit.hrl").

-export([all/0,
         unblock_releases_all_blocks/1,
         bump_releases_all_blocks/1,
         peer_down_releases_all_blocks/1,
         peer_down_preserves_other_blocks/1]).

all() ->
    [unblock_releases_all_blocks,
     bump_releases_all_blocks,
     peer_down_releases_all_blocks,
     peer_down_preserves_other_blocks].

unblock_releases_all_blocks(_Config) ->
    credit_flow:block(queue_name),
    credit_flow:block(queue_name),
    assert_deferred_credit(fun() -> credit_flow:unblock(queue_name) end).

bump_releases_all_blocks(_Config) ->
    Peer = group_leader(),
    credit_flow:send(Peer, {1, 1}),
    credit_flow:block(Peer),
    assert_deferred_credit(fun() -> credit_flow:handle_bump_msg({Peer, 1}) end).

peer_down_releases_all_blocks(_Config) ->
    Peer = group_leader(),
    credit_flow:send(Peer, {1, 1}),
    credit_flow:block(Peer),
    assert_deferred_credit(fun() -> credit_flow:peer_down(Peer) end).

peer_down_preserves_other_blocks(_Config) ->
    Peer = group_leader(),
    Other = self(),
    credit_flow:block(Peer),
    credit_flow:block(Other),
    credit_flow:block(Peer),
    credit_flow:ack(self(), {1, 1}),
    credit_flow:peer_down(Peer),
    assert_deferred_credit_until(fun() -> credit_flow:unblock(Other) end).

assert_deferred_credit(Release) ->
    credit_flow:ack(self(), {1, 1}),
    assert_deferred_credit_until(Release).

assert_deferred_credit_until(Release) ->
    ?assert(credit_flow:blocked()),
    ?assertEqual(none, receive_credit()),
    Release(),
    ?assertNot(credit_flow:blocked()),
    ?assertEqual({self(), 1}, receive_credit()),
    ?assertEqual(none, receive_credit()).

receive_credit() ->
    receive
        {bump_credit, Credit} -> Credit
    after 0 ->
        none
    end.
