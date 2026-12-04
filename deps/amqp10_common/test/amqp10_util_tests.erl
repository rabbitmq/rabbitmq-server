%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.  All rights reserved.
%%

-module(amqp10_util_tests).

-include_lib("eunit/include/eunit.hrl").

link_credit_snd_test() ->
    ?assertEqual(10, amqp10_util:link_credit_snd(5, 10, 5)),
    ?assertEqual(5, amqp10_util:link_credit_snd(5, 10, 10)),
    ?assertEqual(0, amqp10_util:link_credit_snd(5, 10, 15)),
    ?assertEqual(0, amqp10_util:link_credit_snd(5, 10, 20)).

link_credit_snd_wraps_around_test() ->
    ?assertEqual(10, amqp10_util:link_credit_snd(16#FFFFFFFF, 10, 16#FFFFFFFF)),
    ?assertEqual(9, amqp10_util:link_credit_snd(16#FFFFFFFF, 10, 0)),
    ?assertEqual(11, amqp10_util:link_credit_snd(0, 10, 16#FFFFFFFF)).

link_credit_snd_undefined_serial_diff_test() ->
    Half = 16#80000000,
    ?assertEqual(0, amqp10_util:link_credit_snd(Half - 256, 256, 0)),
    ?assertEqual(0, amqp10_util:link_credit_snd(0, 256, Half + 256)),
    ?assertEqual(0, amqp10_util:link_credit_snd(Half, 0, 0)),
    ?assertEqual(0, amqp10_util:link_credit_snd(0, 0, Half)).
