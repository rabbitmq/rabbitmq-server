%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(amqp10_binary_parser_tests).

-include_lib("eunit/include/eunit.hrl").

-import(amqp10_binary_parser, [peek_value_size/1]).

peek_value_size_fixed_test() ->
    %% 1-byte primitives (type code only)
    ?assertEqual(1, peek_value_size(<<16#40, 0>>)),
    ?assertEqual(1, peek_value_size(<<16#41, 0>>)),
    ?assertEqual(1, peek_value_size(<<16#45, 0>>)),
    %% 2-byte (type + 1 byte)
    ?assertEqual(2, peek_value_size(<<16#50, 42>>)),
    ?assertEqual(2, peek_value_size(<<16#53, 16#75>>)),
    %% 3-byte (type + 2 bytes)
    ?assertEqual(3, peek_value_size(<<16#60, 0, 1>>)),
    %% 5-byte (type + 4 bytes)
    ?assertEqual(5, peek_value_size(<<16#70, 0, 0, 0, 0>>)),
    %% 9-byte (type + 8 bytes)
    ?assertEqual(9, peek_value_size(<<16#80, 0:64>>)),
    %% 17-byte (uuid)
    ?assertEqual(17, peek_value_size(<<16#98, 0:128>>)).

peek_value_size_variable_test() ->
    %% Binary: 0xa0 + size (1 byte) + payload -> 2 + S
    ?assertEqual(5, peek_value_size(<<16#a0, 3, "foo">>)),
    %% UTF8: 0xa1 + size + payload
    ?assertEqual(6, peek_value_size(<<16#a1, 4, "test">>)),
    %% Symbol (CODE_SYM_8 = 0xa3)
    ?assertEqual(7, peek_value_size(<<16#a3, 5, "hello">>)),
    %% List: 0xc0 + size byte -> 2 + Size
    ?assertEqual(4, peek_value_size(<<16#c0, 2, 0, 16#40>>)).

peek_value_size_nested_descriptors_test() ->
    Max = 10,
    Nested = fun(N) ->
                     <<(binary:copy(<<0>>, N))/binary,
                       (binary:copy(<<16#40>>, N + 1))/binary>>
             end,
    ?assertEqual(2 * Max + 1, peek_value_size(Nested(Max))),
    ?assertThrow({described_type_nesting_too_deep, Max},
                 peek_value_size(Nested(Max + 1))),
    ?assertThrow({described_type_nesting_too_deep, Max},
                 peek_value_size(binary:copy(<<0>>, 1_000_000))).

peek_value_size_nested_values_test() ->
    Max = 10,
    Nested = fun(N) ->
                     iolist_to_binary([lists:duplicate(N, <<0, 16#40>>), <<16#40>>])
             end,
    ?assertEqual(2 * Max - 1, peek_value_size(Nested(Max - 1))),
    ?assertThrow({described_type_nesting_too_deep, Max},
                 peek_value_size(Nested(Max + 1))),
    ?assertThrow({described_type_nesting_too_deep, Max},
                 peek_value_size(Nested(100_000))).

validate_nested_described_amqp_value_test() ->
    Section = fun(Value) -> <<0, 16#53, 16#77, Value/binary>> end,
    Parse = fun(Bin) ->
                    amqp10_binary_parser:parse_many(Bin, [{server_mode, true}])
            end,
    ?assertMatch([{{pos, 0}, {body, _}}], Parse(Section(<<0, 16#40, 16#40>>))),
    ?assertThrow({described_type_nesting_too_deep, _},
                 Parse(Section(binary:copy(<<0>>, 1_000_000)))),
    ?assertThrow({described_type_nesting_too_deep, _},
                 Parse(Section(<<(binary:copy(<<0, 16#40>>, 1_000_000))/binary, 16#40>>))).
