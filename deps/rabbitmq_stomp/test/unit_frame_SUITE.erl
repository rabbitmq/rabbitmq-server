%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_frame_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include("rabbit_stomp_frame.hrl").
-compile(export_all).

%% Default max_headers is 100
-define(LIMIT, 100).

all() ->
    [
     max_headers_accepted,
     exceeds_max_headers_rejected,
     exceeds_max_headers_rejected_chunked,
     duplicate_at_limit_boundary_accepted,
     duplicates_do_not_count,
     first_occurrence_wins,
     unique_and_duplicate_mix,
     long_headers_fed_byte_by_byte,
     long_header_without_colon_rejected,
     long_escaped_header_name_rejected,
     long_escaped_header_value_rejected
    ].

%% Exactly LIMIT unique headers must be accepted.
max_headers_accepted(_) ->
    {ok, _, _} = parse(make_frame(unique_headers(?LIMIT))).

%% LIMIT+1 unique headers must be rejected.
exceeds_max_headers_rejected(_) ->
    ?assertEqual({error, {max_headers, ?LIMIT}},
                 parse(make_frame(unique_headers(?LIMIT + 1)))).

%% The same rejection must occur when the frame arrives in two TCP chunks.
exceeds_max_headers_rejected_chunked(_) ->
    Full = make_frame(unique_headers(?LIMIT + 1)),
    Mid  = byte_size(Full) div 2,
    <<Chunk1:Mid/binary, Chunk2/binary>> = Full,
    {more, Resume} = parse(Chunk1),
    ?assertEqual({error, {max_headers, ?LIMIT}},
                 parse(Chunk2, Resume)).

%% When the map is at the limit, a duplicate must be discarded, not rejected.
duplicate_at_limit_boundary_accepted(_) ->
    Headers = unique_headers(?LIMIT) ++ [{"h1", "dup"}],
    {ok, Frame, _} = parse(make_frame(Headers)),
    ?assertEqual({ok, <<"v">>}, rabbit_stomp_frame:header(Frame, <<"h1">>)).

%% Duplicate header names do not count toward the limit.
%% A frame with 200 repetitions of the same name has only one unique name.
duplicates_do_not_count(_) ->
    Headers = [{"h", integer_to_list(I)} || I <- lists:seq(1, 200)],
    {ok, Frame, _} = parse(make_frame(Headers)),
    ?assertEqual({ok, <<"1">>}, rabbit_stomp_frame:header(Frame, <<"h">>)).

%% The first occurrence of a header name is kept; later ones are ignored.
first_occurrence_wins(_) ->
    Headers = [{"destination", "/queue/a"}, {"destination", "/queue/b"}],
    {ok, Frame, _} = parse(make_frame(Headers)),
    ?assertEqual({ok, <<"/queue/a">>},
                 rabbit_stomp_frame:header(Frame, <<"destination">>)).

%% 50 unique headers plus any number of duplicates stays within the limit.
unique_and_duplicate_mix(_) ->
    Unique = unique_headers(50),
    Dups   = [{"h1", "dup"} || _ <- lists:seq(1, 100)],
    {ok, _, _} = parse(make_frame(Unique ++ Dups)).

long_headers_fed_byte_by_byte(_) ->
    Long = lists:duplicate(60_000, $a),
    Bin = iolist_to_binary(["SEND\r\n", Long, ":", Long, "\r\n",
                            "k:", Long, "\n\n\0"]),
    Expected = parse(Bin),
    ?assertMatch({ok, _, <<>>}, Expected),
    ?assertEqual(Expected, parse_byte_by_byte(Bin, rabbit_stomp_frame:initial_state())).

long_header_without_colon_rejected(_) ->
    Bin = iolist_to_binary(["SEND\n", lists:duplicate(11, $a), "\n\n\0"]),
    ?assertEqual({error, {max_header_length, 10}}, parse_with_max_header_length(Bin, 10)).

long_escaped_header_name_rejected(_) ->
    Bin = iolist_to_binary(["SEND\n", lists:duplicate(11, "\\c"), ":v\n\n\0"]),
    ?assertEqual({error, {max_header_length, 10}}, parse_with_max_header_length(Bin, 10)).

long_escaped_header_value_rejected(_) ->
    Bin = iolist_to_binary(["SEND\nk:", lists:duplicate(11, "\\c"), "\n\n\0"]),
    ?assertEqual({error, {max_header_length, 10}}, parse_with_max_header_length(Bin, 10)).

%%-------------------------------------------------------------------

parse_with_max_header_length(Bin, Max) ->
    Config = #stomp_parser_config{max_header_length = Max},
    rabbit_stomp_frame:parse(Bin, rabbit_stomp_frame:initial_state(Config)).

parse_byte_by_byte(<<B:1/binary, Rest/binary>>, State) ->
    case parse(B, State) of
        {more, State1} -> parse_byte_by_byte(Rest, State1);
        Result         -> Result
    end.

unique_headers(N) ->
    [{lists:flatten(io_lib:format("h~b", [I])), "v"} || I <- lists:seq(1, N)].

make_frame(Headers) ->
    HdrStr = lists:flatten([K ++ ":" ++ V ++ "\n" || {K, V} <- Headers]),
    iolist_to_binary(["CONNECT\n", HdrStr, "\n\0"]).

parse(Bin) ->
    rabbit_stomp_frame:parse(Bin, rabbit_stomp_frame:initial_state()).

parse(Bin, State) ->
    rabbit_stomp_frame:parse(Bin, State).
