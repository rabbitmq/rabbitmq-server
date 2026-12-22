%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_rabbit_networking_SUITE).

-include_lib("eunit/include/eunit.hrl").

-compile(export_all).

all() ->
    [
      {group, parallel_tests}
    ].

groups() ->
    [
      {parallel_tests, [], [
          unset_ip_resolves_to_wildcard_addresses,
          unset_ip_yields_one_listener_per_address,
          explicit_ip_yields_a_single_listener,
          expanded_listeners_keep_the_other_options,
          expanded_listeners_have_distinct_ranch_refs,
          ranch_ref_names_the_first_address,
          ip_tuple_is_used_as_is,
          ip_string_is_parsed,
          ip_binary_is_parsed,
          ranch_max_connections_is_split_across_supervisors,
          ranch_supervisors_do_not_outnumber_acceptors
        ]}
    ].

unset_ip_resolves_to_wildcard_addresses(_Config) ->
    Addresses = rabbit_networking:listener_ip_addresses([{port, 15672}]),
    ?assertNotEqual([], Addresses),
    ?assertEqual([], Addresses -- [{0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 0}]),
    ?assertEqual(length(Addresses), length(lists:usort(Addresses))).

unset_ip_yields_one_listener_per_address(_Config) ->
    Listener = [{port, 15672}],
    ?assertEqual(rabbit_networking:listener_ip_addresses(Listener),
                 [proplists:get_value(ip, L)
                  || L <- rabbit_networking:listener_per_ip_address(Listener)]).

explicit_ip_yields_a_single_listener(_Config) ->
    [Expanded] = rabbit_networking:listener_per_ip_address(
                   [{port, 15672}, {ip, "127.0.0.1"}]),
    ?assertEqual([{ip, {127, 0, 0, 1}}], proplists:lookup_all(ip, Expanded)),
    ?assertEqual(15672, proplists:get_value(port, Expanded)).

expanded_listeners_keep_the_other_options(_Config) ->
    [L | _] = rabbit_networking:listener_per_ip_address(
                [{port, 15672}, {max_connections, 100}]),
    ?assertEqual(15672, proplists:get_value(port, L)),
    ?assertEqual(100, proplists:get_value(max_connections, L)).

expanded_listeners_have_distinct_ranch_refs(_Config) ->
    Refs = [rabbit_networking:ranch_ref(L)
            || L <- rabbit_networking:listener_per_ip_address([{port, 15672}])],
    ?assertEqual(length(Refs), length(lists:usort(Refs))).

ranch_ref_names_the_first_address(_Config) ->
    Listener = [{port, 15672}],
    [IPAddress | _] = rabbit_networking:listener_ip_addresses(Listener),
    ?assertEqual({acceptor, IPAddress, 15672},
                 rabbit_networking:ranch_ref(Listener)).

ip_tuple_is_used_as_is(_Config) ->
    ?assertEqual([{127, 0, 0, 1}],
                 rabbit_networking:listener_ip_addresses(
                   [{port, 15672}, {ip, {127, 0, 0, 1}}])).

ip_string_is_parsed(_Config) ->
    ?assertEqual([{0, 0, 0, 0, 0, 0, 0, 1}],
                 rabbit_networking:listener_ip_addresses(
                   [{port, 15672}, {ip, "::1"}])).

ip_binary_is_parsed(_Config) ->
    ?assertEqual([{127, 0, 0, 1}],
                 rabbit_networking:listener_ip_addresses(
                   [{port, 15672}, {ip, <<"127.0.0.1">>}])).

ranch_max_connections_is_split_across_supervisors(_Config) ->
    [?assertEqual(#{max_connections => MaxPerSup,
                    num_acceptors => 20,
                    num_conns_sups => 10},
                  rabbit_networking:ranch_conns_opts(Max, 20, 10))
     || {Max, MaxPerSup} <- [{infinity, infinity},
                             {1000, 100},
                             {999, 100},
                             {5, 1},
                             {0, 0}]].

ranch_supervisors_do_not_outnumber_acceptors(_Config) ->
    ?assertEqual(#{max_connections => 500,
                   num_acceptors => 2,
                   num_conns_sups => 2},
                 rabbit_networking:ranch_conns_opts(1000, 2, 10)).
