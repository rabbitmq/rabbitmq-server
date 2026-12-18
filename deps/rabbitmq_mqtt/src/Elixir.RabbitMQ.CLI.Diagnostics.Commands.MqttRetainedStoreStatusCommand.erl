%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved.
%% The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.

-module('Elixir.RabbitMQ.CLI.Diagnostics.Commands.MqttRetainedStoreStatusCommand').

-include("rabbit_mqtt.hrl").

-behaviour('Elixir.RabbitMQ.CLI.CommandBehaviour').

-export([formatter/0, scopes/0, switches/0, aliases/0, usage/0,
         usage_doc_guides/0, banner/2, validate/2, merge_defaults/2,
         run/2, output/2, description/0, help_section/0]).

formatter() -> 'Elixir.RabbitMQ.CLI.Formatters.PrettyTable'.
scopes() -> [diagnostics].
switches() -> [].
aliases() -> [].

description() -> <<"Displays the state of the configured MQTT retained message store">>.

help_section() -> observability_and_health_checks.

validate([], _Opts) -> ok;
validate(_Args, _Opts) -> {validation_failure, too_many_args}.

merge_defaults(Args, Opts) -> {Args, Opts}.

usage() -> <<"mqtt_retained_store_status">>.

usage_doc_guides() -> [?MQTT_GUIDE_URL].

run([], #{node := NodeName, timeout := Timeout}) ->
    rabbit_misc:rpc_call(NodeName, rabbit_mqtt_retained_msg_store, status, [], Timeout).

banner([], #{node := NodeName}) ->
    erlang:iolist_to_binary(
      [<<"Status of the MQTT retained message store on node ">>,
       atom_to_binary(NodeName), <<" ...">>]).

output(Result, _Opts) ->
    'Elixir.RabbitMQ.CLI.DefaultOutput':output(Result).
