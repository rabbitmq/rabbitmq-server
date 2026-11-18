%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved.
%% The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.

-module('Elixir.RabbitMQ.CLI.Ctl.Commands.MqttRetainedStorePurgeCommand').

-include("rabbit_mqtt.hrl").

-behaviour('Elixir.RabbitMQ.CLI.CommandBehaviour').

-export([formatter/0, scopes/0, switches/0, aliases/0, usage/0,
         usage_doc_guides/0, banner/2, validate/2, merge_defaults/2,
         run/2, output/2, description/0, help_section/0]).

formatter() -> 'Elixir.RabbitMQ.CLI.Formatters.String'.
scopes() -> [ctl].
switches() -> [].
aliases() -> [].

description() -> <<"Purges retained MQTT messages for a virtual host">>.

help_section() -> {plugin, rabbitmq_mqtt}.

validate([], _Opts) -> ok;
validate(_Args, _Opts) -> {validation_failure, too_many_args}.

merge_defaults(Args, Opts) -> {Args, maps:merge(#{vhost => <<"/">>}, Opts)}.

usage() -> <<"mqtt_retained_store_purge [-p <vhost>]">>.

usage_doc_guides() -> [?MQTT_GUIDE_URL].

run([], #{node := NodeName, timeout := Timeout, vhost := VHost}) ->
    rabbit_misc:rpc_call(NodeName, rabbit_mqtt_retainer, purge, [VHost], Timeout).

banner([], #{node := NodeName, vhost := VHost}) ->
    erlang:iolist_to_binary(
      [<<"Purging retained MQTT messages in vhost '">>, VHost, <<"' on node ">>,
       atom_to_binary(NodeName), <<" ...">>]).

output(Result, _Opts) ->
    'Elixir.RabbitMQ.CLI.DefaultOutput':output(Result).
