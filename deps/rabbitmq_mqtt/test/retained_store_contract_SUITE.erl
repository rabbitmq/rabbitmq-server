%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(retained_store_contract_SUITE).
-compile([export_all, nowarn_export_all]).

-include("retained_store_contract.hrl").

-define(TEST_BACKEND, rabbit_mqtt_retained_msg_store_test).

all() ->
    [{group, dets},
     {group, ets},
     {group, test}].

groups() ->
    [{Backend, [], [{group, exact}, contract_wildcard_group(Wildcards) | Groups]}
     || {Backend, _, Wildcards, Groups} <- backends()] ++ contract_groups().

%% The test backend keeps its messages in a table that the retainer owns, so they
%% do not survive a restart.
backends() ->
    [{dets, rabbit_mqtt_retained_msg_store_dets, false, [{group, restart}, {group, vhost_deletion}]},
     {ets, rabbit_mqtt_retained_msg_store_ets, false, [{group, restart}, {group, vhost_deletion}]},
     {test, ?TEST_BACKEND, true, [{group, vhost_deletion}]}].

suite() -> [{timetrap, {minutes, 5}}].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config.

end_per_suite(Config) -> Config.

init_per_group(Group, Config0) ->
    case lists:keyfind(Group, 1, backends()) of
        {_, Mod, Wildcards, _} ->
            Config = rabbit_ct_helpers:set_config(
                       Config0, [{mqtt_version, v5},
                                 {rmq_nodename_suffix, Group},
                                 {start_rmq_with_plugins_disabled, true},
                                 {retained_store_wildcard_replay, Wildcards},
                                 {retained_store_page_limit, page_limit(Mod)}]),
            Config1 = rabbit_ct_helpers:run_setup_steps(
                        Config,
                        [fun(C) -> rabbit_ct_helpers:merge_app_env(
                                     C, [{rabbitmq_mqtt, [{retained_message_store, Mod}]}]) end] ++
                            rabbit_ct_broker_helpers:setup_steps()),
            case Mod of
                ?TEST_BACKEND -> load_test_backend(Config1);
                _ -> ok
            end,
            util:enable_plugin(Config1, rabbitmq_mqtt),
            Config1;
        false ->
            Config0
    end.

end_per_group(Group, Config) ->
    case lists:keymember(Group, 1, backends()) of
        true -> rabbit_ct_helpers:run_teardown_steps(Config, rabbit_ct_broker_helpers:teardown_steps());
        false -> Config
    end.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase),
    contract_init_per_testcase(Config).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

page_limit(?TEST_BACKEND) ->
    fun(Config, undefined) ->
            rabbit_ct_broker_helpers:rpc(Config, 0, application, unset_env,
                                         [rabbitmq_mqtt, retained_store_test_control]);
       (Config, Limit) ->
            rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                         [rabbitmq_mqtt, retained_store_test_control, #{page_size => Limit}])
    end;
page_limit(_) ->
    undefined.

load_test_backend(Config) ->
    {Mod, Binary, Filename} = code:get_object_code(?TEST_BACKEND),
    {module, Mod} = rabbit_ct_broker_helpers:rpc(Config, 0, code, load_binary, [Mod, Filename, Binary]),
    ok.
