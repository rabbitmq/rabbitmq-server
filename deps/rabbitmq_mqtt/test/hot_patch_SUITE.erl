%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

%% Hot patching of the MQTT plugin with `rabbit_patch' while a client
%% is connected, and reapplication of the patch when the node restarts.
%%
%% The patch is built by the testsuite from the running plugin: a copy
%% of its directory with a newer version, a `.appup' file and a
%% `rabbit_mqtt_packet' module that exports one more function.

-module(hot_patch_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-import(util, [connect/2, expect_publishes/3]).

-define(APP, rabbitmq_mqtt).
-define(MOD, rabbit_mqtt_packet).

all() ->
    [
     {group, tests}
    ].

groups() ->
    [
     {tests, [sequence], [
                  patch_with_live_connection,
                  restart_keeps_patch
                 ]}
    ].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(
                Config,
                [{rmq_nodename_suffix, ?MODULE},
                 {start_rmq_with_plugins_disabled, true},
                 {rmq_boot_module, rabbit_boot}
                ]),
    Config2 = rabbit_ct_helpers:run_setup_steps(
                Config1,
                rabbit_ct_broker_helpers:setup_steps()),
    util:enable_plugin(Config2, ?APP),
    Config2.

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

patch_with_live_connection(Config) ->
    Topic = <<"hot/patch">>,
    C = connect(<<"hot_patch_client">>, Config),
    {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
    {ok, _} = emqtt:publish(C, Topic, <<"before">>, qos1),
    ok = expect_publishes(C, Topic, [<<"before">>]),
    [ConnPid] = util:all_connection_pids(Config),

    ok = rpc(Config, application, set_env, [?APP, hot_patch_test_key, 42]),
    EnvBefore = lists:sort(rpc(Config, application, get_all_env, [?APP])),
    ?assertEqual({'EXIT', undef}, marker(Config)),
    {Vsn, Dir} = make_patch(Config),

    ?assertMatch({ok, _}, rpc(Config, rabbit_patch, upgrade, [?APP, Dir])),

    %% The new code is used, the connection is still there and works.
    ?assertEqual({?MOD, hot_patched}, marker(Config)),
    ?assertEqual(filename:join([Dir, "ebin", "rabbit_mqtt_packet.beam"]),
                 rpc(Config, code, which, [?MOD])),
    ?assertEqual({ok, Vsn}, rpc(Config, application, get_key, [?APP, vsn])),
    ?assertEqual([ConnPid], util:all_connection_pids(Config)),
    {ok, _} = emqtt:publish(C, Topic, <<"after">>, qos1),
    ok = expect_publishes(C, Topic, [<<"after">>]),
    ?assertEqual(EnvBefore,
                 lists:sort(rpc(Config, application, get_all_env, [?APP]))),
    %% New connections work too.
    C2 = connect(<<"hot_patch_client2">>, Config),
    {ok, _} = emqtt:publish(C2, Topic, <<"from client2">>, qos1),
    ok = expect_publishes(C, Topic, [<<"from client2">>]),
    ok = emqtt:disconnect(C2),
    ok = emqtt:disconnect(C),

    InstalledVsn = rpc(Config, rabbit_boot, installed_vsn, []),
    ?assertEqual({ok, [{applied_patches, 1, InstalledVsn, [Dir]}]},
                 file:consult(rpc(Config, rabbit_boot, applied_patches_file, []))).

restart_keeps_patch(Config) ->
    {ok, Vsn} = rpc(Config, application, get_key, [?APP, vsn]),
    Dir = filename:dirname(filename:dirname(rpc(Config, code, which, [?MOD]))),
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),

    %% The plugin is started from the patch directory.
    ?assertEqual([?APP], rpc(Config, rabbit_boot, patched_apps, [])),
    ?assertMatch({?APP, _, Vsn},
                 lists:keyfind(?APP, 1, rpc(Config, application,
                                            which_applications, []))),
    ?assertEqual({?MOD, hot_patched}, marker(Config)),
    ?assertEqual(filename:join([Dir, "ebin", "rabbit_mqtt_packet.beam"]),
                 rpc(Config, code, which, [?MOD])),
    ?assertEqual(filename:join([Dir, "ebin", "rabbit_mqtt_reader.beam"]),
                 rpc(Config, code, which, [rabbit_mqtt_reader])),
    Topic = <<"hot/patch/restart">>,
    C = connect(<<"hot_patch_client3">>, Config),
    {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
    {ok, _} = emqtt:publish(C, Topic, <<"after restart">>, qos1),
    ok = expect_publishes(C, Topic, [<<"after restart">>]),
    ok = emqtt:disconnect(C).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

rpc(Config, M, F, A) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A).

marker(Config) ->
    try
        rpc(Config, ?MOD, hot_patch_marker, [])
    catch
        error:{exception, undef, _} -> {'EXIT', undef}
    end.

%% Copies the running plugin to a patch directory with a new version.
make_patch(Config) ->
    LibDir = rpc(Config, code, lib_dir, [?APP]),
    {ok, OldVsn} = rpc(Config, application, get_key, [?APP, vsn]),
    Vsn = OldVsn ++ ".hp1",
    Dir = filename:join([?config(priv_dir, Config), "patches",
                         atom_to_list(?APP) ++ "-" ++ Vsn]),
    Ebin = filename:join(Dir, "ebin"),
    ok = copy_dir(filename:join(LibDir, "ebin"), Ebin),
    ok = copy_dir(filename:join(LibDir, "priv"), filename:join(Dir, "priv")),

    AppFile = filename:join(Ebin, atom_to_list(?APP) ++ ".app"),
    {ok, [{application, ?APP, Props}]} = file:consult(AppFile),
    ok = write_term(AppFile, {application, ?APP,
                              lists:keystore(vsn, 1, Props, {vsn, Vsn})}),
    ok = write_term(filename:join(Ebin, atom_to_list(?APP) ++ ".appup"),
                    {Vsn,
                     [{OldVsn, [{load_module, ?MOD, soft_purge, soft_purge, []}]}],
                     [{OldVsn, []}]}),

    %% The new module is the current one with an extra function.
    Beam = filename:join(Ebin, atom_to_list(?MOD) ++ ".beam"),
    {ok, {?MOD, [{abstract_code, {raw_abstract_v1, Forms}}]}} =
        beam_lib:chunks(Beam, [abstract_code]),
    {value, {eof, Eof} = EofForm} = lists:keysearch(eof, 1, Forms),
    [FileAttr, ModAttr | Rest] = Forms -- [EofForm],
    Extra = [{attribute, Eof, export, [{hot_patch_marker, 0}]},
             {function, Eof, hot_patch_marker, 0,
              [{clause, Eof, [], [],
                [{tuple, Eof, [{atom, Eof, ?MOD}, {atom, Eof, hot_patched}]}]}]}],
    %% Attributes must come before functions.
    {Attrs, Funs} = lists:splitwith(fun(F) -> element(1, F) =:= attribute end,
                                    Rest),
    NewForms = [FileAttr, ModAttr] ++ Attrs ++ [hd(Extra)] ++ Funs
               ++ tl(Extra) ++ [EofForm],
    {ok, ?MOD, Bin} = compile:forms(NewForms, [debug_info, return_errors]),
    ok = file:write_file(Beam, Bin),
    {Vsn, Dir}.

copy_dir(From, To) ->
    case filelib:is_dir(From) of
        false ->
            ok;
        true ->
            ok = filelib:ensure_path(To),
            {ok, Names} = file:list_dir(From),
            lists:foreach(
              fun(Name) ->
                      Src = filename:join(From, Name),
                      Dst = filename:join(To, Name),
                      case filelib:is_dir(Src) of
                          true  -> ok = copy_dir(Src, Dst);
                          false -> {ok, _} = file:copy(Src, Dst)
                      end
              end, Names)
    end.

write_term(File, Term) ->
    file:write_file(File, io_lib:format("~tp.~n", [Term])).
