%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Hot patching of a single application on a running node
%% (`rabbit_patch') and reapplication of the patches when the node
%% restarts (`rabbit_boot').
%%
%% The patched applications are built by the testsuite: version 1.0 is
%% installed in an extra plugins directory, like a plugin, and the
%% patches are separate application directories with a newer version
%% and a `.appup' file. The node is booted through `rabbit_boot', as
%% the scripts do.
%%
%% The `single_node' cases depend on each other and run in order.

-module(rabbit_patch_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("kernel/include/file.hrl").

-compile([export_all, nowarn_export_all]).

-define(APP_A, rabbit_patch_test_a).
-define(APP_B, rabbit_patch_test_b).

all() ->
    [
     {group, local},
     {group, single_node}
    ].

groups() ->
    [
     %% No broker: the cases call `rabbit_patch' on this node.
     {local, [], [
                  upgrade_records_directory,
                  restart_emulator_is_recorded,
                  exit_after_point_of_no_return_is_recorded,
                  unreadable_patches_file_prevents_upgrade,
                  other_version_entries_are_replaced,
                  overlapping_upgrades_keep_both_directories,
                  killed_caller_still_commits,
                  ambiguous_directory_is_refused,
                  unlistable_ebin_is_not_ambiguous,
                  bad_directory_name_is_refused,
                  install_unpacks_the_archive,
                  install_rejects_a_bad_archive,
                  install_rejects_a_mismatched_local_name,
                  install_keeps_a_tmp_member,
                  install_keeps_an_existing_directory,
                  install_removes_the_directory_when_the_upgrade_fails,
                  install_keeps_the_directory_when_the_upgrade_is_applied
                 ]},
     {single_node, [sequence], [
                        installed_version_runs,
                        upgrade_changes_code_and_keeps_env,
                        upgrade_another_app,
                        repatch_replaces_entry,
                        old_processes_prevent_upgrade,
                        non_writable_location_prevents_upgrade,
                        missing_appup_file,
                        appup_without_running_version,
                        missing_app_file,
                        invalid_app_file,
                        app_not_running,
                        restart_reapplies_patches,
                        upgrade_after_restart,
                        restart_ignores_patches_of_other_version,
                        upgrade_drops_patches_of_other_version,
                        restart_fails_on_invalid_file
                       ]}
    ].

%% -------------------------------------------------------------------
%% Setup and teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(local, Config) ->
    PrivDir = ?config(priv_dir, Config),
    rabbit_ct_helpers:set_config(
      Config,
      [{plugins_dir, filename:join(PrivDir, "plugins")},
       {patches_dir, filename:join(PrivDir, "patches")}]);
init_per_group(Group, Config) ->
    PrivDir = ?config(priv_dir, Config),
    PluginsDir = filename:join(PrivDir, "plugins"),
    PatchesDir = filename:join(PrivDir, "patches"),
    [ok = make_app(PluginsDir, App, "1.0", none) || App <- [?APP_A, ?APP_B]],
    Config1 = rabbit_ct_helpers:set_config(
                Config,
                [{rmq_nodes_count, 1},
                 {rmq_nodename_suffix, Group},
                 {rmq_plugins_dir, PluginsDir},
                 {start_rmq_with_plugins_disabled, true},
                 {rmq_boot_module, rabbit_boot},
                 {plugins_dir, PluginsDir},
                 {patches_dir, PatchesDir}]),
    rabbit_ct_helpers:run_steps(Config1,
                                rabbit_ct_broker_helpers:setup_steps()).

end_per_group(local, Config) ->
    Config;
end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

%% The `local' group calls `rabbit_patch' on this node.

upgrade_records_directory(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        ok = application:set_env(App, set_at_runtime, true),
        Dir = make_patch(Config, App, "2.0", "1.0", "plain"),
        ?assertEqual({ok, []}, rabbit_patch:upgrade(App, Dir)),
        assert_recorded(Config, App, Vsn, Dir),
        ?assertEqual(true, application:get_env(App, set_at_runtime, false)),
        ?assertEqual("2.0", application:get_env(App, added_in, false))
    end).

%% `restart_emulator' is evaluated after `point_of_no_return'.
%% The caller is told to restart, so the directory must already
%% be recorded. This test does not restart the node.

restart_emulator_is_recorded(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        Dir = make_patch(Config, App, "2.0", "1.0", "restart-emulator"),
        ok = write_term(filename:join([Dir, "ebin",
                                       atom_to_list(App) ++ ".appup"]),
                        {"2.0",
                         [{"1.0",
                           [{load_module, lib(App), soft_purge, soft_purge, []},
                            restart_emulator]}],
                         [{"1.0", []}]}),
        ?assertEqual(restart_emulator, rabbit_patch:upgrade(App, Dir)),
        assert_recorded(Config, App, Vsn, Dir)
    end).

%% A failure after `point_of_no_return' has already switched the code
%% path. `eval_script/5' returns `{'EXIT', _}'. The directory must be
%% recorded, or the next start runs the installed modules.

exit_after_point_of_no_return_is_recorded(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        Dir = make_patch(Config, App, "2.0", "1.0", "code-change-fails"),
        Srv = srv(App),
        Src = filename:join([Dir, "src", atom_to_list(Srv) ++ ".erl"]),
        ok = file:write_file(Src, rejecting_srv(App)),
        {ok, Srv} = compile:file(Src, [{outdir, ebin(Dir)}, debug_info,
                                       return_errors]),
        ?assertMatch({error, {upgrade_applied,
                              {code_change_failed, _, _, _, {error, nope}}}},
                     rabbit_patch:upgrade(App, Dir)),
        assert_recorded(Config, App, Vsn, Dir)
    end).

%% A read error must not be treated as an empty file. The upgrade
%% would otherwise replace every recorded directory with its own.

unreadable_patches_file_prevents_upgrade(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        File = rabbit_boot:applied_patches_file(),
        Kept = filename:join(?config(patches_dir, Config), "kept"),
        ok = filelib:ensure_path(Kept),
        ok = write_term(File, {applied_patches, 1, Vsn, [Kept]}),
        {ok, Before} = file:read_file(File),
        Installed = code:lib_dir(App),
        ok = file:change_mode(File, 8#000),
        try
            case file:read_file(File) of
                {ok, _} ->
                    {skip, "Running with privileges that ignore file permissions"};
                {error, eacces} ->
                    Dir = make_patch(Config, App, "2.0", "1.0", "unread"),
                    ?assertEqual({error, {cannot_read_applied_patches_file,
                                          File, eacces}},
                                 rabbit_patch:upgrade(App, Dir)),
                    ok = file:change_mode(File, 8#644),
                    ?assertEqual({ok, Before}, file:read_file(File)),
                    ?assertEqual(Installed, code:lib_dir(App)),
                    ?assertNot(filelib:is_file(File ++ ".tmp"))
            end
        after
            ok = file:change_mode(File, 8#644)
        end
    end).

other_version_entries_are_replaced(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        ok = write_term(rabbit_boot:applied_patches_file(),
                        {applied_patches, 1, "0.0.1", ["/stale"]}),
        Dir = make_patch(Config, App, "2.0", "1.0", "other-vsn"),
        ?assertEqual({ok, []}, rabbit_patch:upgrade(App, Dir)),
        assert_recorded(Config, App, Vsn, Dir)
    end).

%% Two upgrades that overlap must both be recorded. The second waits
%% until the first has committed its directory.

overlapping_upgrades_keep_both_directories(Config) ->
    with_running_app(Config, fun(AppA, Vsn) ->
        AppB = ?APP_B,
        PluginsDir = ?config(plugins_dir, Config),
        ok = make_app(PluginsDir, AppB, "1.0", none),
        true = code:add_patha(ebin(filename:join(PluginsDir,
                                                 atom_to_list(AppB) ++ "-1.0"))),
        {ok, _} = application:ensure_all_started(AppB),
        DirA = make_patch(Config, AppA, "2.0", "1.0", "overlap-a"),
        DirB = make_patch(Config, AppB, "2.0", "1.0", "overlap-b"),
        SrvSrc = filename:join([DirA, "src", atom_to_list(srv(AppA)) ++ ".erl"]),
        ok = file:write_file(SrvSrc, waiting_srv(AppA)),
        {ok, _} = compile:file(SrvSrc, [{outdir, ebin(DirA)}, debug_info,
                                        return_errors]),
        Parent = self(),
        true = register(rabbit_patch_overlap_waiter, Parent),
        APid = spawn(fun() ->
                             Parent ! {a_done, rabbit_patch:upgrade(AppA, DirA)}
                     end),
        BPid = spawn(fun() ->
                             receive start -> ok end,
                             Parent ! b_started,
                             Parent ! {b_done, rabbit_patch:upgrade(AppB, DirB)}
                     end),
        try
            Srv = receive
                      {ready, Pid} -> Pid
                  after 10000 ->
                      error(a_not_in_code_change)
                  end,
            BPid ! start,
            receive b_started -> ok after 5000 -> error(b_did_not_start) end,
            %% The second upgrade must not finish while the first is
            %% still in `code_change/3'.
            Second = receive
                         {b_done, Res} -> Res
                     after 1000 ->
                         blocked
                     end,
            ?assertEqual(blocked, Second),
            Srv ! go,
            ?assertEqual({ok, []}, receive {a_done, ResA} -> ResA
                                   after 10000 -> error(a_did_not_finish) end),
            ?assertEqual({ok, []}, receive {b_done, ResB} -> ResB
                                   after 10000 -> error(b_did_not_finish) end),
            File = filename:join(?config(priv_dir, Config), "applied_patches"),
            ?assertEqual({ok, [{applied_patches, 1, Vsn,
                                [filename:absname(DirA), filename:absname(DirB)]}]},
                         file:consult(File)),
            ?assertEqual(filename:absname(DirA), code:lib_dir(AppA)),
            ?assertEqual(filename:absname(DirB), code:lib_dir(AppB)),
            ?assertEqual([AppA, AppB], lists:sort(rabbit_boot:patched_apps()))
        after
            case whereis(rabbit_patch_overlap_waiter) of
                Parent -> unregister(rabbit_patch_overlap_waiter);
                _ -> ok
            end,
            exit(APid, kill),
            exit(BPid, kill),
            case whereis(srv(AppB)) of
                undefined -> ok;
                PidB -> exit(PidB, kill)
            end,
            _ = application:stop(AppB),
            _ = application:unload(AppB),
            [begin
                 _ = code:purge(Mod),
                 _ = code:delete(Mod),
                 _ = code:purge(Mod)
             end || Mod <- [mod_app(AppB), sup(AppB), srv(AppB), lib(AppB)]]
        end
    end).

%% `code_change/3' runs after `point_of_no_return'. Killing the caller
%% there must not skip `commit_patches/1'.

killed_caller_still_commits(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        Dir = make_patch(Config, App, "2.0", "1.0", "caller-dies"),
        SrvSrc = filename:join([Dir, "src", atom_to_list(srv(App)) ++ ".erl"]),
        ok = file:write_file(SrvSrc, waiting_srv(App)),
        {ok, _} = compile:file(SrvSrc, [{outdir, ebin(Dir)}, debug_info,
                                        return_errors]),
        Parent = self(),
        true = register(rabbit_patch_overlap_waiter, Parent),
        File = filename:join(?config(priv_dir, Config), "applied_patches"),
        %% The previous case may have recorded another application.
        _ = file:delete(File),
        _ = file:delete(File ++ ".tmp"),
        Caller = spawn(fun() ->
                               rabbit_patch:upgrade(App, Dir)
                       end),
        try
            Srv = receive
                      {ready, Pid} -> Pid
                  after 10000 ->
                      error(not_in_code_change)
                  end,
            exit(Caller, kill),
            ok = wait_until(fun() -> not is_process_alive(Caller) end, 50),
            ?assert(filelib:is_file(File ++ ".tmp")),
            Worker = worker_in_patch(),
            Srv ! go,
            %% The file appears before `applied/3' returns.
            ok = wait_until(fun() -> not is_process_alive(Worker) end, 50),
            assert_recorded(Config, App, Vsn, Dir)
        after
            case whereis(rabbit_patch_overlap_waiter) of
                Parent -> unregister(rabbit_patch_overlap_waiter);
                _ -> ok
            end,
            exit(Caller, kill),
            _ = file:delete(File ++ ".tmp")
        end
    end).

%% `ebin' must contain this application's `.app' file and no other.
%% `upgrade_script/2' accepts an extra `.app' file, and the next boot
%% refuses that directory.

ambiguous_directory_is_refused(Config) ->
    with_running_app(Config, fun(App, _Vsn) ->
        Dir = make_patch(Config, App, "2.0", "1.0", "two-app"),
        ok = write_term(filename:join([Dir, "ebin", "other.app"]),
                        {application, other, [{vsn, "2.0"}]}),
        Installed = code:lib_dir(App),
        AbsDir = filename:absname(Dir),
        File = rabbit_boot:applied_patches_file(),
        Before = file:read_file(File),
        ?assertEqual({error, {ambiguous_app, AbsDir}},
                     rabbit_patch:upgrade(App, Dir)),
        ?assertEqual(Installed, code:lib_dir(App)),
        ?assertEqual(Before, file:read_file(File)),
        ?assertNot(filelib:is_file(File ++ ".tmp"))
    end).

%% `code:replace_path/2' takes the name up to the first `-'. `fix123`
%% is not this application, and the upgrade must not run.

bad_directory_name_is_refused(Config) ->
    with_running_app(Config, fun(App, _Vsn) ->
        Src = make_patch(Config, App, "2.0", "1.0", "bad-name"),
        Dir = filename:join(filename:dirname(Src), "fix123"),
        ok = file:rename(Src, Dir),
        Installed = code:lib_dir(App),
        AbsDir = filename:absname(Dir),
        File = rabbit_boot:applied_patches_file(),
        Before = file:read_file(File),
        ?assertEqual({error, {bad_name, AbsDir}},
                     rabbit_patch:upgrade(App, Dir)),
        ?assertEqual(Installed, code:lib_dir(App)),
        ?assertEqual(Before, file:read_file(File)),
        ?assertNot(filelib:is_file(File ++ ".tmp"))
    end).

%% A directory that cannot be listed is not "more than one `.app' file".

unlistable_ebin_is_not_ambiguous(Config) ->
    with_running_app(Config, fun(App, _Vsn) ->
        Dir = make_patch(Config, App, "2.0", "1.0", "unlistable"),
        Ebin = ebin(Dir),
        AbsDir = filename:absname(Dir),
        ok = file:change_mode(Ebin, 8#000),
        try
            case file:list_dir(Ebin) of
                {ok, _} ->
                    {skip, "Running with privileges that ignore file permissions"};
                {error, eacces} ->
                    ?assertEqual({error, {cannot_list_patch_dir, AbsDir, eacces}},
                                 rabbit_patch:upgrade(App, Dir)),
                    ?assertEqual([], rabbit_boot:patched_apps())
            end
        after
            ok = file:change_mode(Ebin, 8#755)
        end
    end).

%% The archive is unpacked under the data directory. Modes from the
%% archive are replaced, and the recorded path is that directory.

install_unpacks_the_archive(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        with_patch_data(Config, fun(Data) ->
            Src = make_patch(Config, App, "2.0", "1.0", "archive"),
            case os:type() of
                {win32, _} ->
                    ok;
                _ ->
                    Beam = filename:join(ebin(Src),
                                         atom_to_list(lib(App)) ++ ".beam"),
                    ok = file:change_mode(Beam, 8#666),
                    ok = file:change_mode(Src, 8#775)
            end,
            Archive = filename:join(?config(patches_dir, Config), "archive.zip"),
            ok = zip_app(Archive, Src),
            ?assertEqual({ok, []}, rabbit_patch:install(Archive)),
            Dest = filename:join([Data, "patches",
                                  atom_to_list(App) ++ "-2.0"]),
            assert_recorded(Config, App, Vsn, Dest),
            assert_mode_755(filename:join(Data, "patches"))
        end)
    end).

install_rejects_a_bad_archive(Config) ->
    with_patch_data(Config, fun(Data) ->
        Outside = filename:join(Data, "outside"),
        Unsafe = zip_entries(Config, "unsafe.zip",
                             [{"app-1.0/../../outside", <<"x">>}]),
        ?assertEqual({error, {invalid_patch_archive,
                              filename:absname(Unsafe), unsafe_path}},
                     rabbit_patch:install(Unsafe)),
        ?assertNot(filelib:is_file(Outside)),
        Empty = zip_entries(Config, "empty.zip", [{"readme", <<"hi">>}]),
        ?assertEqual({error, {invalid_patch_archive,
                              filename:absname(Empty), no_app_file}},
                     rabbit_patch:install(Empty)),
        UnknownName = "rabbit_patch_not_an_app_zz",
        Unknown = zip_entries(Config, "unknown.zip",
                              [{UnknownName ++ "-1.0/ebin/" ++ UnknownName ++ ".app",
                                <<".">>}]),
        ?assertEqual({error, {invalid_patch_archive,
                              filename:absname(Unknown), unknown_app}},
                     rabbit_patch:install(Unknown)),
        ?assertNot(filelib:is_dir(filename:join(Data, "patches")))
    end).

%% The local-file-header name is not the central-directory name.
%% Replacing it must not write into another patch directory.

install_rejects_a_mismatched_local_name(Config) ->
    with_patch_data(Config, fun(Data) ->
        Good = "rabbit_patch-1.0/ebin/notes.txt",
        Bad = "other_plugin-1.0/ebin/pwned.xxx",
        true = length(Good) =:= length(Bad),
        Archive = zip_entries(Config, "mismatch.zip",
                              [{"rabbit_patch-1.0/ebin/rabbit_patch.app",
                                <<".">>},
                               {Good, <<"note">>}]),
        {ok, Bin} = file:read_file(Archive),
        ok = file:write_file(Archive,
                             binary:replace(Bin, list_to_binary(Good),
                                            list_to_binary(Bad))),
        Other = filename:join([Data, "patches", "other_plugin-1.0", "ebin"]),
        ok = filelib:ensure_path(Other),
        Marker = filename:join(Other, "keep"),
        ok = file:write_file(Marker, <<"keep">>),
        ?assertEqual({error, {invalid_patch_archive,
                              filename:absname(Archive), unsafe_path}},
                     rabbit_patch:install(Archive)),
        ?assertEqual({ok, <<"keep">>}, file:read_file(Marker)),
        ?assertNot(filelib:is_file(filename:join(Other, "pwned.xxx"))),
        ?assertNot(filelib:is_dir(
                     filename:join([Data, "patches", "rabbit_patch-1.0"])))
    end).

install_keeps_a_tmp_member(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        with_patch_data(Config, fun(Data) ->
            Src = make_patch(Config, App, "2.0", "1.0", "tmp-member"),
            Ebin = ebin(Src),
            ok = file:write_file(filename:join(Ebin, "notes.txt.tmp"), <<"KEEP">>),
            ok = file:write_file(filename:join(Ebin, "notes.txt"), <<"body">>),
            Archive = filename:join(?config(patches_dir, Config), "tmp-member.zip"),
            ok = zip_app_tmp_first(Archive, Src),
            ?assertEqual({ok, []}, rabbit_patch:install(Archive)),
            Dest = filename:join([Data, "patches",
                                  atom_to_list(App) ++ "-2.0"]),
            ?assertEqual({ok, <<"KEEP">>},
                         file:read_file(filename:join([Dest, "ebin", "notes.txt.tmp"]))),
            ?assertEqual({ok, <<"body">>},
                         file:read_file(filename:join([Dest, "ebin", "notes.txt"]))),
            assert_recorded(Config, App, Vsn, Dest)
        end)
    end).

install_keeps_an_existing_directory(Config) ->
    with_running_app(Config, fun(App, _Vsn) ->
        with_patch_data(Config, fun(Data) ->
            Src = make_patch(Config, App, "2.0", "1.0", "exists"),
            Archive = filename:join(?config(patches_dir, Config), "exists.zip"),
            ok = zip_app(Archive, Src),
            Dest = filename:join([Data, "patches",
                                  atom_to_list(App) ++ "-2.0"]),
            ok = filelib:ensure_path(Dest),
            Marker = filename:join(Dest, "keep"),
            ok = file:write_file(Marker, <<"keep">>),
            Installed = code:lib_dir(App),
            ?assertEqual({error, {patch_dir_exists, Dest}},
                         rabbit_patch:install(Archive)),
            ?assertEqual({ok, <<"keep">>}, file:read_file(Marker)),
            ?assertEqual(Installed, code:lib_dir(App))
        end)
    end).

install_removes_the_directory_when_the_upgrade_fails(Config) ->
    with_running_app(Config, fun(App, _Vsn) ->
        with_patch_data(Config, fun(Data) ->
            Src = make_patch(Config, App, "2.0", "1.0", "bad-archive"),
            Dir = filename:join(filename:dirname(Src), "fix123"),
            ok = file:rename(Src, Dir),
            Archive = filename:join(?config(patches_dir, Config), "bad-name.zip"),
            ok = zip_app(Archive, Dir),
            Dest = filename:join([Data, "patches", "fix123"]),
            Installed = code:lib_dir(App),
            ?assertEqual({error, {bad_name, Dest}},
                         rabbit_patch:install(Archive)),
            ?assertNot(filelib:is_dir(Dest)),
            ?assertEqual(Installed, code:lib_dir(App))
        end)
    end).

%% A failure after `point_of_no_return' has switched the code path.
%% Deleting the unpacked directory would make the next boot refuse
%% the recorded path.

install_keeps_the_directory_when_the_upgrade_is_applied(Config) ->
    with_running_app(Config, fun(App, Vsn) ->
        with_patch_data(Config, fun(Data) ->
            Src = make_patch(Config, App, "2.0", "1.0", "applied-archive"),
            Srv = srv(App),
            SrcFile = filename:join([Src, "src", atom_to_list(Srv) ++ ".erl"]),
            ok = file:write_file(SrcFile, rejecting_srv(App)),
            {ok, Srv} = compile:file(SrcFile, [{outdir, ebin(Src)}, debug_info,
                                               return_errors]),
            Archive = filename:join(?config(patches_dir, Config), "applied.zip"),
            ok = zip_app(Archive, Src),
            Dest = filename:join([Data, "patches",
                                  atom_to_list(App) ++ "-2.0"]),
            ?assertMatch({error, {upgrade_applied,
                                  {code_change_failed, _, _, _, {error, nope}}}},
                         rabbit_patch:install(Archive)),
            ?assert(filelib:is_dir(Dest)),
            assert_recorded(Config, App, Vsn, Dest)
        end)
    end).

with_running_app(Config, Fun) ->
    App = ?APP_A,
    SavedPath = code:get_path(),
    SavedPluginsFile = os:getenv("RABBITMQ_ENABLED_PLUGINS_FILE"),
    SavedVsn = persistent_term:get({rabbit_boot, installed_vsn}, undefined),
    SavedEbins = persistent_term:get({rabbit_boot, patch_ebins}, undefined),
    try
        PluginsDir = ?config(plugins_dir, Config),
        ok = make_app(PluginsDir, App, "1.0", none),
        Installed = filename:join(PluginsDir, atom_to_list(App) ++ "-1.0"),
        true = code:add_patha(ebin(Installed)),
        {ok, _} = application:ensure_all_started(App),
        true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE",
                         filename:join(?config(priv_dir, Config),
                                       "enabled_plugins")),
        Vsn = rabbit_boot:installed_vsn(),
        ?assert(is_list(Vsn)),
        Fun(App, Vsn)
    after
        %% `code_change' can fail while the server is suspended.
        case whereis(srv(App)) of
            undefined -> ok;
            Pid -> exit(Pid, kill)
        end,
        _ = application:stop(App),
        _ = application:unload(App),
        [begin
             _ = code:purge(Mod),
             _ = code:delete(Mod),
             _ = code:purge(Mod)
         end || Mod <- [mod_app(App), sup(App), srv(App), lib(App)]],
        true = code:set_path(SavedPath),
        case SavedPluginsFile of
            false -> os:unsetenv("RABBITMQ_ENABLED_PLUGINS_FILE");
            _     -> os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE", SavedPluginsFile)
        end,
        restore_pt({rabbit_boot, installed_vsn}, SavedVsn),
        restore_pt({rabbit_boot, patch_ebins}, SavedEbins)
    end.

with_patch_data(Config, Fun) ->
    Data = filename:absname(filename:join(
                              [?config(priv_dir, Config), "patch-data",
                               integer_to_list(erlang:unique_integer([positive]))])),
    Saved = application:get_env(rabbit, data_dir),
    ok = application:set_env(rabbit, data_dir, Data),
    try
        Fun(Data)
    after
        case Saved of
            undefined ->
                ok = application:unset_env(rabbit, data_dir);
            {ok, Dir} ->
                ok = application:set_env(rabbit, data_dir, Dir)
        end
    end.

zip_app(Archive, Dir0) ->
    zip_app(Archive, Dir0, fun(Files) -> Files end).

%% `notes.txt.tmp' is stored first, so writing `notes.txt' must not
%% truncate it.
zip_app_tmp_first(Archive, Dir0) ->
    zip_app(Archive, Dir0, fun(Files) ->
                                   Tmp = [File || File <- Files,
                                                  lists:suffix("notes.txt.tmp", File)],
                                   Tmp ++ (Files -- Tmp)
                           end).

zip_app(Archive, Dir0, Order) ->
    Dir = filename:absname(Dir0),
    Parent = filename:dirname(Dir),
    Files = filelib:fold_files(
              Dir, ".*", true,
              fun(File, Acc) ->
                      [relative_name(Parent, File) | Acc]
              end, []),
    {ok, _} = zip:zip(filename:absname(Archive), Order(Files), [{cwd, Parent}]),
    ok.

relative_name(Parent, File) ->
    relative_path(filename:split(Parent), filename:split(File)).

relative_path([Comp | Parent], [Comp | File]) ->
    relative_path(Parent, File);
relative_path([], File) ->
    filename:join(File).

zip_entries(Config, Name, Entries) ->
    Archive = filename:join(?config(patches_dir, Config), Name),
    ok = filelib:ensure_path(filename:dirname(Archive)),
    {ok, {_Name, Bin}} = zip:zip(Name, Entries, [memory]),
    ok = file:write_file(Archive, Bin),
    Archive.

assert_mode_755(Path) ->
    case os:type() of
        {win32, _} ->
            ok;
        _ ->
            assert_mode_755_1(Path)
    end.

assert_mode_755_1(Path) ->
    {ok, #file_info{mode = Mode}} = file:read_file_info(Path),
    ?assertEqual(8#755, Mode band 8#777),
    case file:list_dir(Path) of
        {ok, Names} ->
            lists:foreach(fun(Name) ->
                                  assert_mode_755_1(filename:join(Path, Name))
                          end, Names);
        {error, enotdir} ->
            ok
    end.

assert_recorded(Config, App, Vsn, Dir) ->
    File = filename:join(?config(priv_dir, Config), "applied_patches"),
    ?assertEqual({ok, [{applied_patches, 1, Vsn, [filename:absname(Dir)]}]},
                 file:consult(File)),
    ?assertEqual(filename:absname(Dir), code:lib_dir(App)),
    ?assertEqual([App], rabbit_boot:patched_apps()),
    ?assertNot(filelib:is_file(File ++ ".tmp")).

installed_version_runs(Config) ->
    ?assertEqual(undefined, read_file_term(Config)),
    ?assertEqual([], rpc(Config, rabbit_boot, patched_apps, [])),
    {ok, _} = rpc(Config, application, ensure_all_started, [?APP_A]),
    {ok, _} = rpc(Config, application, ensure_all_started, [?APP_B]),
    ?assertMatch(#{code := "1.0", upgrades := []}, info(Config, ?APP_A)),
    ?assertEqual("1.0", app_vsn(Config, ?APP_A)),
    ?assertEqual(installed_dir(Config, ?APP_A), loaded_from(Config, ?APP_A)).

upgrade_changes_code_and_keeps_env(Config) ->
    #{pid := Pid} = info(Config, ?APP_A),
    ok = rpc(Config, application, set_env, [?APP_A, a, 10]),
    ok = rpc(Config, application, set_env, [?APP_A, set_at_runtime, true]),
    EnvBefore = all_env(Config),
    Dir = make_patch(Config, ?APP_A, "2.0", "1.0"),

    ?assertEqual({ok, []}, upgrade(Config, ?APP_A, Dir)),

    %% The process was upgraded in place.
    ?assertMatch(#{pid := Pid, code := "2.0", upgrades := [{"1.0", "2.0", []}]},
                 info(Config, ?APP_A)),
    ?assertEqual("2.0", lib_vsn(Config, ?APP_A)),
    ?assertEqual(Dir, loaded_from(Config, ?APP_A)),
    ?assertEqual("2.0", app_vsn(Config, ?APP_A)),
    %% The environment set at runtime is kept, a new key from the .app
    %% file is added, the other applications are untouched.
    ?assertEqual({ok, 10}, rpc(Config, application, get_env, [?APP_A, a])),
    ?assertEqual({ok, true},
                 rpc(Config, application, get_env, [?APP_A, set_at_runtime])),
    ?assertEqual({ok, 1}, rpc(Config, application, get_env, [?APP_A, b])),
    ?assertEqual({ok, "2.0"},
                 rpc(Config, application, get_env, [?APP_A, added_in])),
    EnvAfter = all_env(Config),
    ?assertEqual(maps:remove(?APP_A, EnvBefore), maps:remove(?APP_A, EnvAfter)),
    %% The patch is recorded.
    ?assertEqual({applied_patches, 1, installed_vsn(Config), [Dir]},
                 read_file_term(Config)),
    ?assertNot(filelib:is_file(patches_file(Config) ++ ".tmp")),
    ?assertEqual([?APP_A], rpc(Config, rabbit_boot, patched_apps, [])).

upgrade_another_app(Config) ->
    [DirA] = recorded_dirs(Config),
    DirB = make_patch(Config, ?APP_B, "2.0", "1.0"),
    ?assertEqual({ok, []}, upgrade(Config, ?APP_B, DirB)),
    ?assertMatch(#{code := "2.0"}, info(Config, ?APP_B)),
    ?assertEqual([DirA, DirB], recorded_dirs(Config)),
    ?assertEqual([?APP_A, ?APP_B], rpc(Config, rabbit_boot, patched_apps, [])),
    %% The first application is not affected.
    ?assertEqual(DirA, loaded_from(Config, ?APP_A)).

repatch_replaces_entry(Config) ->
    [DirA2, DirB] = recorded_dirs(Config),
    %% A process that stays in the 2.0 code of the library module: it
    %% cannot be purged after the upgrade to 3.0.
    Holder = start_holder(Config, ?APP_A),
    DirA3 = make_patch(Config, ?APP_A, "3.0", "2.0"),

    ?assertEqual({ok, [{lib(?APP_A), soft_purge}]},
                 upgrade(Config, ?APP_A, DirA3)),

    ?assertMatch(#{code := "3.0",
                   upgrades := [{"1.0", "2.0", []}, {"2.0", "3.0", []}]},
                 info(Config, ?APP_A)),
    ?assertEqual(DirA3, loaded_from(Config, ?APP_A)),
    %% A key already in the environment keeps its current value, even
    %% if the new .app file has a different default.
    ?assertEqual({ok, "2.0"},
                 rpc(Config, application, get_env, [?APP_A, added_in])),
    ?assertEqual([DirB, DirA3], recorded_dirs(Config)),
    %% The previous patch is no longer in the code path.
    Path = rpc(Config, code, get_path, []),
    ?assert(lists:member(ebin(DirA3), Path)),
    ?assertNot(lists:member(ebin(DirA2), Path)),
    ?assertEqual([?APP_B, ?APP_A], rpc(Config, rabbit_boot, patched_apps, [])),
    ?assert(rpc(Config, erlang, is_process_alive, [Holder])),
    ok = rpc(Config, persistent_term, put, [{?MODULE, holder}, Holder]).

old_processes_prevent_upgrade(Config) ->
    Holder = rpc(Config, persistent_term, get, [{?MODULE, holder}]),
    Before = file_contents(Config),
    DirA4 = make_patch(Config, ?APP_A, "4.0", "3.0"),

    ?assertEqual({error, {old_processes, lib(?APP_A)}},
                 upgrade(Config, ?APP_A, DirA4)),
    assert_unchanged(Config, ?APP_A, "3.0", Before),

    %% Once the old code is no longer used, the upgrade goes through.
    ok = stop_holder(Config, Holder),
    ?assertEqual({ok, []}, upgrade(Config, ?APP_A, DirA4)),
    ?assertMatch(#{code := "4.0"}, info(Config, ?APP_A)),
    [_, DirA4] = recorded_dirs(Config).

non_writable_location_prevents_upgrade(Config) ->
    Before = file_contents(Config),
    RODir = filename:join(?config(priv_dir, Config), "read-only"),
    ok = filelib:ensure_path(RODir),
    ok = file:change_mode(RODir, 8#555),
    case file:write_file(filename:join(RODir, "probe"), <<>>) of
        ok ->
            ok = file:change_mode(RODir, 8#755),
            {skip, "Running with privileges that ignore file permissions"};
        {error, _} ->
            Var = "RABBITMQ_ENABLED_PLUGINS_FILE",
            Saved = rpc(Config, os, getenv, [Var]),
            DirA5 = make_patch(Config, ?APP_A, "5.0", "4.0"),
            try
                true = rpc(Config, os, putenv,
                           [Var, filename:join(RODir, "enabled_plugins")]),
                ?assertEqual(
                   {error, {cannot_write_applied_patches_file,
                            filename:join(RODir, "applied_patches"), eacces}},
                   upgrade(Config, ?APP_A, DirA5))
            after
                true = rpc(Config, os, putenv, [Var, Saved]),
                ok = file:change_mode(RODir, 8#755)
            end,
            assert_unchanged(Config, ?APP_A, "4.0", Before),
            ?assertEqual({ok, []}, file:list_dir(RODir))
    end.

missing_appup_file(Config) ->
    Before = file_contents(Config),
    Dir = make_patch(Config, ?APP_A, "5.0", "4.0", "no-appup"),
    ok = file:delete(filename:join([Dir, "ebin", atom_to_list(?APP_A) ++ ".appup"])),
    ?assertEqual({error, no_appup_found}, upgrade(Config, ?APP_A, Dir)),
    assert_unchanged(Config, ?APP_A, "4.0", Before).

appup_without_running_version(Config) ->
    Before = file_contents(Config),
    Dir = make_patch(Config, ?APP_A, "5.0", "3.0", "wrong-appup"),
    ?assertEqual({error, {version_not_in_appup, "4.0"}},
                 upgrade(Config, ?APP_A, Dir)),
    assert_unchanged(Config, ?APP_A, "4.0", Before).

missing_app_file(Config) ->
    Before = file_contents(Config),
    Dir = make_patch(Config, ?APP_A, "5.0", "4.0", "no-app"),
    ok = file:delete(filename:join([Dir, "ebin", atom_to_list(?APP_A) ++ ".app"])),
    ?assertEqual({error, {ambiguous_app, Dir}},
                 upgrade(Config, ?APP_A, Dir)),
    assert_unchanged(Config, ?APP_A, "4.0", Before).

invalid_app_file(Config) ->
    Before = file_contents(Config),
    Dir = make_patch(Config, ?APP_A, "5.0", "4.0", "invalid-app"),
    ok = file:write_file(filename:join([Dir, "ebin", atom_to_list(?APP_A) ++ ".app"]),
                         <<"{application, ">>),
    ?assertMatch({error, {parse_error, {_, _, _}}},
                 upgrade(Config, ?APP_A, Dir)),
    assert_unchanged(Config, ?APP_A, "4.0", Before).

app_not_running(Config) ->
    Before = file_contents(Config),
    App = rabbit_patch_test_none,
    Dir = make_patch(Config, App, "2.0", "1.0"),
    ?assertEqual({error, {app_not_running, App}}, upgrade(Config, App, Dir)),
    ?assertEqual(Before, file_contents(Config)).

restart_reapplies_patches(Config) ->
    [DirB, DirA4] = recorded_dirs(Config),
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),

    %% The patches are in the code path, ahead of the installed
    %% applications which are in the plugins directory.
    Path = rpc(Config, code, get_path, []),
    InstalledA = ebin(installed_dir(Config, ?APP_A)),
    ?assert(index(ebin(DirA4), Path) < index(InstalledA, Path)),
    ?assert(index(ebin(DirB), Path) < index(ebin(installed_dir(Config, ?APP_B)), Path)),
    ?assertEqual([?APP_B, ?APP_A], rpc(Config, rabbit_boot, patched_apps, [])),
    ?assertEqual(DirA4, loaded_from(Config, ?APP_A)),
    ?assertEqual(DirB, loaded_from(Config, ?APP_B)),
    {ok, _} = rpc(Config, application, ensure_all_started, [?APP_A]),
    {ok, _} = rpc(Config, application, ensure_all_started, [?APP_B]),
    ?assertMatch(#{code := "4.0", upgrades := []}, info(Config, ?APP_A)),
    ?assertEqual("4.0", lib_vsn(Config, ?APP_A)),
    ?assertEqual("4.0", app_vsn(Config, ?APP_A)),
    %% The environment comes from the patched .app file.
    ?assertEqual({ok, "4.0"},
                 rpc(Config, application, get_env, [?APP_A, added_in])),
    ?assertMatch(#{code := "2.0"}, info(Config, ?APP_B)),
    ?assertEqual("2.0", app_vsn(Config, ?APP_B)).

upgrade_after_restart(Config) ->
    [DirB, DirA4] = recorded_dirs(Config),
    DirA5 = make_patch(Config, ?APP_A, "5.0", "4.0"),
    ?assertEqual({ok, []}, upgrade(Config, ?APP_A, DirA5)),
    ?assertMatch(#{code := "5.0", upgrades := [{"4.0", "5.0", []}]},
                 info(Config, ?APP_A)),
    ?assertEqual([DirB, DirA5], recorded_dirs(Config)),
    Path = rpc(Config, code, get_path, []),
    ?assertNot(lists:member(ebin(DirA4), Path)),
    ?assertEqual(DirA5, loaded_from(Config, ?APP_A)).

restart_ignores_patches_of_other_version(Config) ->
    {applied_patches, 1, _, Dirs} = read_file_term(Config),
    ok = rabbit_ct_broker_helpers:stop_node(Config, 0),
    write_file_term(Config, {applied_patches, 1, "0.0.0-other", Dirs}),
    ok = rabbit_ct_broker_helpers:start_node(Config, 0),

    ?assertEqual([], rpc(Config, rabbit_boot, patched_apps, [])),
    ?assertEqual(installed_dir(Config, ?APP_A), loaded_from(Config, ?APP_A)),
    ?assertEqual(installed_dir(Config, ?APP_B), loaded_from(Config, ?APP_B)),
    Path = rpc(Config, code, get_path, []),
    [?assertNot(lists:member(ebin(Dir), Path)) || Dir <- Dirs],
    %% The file is kept until the next patch.
    ?assertEqual({applied_patches, 1, "0.0.0-other", Dirs},
                 read_file_term(Config)).

upgrade_drops_patches_of_other_version(Config) ->
    {ok, _} = rpc(Config, application, ensure_all_started, [?APP_A]),
    ?assertMatch(#{code := "1.0"}, info(Config, ?APP_A)),
    DirA2 = filename:join(?config(patches_dir, Config),
                          atom_to_list(?APP_A) ++ "-2.0"),
    ?assertEqual({ok, []}, upgrade(Config, ?APP_A, DirA2)),
    ?assertEqual({applied_patches, 1, installed_vsn(Config), [DirA2]},
                 read_file_term(Config)).

restart_fails_on_invalid_file(Config) ->
    ok = rabbit_ct_broker_helpers:stop_node(Config, 0),
    ok = file:write_file(patches_file(Config), <<"not a term">>),
    File = patches_file(Config),
    ?assertMatch({error, {skip, {exit, {applied_patches_file,
                                        {cannot_read_applied_patches_file,
                                         File, _}}}}},
                 rabbit_ct_broker_helpers:start_node(Config, 0)),
    %% The node starts again once the file is removed.
    ok = file:delete(File),
    ok = rabbit_ct_broker_helpers:start_node(Config, 0),
    ?assertEqual([], rpc(Config, rabbit_boot, patched_apps, [])).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

rpc(Config, M, F, A) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A).

restore_pt(Key, undefined) ->
    _ = persistent_term:erase(Key),
    ok;
restore_pt(Key, Value) ->
    persistent_term:put(Key, Value).

upgrade(Config, App, Dir) ->
    rpc(Config, rabbit_patch, upgrade, [App, Dir]).

installed_vsn(Config) ->
    rpc(Config, rabbit_boot, installed_vsn, []).

patches_file(Config) ->
    EnabledPluginsFile = rabbit_ct_broker_helpers:get_node_config(
                           Config, 0, enabled_plugins_file),
    filename:join(filename:dirname(EnabledPluginsFile), "applied_patches").

read_file_term(Config) ->
    case file:consult(patches_file(Config)) of
        {ok, [Term]}    -> Term;
        {error, enoent} -> undefined
    end.

write_file_term(Config, Term) ->
    ok = file:write_file(patches_file(Config),
                         unicode:characters_to_binary(
                           io_lib:format("~tp.~n", [Term]))).

recorded_dirs(Config) ->
    {applied_patches, 1, _, Dirs} = read_file_term(Config),
    Dirs.

file_contents(Config) ->
    file:read_file(patches_file(Config)).

%% Checks that a failed upgrade changed nothing.
assert_unchanged(Config, App, Vsn, FileBefore) ->
    ?assertMatch(#{code := Vsn}, info(Config, App)),
    ?assertEqual(Vsn, lib_vsn(Config, App)),
    ?assertEqual(Vsn, app_vsn(Config, App)),
    ?assertEqual(FileBefore, file_contents(Config)),
    ?assertNot(filelib:is_file(patches_file(Config) ++ ".tmp")).

all_env(Config) ->
    Apps = [App || {App, _, _} <- rpc(Config, application, loaded_applications, [])],
    maps:from_list([{App, lists:sort(rpc(Config, application, get_all_env, [App]))}
                    || App <- Apps]).

info(Config, App) ->
    rpc(Config, srv(App), info, []).

lib_vsn(Config, App) ->
    rpc(Config, lib(App), vsn, []).

app_vsn(Config, App) ->
    {ok, Vsn} = rpc(Config, application, get_key, [App, vsn]),
    Vsn.

%% The application directory the server module is (or would be) loaded
%% from.
loaded_from(Config, App) ->
    Beam = case rpc(Config, code, which, [srv(App)]) of
               non_existing ->
                   rpc(Config, code, where_is_file,
                       [atom_to_list(srv(App)) ++ ".beam"]);
               File ->
                   File
           end,
    filename:dirname(filename:dirname(Beam)).

installed_dir(Config, App) ->
    filename:join(?config(plugins_dir, Config), atom_to_list(App) ++ "-1.0").

start_holder(Config, App) ->
    rpc(Config, erlang, spawn, [lib(App), hold, []]).

stop_holder(Config, Holder) ->
    Ref = make_ref(),
    Holder ! {self(), Ref, stop},
    receive
        {Ref, stopped} -> ok
    after 10000 ->
        exit(holder_did_not_stop)
    end.

srv(App) -> list_to_atom(atom_to_list(App) ++ "_srv").
lib(App) -> list_to_atom(atom_to_list(App) ++ "_lib").
mod_app(App) -> list_to_atom(atom_to_list(App) ++ "_app").
sup(App) -> list_to_atom(atom_to_list(App) ++ "_sup").

ebin(Dir) ->
    filename:join(Dir, "ebin").

index(Elem, List) ->
    index(Elem, List, 1).

index(Elem, [Elem | _], N) -> N;
index(Elem, [_ | Rest], N) -> index(Elem, Rest, N + 1);
index(_, [], _)            -> infinity.

make_patch(Config, App, Vsn, FromVsn) ->
    make_patch(Config, App, Vsn, FromVsn, "").

%% A patch directory for `App' at version `Vsn', with a .appup file
%% that upgrades from `FromVsn'.
make_patch(Config, App, Vsn, FromVsn, Suffix) ->
    Parent = filename:join(?config(patches_dir, Config), Suffix),
    ok = make_app(Parent, App, Vsn, FromVsn),
    filename:join(Parent, atom_to_list(App) ++ "-" ++ Vsn).

%% Builds `Parent/App-Vsn' with:
%%  * an application callback module that starts the supervisor;
%%  * a supervisor (the release handler finds the processes to
%%    upgrade from the top supervisor of every application);
%%  * a server module whose code_change/3 records the upgrades;
%%  * a library module, loaded with `load_module'.
make_app(Parent, App, Vsn, FromVsn) ->
    Dir = filename:join(Parent, atom_to_list(App) ++ "-" ++ Vsn),
    Ebin = ebin(Dir),
    Src = filename:join(Dir, "src"),
    ok = filelib:ensure_path(Ebin),
    ok = filelib:ensure_path(Src),
    Modules = [{mod_app(App), app_module(App, Vsn)},
               {sup(App), sup_module(App, Vsn)},
               {srv(App), srv_module(App, Vsn)},
               {lib(App), lib_module(App, Vsn)}],
    lists:foreach(
      fun({Mod, Code}) ->
              File = filename:join(Src, atom_to_list(Mod) ++ ".erl"),
              ok = file:write_file(File, Code),
              {ok, Mod} = compile:file(File, [{outdir, Ebin}, debug_info,
                                              return_errors])
      end, Modules),
    AppSpec = {application, App,
               [{description, "rabbit_patch_SUITE test application"},
                {vsn, Vsn},
                {modules, [Mod || {Mod, _} <- Modules]},
                {registered, [srv(App)]},
                {applications, [kernel, stdlib]},
                {mod, {mod_app(App), []}},
                {env, [{a, 1}, {b, 1}] ++
                     [{added_in, Vsn} || FromVsn =/= none]}]},
    ok = write_term(filename:join(Ebin, atom_to_list(App) ++ ".app"), AppSpec),
    case FromVsn of
        none ->
            ok;
        _ ->
            Instructions = [{load_module, lib(App), soft_purge, soft_purge, []},
                            {update, srv(App), {advanced, []},
                             soft_purge, soft_purge, []}],
            Appup = {Vsn, [{FromVsn, Instructions}], [{FromVsn, []}]},
            ok = write_term(filename:join(Ebin, atom_to_list(App) ++ ".appup"),
                            Appup)
    end.

write_term(File, Term) ->
    file:write_file(File, io_lib:format("~tp.~n", [Term])).

wait_until(_Pred, 0) ->
    error(timeout);
wait_until(Pred, N) ->
    case Pred() of
        true ->
            ok;
        false ->
            receive after 50 -> ok end,
            wait_until(Pred, N - 1)
    end.

worker_in_patch() ->
    case [P || P <- processes(), stack_has_module(P, rabbit_patch)] of
        [P] ->
            P
    end.

stack_has_module(Pid, Mod) ->
    case process_info(Pid, current_stacktrace) of
        {current_stacktrace, Stack} ->
            lists:keymember(Mod, 1, Stack);
        _ ->
            false
    end.

app_module(App, Vsn) ->
    io_lib:format(
      "-module(~ts).~n"
      "-vsn(~tp).~n"
      "-behaviour(application).~n"
      "-export([start/2, stop/1]).~n"
      "start(_, _) -> supervisor:start_link({local, ~ts}, ~ts, []).~n"
      "stop(_) -> ok.~n",
      [mod_app(App), Vsn, sup(App), sup(App)]).

sup_module(App, Vsn) ->
    io_lib:format(
      "-module(~ts).~n"
      "-vsn(~tp).~n"
      "-behaviour(supervisor).~n"
      "-export([init/1]).~n"
      "init([]) ->~n"
      "    {ok, {#{strategy => one_for_one},~n"
      "          [#{id => ~ts, start => {~ts, start_link, []},~n"
      "             modules => [~ts]}]}}.~n",
      [sup(App), Vsn, srv(App), srv(App), srv(App)]).

waiting_srv(App) ->
    io_lib:format(
      "-module(~ts).~n"
      "-behaviour(gen_server).~n"
      "-export([start_link/0]).~n"
      "-export([init/1, handle_call/3, handle_cast/2, code_change/3]).~n"
      "start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).~n"
      "init([]) -> {ok, #{}}.~n"
      "handle_call(_, _, S) -> {reply, ok, S}.~n"
      "handle_cast(_, S) -> {noreply, S}.~n"
      "code_change(_, S, _) ->~n"
      "    rabbit_patch_overlap_waiter ! {ready, self()},~n"
      "    receive go -> ok end,~n"
      "    {ok, S}.~n",
      [srv(App)]).

rejecting_srv(App) ->
    io_lib:format(
      "-module(~ts).~n"
      "-behaviour(gen_server).~n"
      "-export([start_link/0]).~n"
      "-export([init/1, handle_call/3, handle_cast/2, code_change/3]).~n"
      "start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).~n"
      "init([]) -> {ok, #{}}.~n"
      "handle_call(_, _, S) -> {reply, ok, S}.~n"
      "handle_cast(_, S) -> {noreply, S}.~n"
      "code_change(_, _, _) -> {error, nope}.~n",
      [srv(App)]).

srv_module(App, Vsn) ->
    io_lib:format(
      "-module(~ts).~n"
      "-vsn(~tp).~n"
      "-behaviour(gen_server).~n"
      "-export([start_link/0, info/0]).~n"
      "-export([init/1, handle_call/3, handle_cast/2, code_change/3]).~n"
      "start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).~n"
      "info() -> gen_server:call(?MODULE, info).~n"
      "init([]) -> {ok, #{started => ~tp, upgrades => []}}.~n"
      "handle_call(info, _, S) -> {reply, S#{code => ~tp, pid => self()}, S}.~n"
      "handle_cast(_, S) -> {noreply, S}.~n"
      "code_change(Old, #{upgrades := U} = S, Extra) ->~n"
      "    {ok, S#{upgrades => U ++ [{Old, ~tp, Extra}]}}.~n",
      [srv(App), Vsn, Vsn, Vsn, Vsn]).

lib_module(App, Vsn) ->
    io_lib:format(
      "-module(~ts).~n"
      "-vsn(~tp).~n"
      "-export([vsn/0, hold/0]).~n"
      "vsn() -> ~tp.~n"
      "hold() -> receive {From, Ref, stop} -> From ! {Ref, stopped} end.~n",
      [lib(App), Vsn, Vsn]).
