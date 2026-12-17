%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Unit tests of `rabbit_boot' (location and content of the applied
%% patches file, code path at boot) and of the handling of patched
%% plugins by `rabbit_plugins'.
%%
%% The testcases change environment variables, persistent terms and the
%% code path of the test node: they run sequentially and restore them.

-module(unit_rabbit_boot_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-compile([export_all, nowarn_export_all]).

-define(ENV_VARS, ["RABBITMQ_ENABLED_PLUGINS_FILE",
                   "ENABLED_PLUGINS_FILE",
                   "SYS_PREFIX"]).
-define(PT_PATCH_EBINS, {rabbit_boot, patch_ebins}).
-define(PT_INSTALLED_VSN, {rabbit_boot, installed_vsn}).
-define(PT_INSTALLED_ENV_DIR, {rabbit_boot, installed_env_dir}).
-define(VSN, "4.9.9").

all() ->
    [
     {group, file_location},
     {group, file_content},
     {group, code_path}
    ].

groups() ->
    [
     {file_location, [], [
                          file_from_prefixed_var,
                          file_from_unprefixed_var,
                          prefixed_var_takes_precedence,
                          empty_prefixed_var_is_ignored,
                          default_file_with_sys_prefix,
                          default_file_without_sys_prefix,
                          empty_vars_use_default_file
                         ]},
     {file_content, [], [
                         read_missing_file,
                         read_valid_file,
                         read_wrong_format_version,
                         read_invalid_dirs,
                         read_several_terms,
                         read_syntax_error,
                         read_unreadable_file,
                         stage_and_commit,
                         stage_and_discard,
                         stage_fails_when_tmp_file_exists,
                         stage_removes_tmp_when_the_write_fails,
                         stage_drops_tmp_when_the_sync_fails,
                         stage_in_non_writable_dir,
                         stage_in_missing_dir,
                         stage_without_installed_vsn,
                         commit_without_tmp_file,
                         commit_keeps_tmp_when_the_rename_fails,
                         unicode_dirs_roundtrip,
                         installed_vsn_is_read_from_rabbit_app,
                         installed_vsn_is_cached
                        ]},
     {code_path, [], [
                      dir_to_app_one_app_file,
                      dir_to_app_no_app_file,
                      dir_to_app_several_app_files,
                      dir_to_app_wildcard_chars_in_dirname,
                      patched_apps_from_persistent_term,
                      add_patch_paths_without_file,
                      add_patch_paths_puts_patches_in_front,
                      add_patch_paths_ignores_other_version,
                      add_patch_paths_ignores_unknown_installed_version,
                      add_patch_paths_fails_on_invalid_file,
                      add_patch_paths_fails_on_relative_dir,
                      add_patch_paths_ignores_uncommitted_manifest,
                      add_patch_paths_fails_on_missing_dir,
                      add_patch_paths_fails_on_unreadable_dir,
                      add_patch_paths_keeps_wildcard_chars_in_dirname,
                      add_patch_paths_fails_on_ambiguous_directory,
                      add_patch_paths_drops_removed_module,
                      restart_keeps_installed_plugins_dir,
                      plugin_dir_of_patched_app_not_added,
                      plugin_probe_reads_the_patched_ebin,
                      plugin_probe_reads_patch_dir_with_wildcard_chars,
                      plugin_dir_of_unpatched_app_added
                     ]}
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    Saved = [{Var, os:getenv(Var)} || Var <- ?ENV_VARS],
    [os:unsetenv(Var) || Var <- ?ENV_VARS],
    SavedPTs = [{Key, persistent_term:get(Key, undefined)}
                || Key <- [?PT_PATCH_EBINS, ?PT_INSTALLED_VSN,
                           ?PT_INSTALLED_ENV_DIR]],
    _ = persistent_term:erase(?PT_PATCH_EBINS),
    _ = persistent_term:erase(?PT_INSTALLED_VSN),
    _ = persistent_term:erase(?PT_INSTALLED_ENV_DIR),
    Dir = filename:join(?config(priv_dir, Config), Testcase),
    ok = filelib:ensure_path(Dir),
    rabbit_ct_helpers:set_config(Config, [{saved_env, Saved},
                                          {saved_pts, SavedPTs},
                                          {saved_code_path, code:get_path()},
                                          {tc_dir, Dir}]).

end_per_testcase(_Testcase, Config) ->
    %% Make the directory writable again so that CT can clean up.
    Dir = ?config(tc_dir, Config),
    _ = file:change_mode(Dir, 8#755),
    [case Value of
         false -> os:unsetenv(Var);
         _     -> os:putenv(Var, Value)
     end || {Var, Value} <- ?config(saved_env, Config)],
    [case Value of
         undefined -> persistent_term:erase(Key);
         _         -> persistent_term:put(Key, Value)
     end || {Key, Value} <- ?config(saved_pts, Config)],
    true = code:set_path(?config(saved_code_path, Config)),
    ok.

%% -------------------------------------------------------------------
%% Location of the file.
%% -------------------------------------------------------------------

file_from_prefixed_var(_Config) ->
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE", "/a/b/enabled_plugins"),
    ?assertEqual("/a/b/applied_patches", rabbit_boot:applied_patches_file()),
    %% The name of the enabled plugins file does not matter.
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE", "/a/c/my_plugins"),
    ?assertEqual("/a/c/applied_patches", rabbit_boot:applied_patches_file()).

file_from_unprefixed_var(_Config) ->
    true = os:putenv("ENABLED_PLUGINS_FILE", "/x/y/enabled_plugins"),
    ?assertEqual("/x/y/applied_patches", rabbit_boot:applied_patches_file()).

prefixed_var_takes_precedence(_Config) ->
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE", "/prefixed/enabled_plugins"),
    true = os:putenv("ENABLED_PLUGINS_FILE", "/unprefixed/enabled_plugins"),
    true = os:putenv("SYS_PREFIX", "/sys_prefix"),
    ?assertEqual("/prefixed/applied_patches", rabbit_boot:applied_patches_file()).

empty_prefixed_var_is_ignored(_Config) ->
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE", ""),
    true = os:putenv("ENABLED_PLUGINS_FILE", "/unprefixed/enabled_plugins"),
    ?assertEqual("/unprefixed/applied_patches", rabbit_boot:applied_patches_file()).

default_file_with_sys_prefix(_Config) ->
    case os:type() of
        {win32, _} ->
            {skip, "SYS_PREFIX is not used on Windows"};
        _ ->
            true = os:putenv("SYS_PREFIX", "/opt/rabbitmq"),
            ?assertEqual("/opt/rabbitmq/etc/rabbitmq/applied_patches",
                         rabbit_boot:applied_patches_file())
    end.

default_file_without_sys_prefix(_Config) ->
    case os:type() of
        {win32, _} ->
            {skip, "SYS_PREFIX is not used on Windows"};
        _ ->
            ?assertEqual("/etc/rabbitmq/applied_patches",
                         rabbit_boot:applied_patches_file())
    end.

empty_vars_use_default_file(_Config) ->
    case os:type() of
        {win32, _} ->
            {skip, "SYS_PREFIX is not used on Windows"};
        _ ->
            [true = os:putenv(Var, "") || Var <- ?ENV_VARS],
            ?assertEqual("/etc/rabbitmq/applied_patches",
                         rabbit_boot:applied_patches_file())
    end.

%% -------------------------------------------------------------------
%% Content of the file.
%% -------------------------------------------------------------------

read_missing_file(Config) ->
    use_dir(Config),
    ?assertEqual({ok, undefined, []}, rabbit_boot:read_patches()).

read_valid_file(Config) ->
    File = use_dir(Config),
    write_term(File, {applied_patches, 1, ?VSN, ["/p/a-2", "/p/b-3"]}),
    ?assertEqual({ok, ?VSN, ["/p/a-2", "/p/b-3"]}, rabbit_boot:read_patches()),
    write_term(File, {applied_patches, 1, ?VSN, []}),
    ?assertEqual({ok, ?VSN, []}, rabbit_boot:read_patches()).

read_wrong_format_version(Config) ->
    File = use_dir(Config),
    write_term(File, {applied_patches, 2, ?VSN, ["/p/a-2"]}),
    ?assertEqual({error, {invalid_applied_patches_file, File}},
                 rabbit_boot:read_patches()).

read_invalid_dirs(Config) ->
    File = use_dir(Config),
    lists:foreach(
      fun(Term) ->
              write_term(File, Term),
              ?assertEqual({error, {invalid_applied_patches_file, File}},
                           rabbit_boot:read_patches())
      end,
      [{applied_patches, 1, ?VSN, [a_dir]},
       {applied_patches, 1, ?VSN, ["/ok"|bad]},
       {applied_patches, 1, ?VSN, ["rel/app"]},
       {applied_patches, 1, ?VSN, [""]},
       {applied_patches, 1, ?VSN, ["C:rel"]},
       {applied_patches, 1, ?VSN, ["/p/a-2", 42]},
       {applied_patches, 1, ?VSN, <<"/p/a-2">>},
       {applied_patches, 1, list_to_atom(?VSN), ["/p/a-2"]},
       {applied_patches, 1, ?VSN},
       [{applied_patches, 1, ?VSN, ["/p/a-2"]}]]),
    ok = file:write_file(File, <<"{applied_patches, 1, [52,46,57|oops], [\"/p\"]}.\n">>),
    ?assertEqual({error, {invalid_applied_patches_file, File}},
                 rabbit_boot:read_patches()).

read_several_terms(Config) ->
    File = use_dir(Config),
    ok = file:write_file(File, <<"{applied_patches, 1, \"4.9.9\", []}.\n"
                                 "{applied_patches, 1, \"4.9.9\", []}.\n">>),
    ?assertEqual({error, {invalid_applied_patches_file, File}},
                 rabbit_boot:read_patches()),
    ok = file:write_file(File, <<>>),
    ?assertEqual({error, {invalid_applied_patches_file, File}},
                 rabbit_boot:read_patches()).

read_syntax_error(Config) ->
    File = use_dir(Config),
    ok = file:write_file(File, <<"{applied_patches, 1, \"4.9.9\", [">>),
    ?assertMatch({error, {cannot_read_applied_patches_file, File, _}},
                 rabbit_boot:read_patches()).

read_unreadable_file(Config) ->
    File = use_dir(Config),
    write_term(File, {applied_patches, 1, ?VSN, []}),
    ok = file:change_mode(File, 8#000),
    Result = try
                 case file:read_file(File) of
                     {ok, _} ->
                         skip;
                     {error, _} ->
                         ?assertEqual({error, {cannot_read_applied_patches_file,
                                               File, eacces}},
                                      rabbit_boot:read_patches())
                 end
             after
                 ok = file:change_mode(File, 8#644)
             end,
    case Result of
        skip ->
            {skip, "Running with privileges that ignore file permissions"};
        ok ->
            ?assertMatch({ok, _}, file:read_file(File))
    end.

stage_and_commit(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    Dirs = ["/p/a-2", "/p/b-3"],
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    {ok, Staged} = rabbit_boot:stage_patches(Dirs),
    %% Nothing is visible until the commit.
    ?assert(filelib:is_regular(Tmp)),
    ?assertNot(filelib:is_file(File)),
    ?assertEqual({ok, undefined, []}, rabbit_boot:read_patches()),
    ?assertEqual(undefined, persistent_term:get(?PT_PATCH_EBINS, undefined)),
    ?assertEqual(ok, rabbit_boot:commit_patches(Staged)),
    ?assertNot(filelib:is_file(Tmp)),
    ?assertEqual({ok, ?VSN, Dirs}, rabbit_boot:read_patches()),
    ?assertEqual({ok, [{applied_patches, 1, ?VSN, Dirs}]}, file:consult(File)),
    ?assertEqual(["/p/a-2/ebin", "/p/b-3/ebin"],
                 persistent_term:get(?PT_PATCH_EBINS)).

stage_and_discard(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    write_term(File, {applied_patches, 1, ?VSN, ["/p/a-2"]}),
    {ok, Before} = file:read_file(File),
    {ok, Staged} = rabbit_boot:stage_patches(["/p/a-3"]),
    ?assert(filelib:is_regular(Tmp)),
    ?assertEqual(ok, rabbit_boot:discard_patches(Staged)),
    ?assertNot(filelib:is_file(Tmp)),
    ?assertEqual({ok, Before}, file:read_file(File)),
    ?assertEqual(undefined, persistent_term:get(?PT_PATCH_EBINS, undefined)),
    %% Discarding twice is fine.
    ?assertEqual(ok, rabbit_boot:discard_patches(Staged)).

%% A temporary file left by a crashed upgrade must not be replaced.
%% The real file stays as it is until that temporary file is removed.

stage_fails_when_tmp_file_exists(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    write_term(File, {applied_patches, 1, ?VSN, ["/p/kept"]}),
    {ok, Before} = file:read_file(File),
    Stale = <<"left by a crashed upgrade">>,
    ok = file:write_file(Tmp, Stale),
    Hint = lists:flatten([Tmp,
                          " is an uncommitted manifest. Another upgrade may "
                          "still be using it. If none is, remove it. It is "
                          "not a complete manifest"]),
    ?assertEqual({error, {cannot_write_applied_patches_file, Tmp, eexist,
                          Hint}},
                 rabbit_boot:stage_patches(["/p/a-2"])),
    ?assertEqual({ok, Stale}, file:read_file(Tmp)),
    ?assertEqual({ok, Before}, file:read_file(File)),
    ?assertEqual(undefined, persistent_term:get(?PT_PATCH_EBINS, undefined)).

%% `file:write_file/3' creates the temporary file before writing it.
%% A failed write must not leave that file, or the next stage stops
%% on `eexist' even though no upgrade ran.

stage_removes_tmp_when_the_write_fails(Config) ->
    case os:find_executable("unshare") of
        false ->
            {skip, "unshare is not available"};
        Unshare ->
            case user_namespace(Unshare) of
                false ->
                    {skip, "User namespaces are not available"};
                true ->
                    full_disk_probe(Config, Unshare)
            end
    end.

full_disk_probe(Config, Unshare) ->
    Dir = filename:join(?config(tc_dir, Config), "full"),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Script = filename:join(?config(tc_dir, Config), "stage_probe.escript"),
    Ebin = filename:dirname(code:which(rabbit_boot)),
    ok = file:write_file(Script, probe_script(Ebin)),
    ok = file:change_mode(Script, 8#755),
    Port = open_port({spawn_executable, Unshare},
                     [{args, ["--user", "--map-root-user", "--mount",
                              Script, Dir]},
                      exit_status, binary, stderr_to_stdout]),
    {ok, Out} = collect_port(Port, [], 20000),
    case string:prefix(Out, "skip ") of
        nomatch ->
            {ok, Term, _} = erl_scan:string(Out),
            {ok, {Res1, TmpLeft, Res2}} = erl_parse:parse_term(Term),
            File = filename:join(Dir, "applied_patches"),
            ?assertEqual({error, {cannot_write_applied_patches_file,
                                  File, enospc}}, Res1),
            ?assertNot(TmpLeft),
            ?assertMatch({ok, _}, Res2);
        _ ->
            {skip, "Cannot mount a small tmpfs"}
    end.

probe_script(Ebin) ->
    ["#!/usr/bin/env escript\n",
     "%%! -noshell -pa ", Ebin, "\n",
     "main([Dir]) ->\n",
     "    Mount = os:cmd(\"mount -t tmpfs -o size=8k,mode=755 tmpfs \" ++ Dir ++ \" 2>&1; printf %s $?\"),\n",
     "    case lists:suffix(\"0\", Mount) of\n",
     "        false ->\n",
     "            io:format(\"skip ~ts\", [Mount]);\n",
     "        true ->\n",
     "            Pad = filename:join(Dir, \"pad\"),\n",
     "            {ok, Fd} = file:open(Pad, [write, raw, binary]),\n",
     "            fill(Fd),\n",
     "            ok = file:close(Fd),\n",
     "            os:putenv(\"RABBITMQ_ENABLED_PLUGINS_FILE\", filename:join(Dir, \"enabled_plugins\")),\n",
     "            persistent_term:put({rabbit_boot, installed_vsn}, \"4.9.9\"),\n",
     "            Res1 = rabbit_boot:stage_patches([\"/p/a\"]),\n",
     "            TmpLeft = filelib:is_regular(filename:join(Dir, \"applied_patches.tmp\")),\n",
     "            ok = file:delete(Pad),\n",
     "            Res2 = rabbit_boot:stage_patches([\"/p/a\"]),\n",
     "            io:format(\"~w.\", [{Res1, TmpLeft, Res2}])\n",
     "    end.\n",
     "fill(Fd) -> fill(Fd, 1024).\n",
     "fill(_, 0) -> io:format(\"disk did not fill\"), halt(1);\n",
     "fill(Fd, N) ->\n",
     "    case file:write(Fd, binary:copy(<<0>>, 1024)) of\n",
     "        ok -> fill(Fd, N - 1);\n",
     "        {error, enospc} -> drain(Fd);\n",
     "        {error, Reason} -> io:format(\"fill ~w\", [Reason]), halt(1)\n",
     "    end.\n",
     "drain(Fd) ->\n",
     "    case file:write(Fd, <<0>>) of\n",
     "        ok -> drain(Fd);\n",
     "        {error, enospc} -> ok;\n",
     "        {error, Reason} -> io:format(\"drain ~w\", [Reason]), halt(1)\n",
     "    end.\n"].

%% A crash after the rename of an unsynced file can leave
%% `applied_patches' empty, and boot then refuses to start.

stage_drops_tmp_when_the_sync_fails(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    ok = meck:new(file, [unstick, passthrough, no_link]),
    ok = meck:expect(file, sync, fun(_Fd) -> {error, eio} end),
    try
        ?assertEqual({error, {cannot_write_applied_patches_file, File, eio}},
                     rabbit_boot:stage_patches(["/p/a-2"])),
        ?assertNot(filelib:is_regular(Tmp)),
        ?assertNot(filelib:is_file(File))
    after
        meck:unload(file)
    end.

user_namespace(Unshare) ->
    Port = open_port({spawn_executable, Unshare},
                     [{args, ["--user", "--map-root-user", "--mount", "true"]},
                      exit_status, binary, stderr_to_stdout]),
    case collect_port(Port, [], 5000) of
        {ok, _} -> true;
        {error, _, _} -> false
    end.

collect_port(Port, Acc, Timeout) ->
    receive
        {Port, {data, Data}} ->
            collect_port(Port, [Data | Acc], Timeout);
        {Port, {exit_status, 0}} ->
            {ok, binary_to_list(iolist_to_binary(lists:reverse(Acc)))};
        {Port, {exit_status, Status}} ->
            {error, Status, binary_to_list(iolist_to_binary(lists:reverse(Acc)))}
    after Timeout ->
            {error, timeout, binary_to_list(iolist_to_binary(lists:reverse(Acc)))}
    end.

stage_in_non_writable_dir(Config) ->
    File = use_dir(Config),
    Dir = filename:dirname(File),
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    write_term(File, {applied_patches, 1, ?VSN, ["/p/a-2"]}),
    {ok, Before} = file:read_file(File),
    ok = file:change_mode(Dir, 8#555),
    case file:write_file(filename:join(Dir, "probe"), <<>>) of
        ok ->
            {skip, "Running with privileges that ignore file permissions"};
        {error, _} ->
            ?assertEqual({error, {cannot_write_applied_patches_file, File, eacces}},
                         rabbit_boot:stage_patches(["/p/a-3"])),
            ?assertNot(filelib:is_file(File ++ ".tmp")),
            ?assertEqual({ok, Before}, file:read_file(File))
    end.

stage_in_missing_dir(Config) ->
    Dir = filename:join(?config(tc_dir, Config), "missing"),
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE",
                     filename:join(Dir, "enabled_plugins")),
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    ?assertEqual({error, {cannot_write_applied_patches_file,
                          filename:join(Dir, "applied_patches"), enoent}},
                 rabbit_boot:stage_patches(["/p/a-2"])).

stage_without_installed_vsn(Config) ->
    File = use_dir(Config),
    persistent_term:put(?PT_INSTALLED_VSN, undefined),
    ?assertEqual({error, cannot_determine_installed_version},
                 rabbit_boot:stage_patches(["/p/a-2"])),
    ?assertNot(filelib:is_file(File ++ ".tmp")).

commit_without_tmp_file(Config) ->
    File = use_dir(Config),
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    {ok, Staged} = rabbit_boot:stage_patches(["/p/a-2"]),
    ok = file:delete(File ++ ".tmp"),
    ?assertMatch({error, {cannot_write_applied_patches_file, File, enoent}},
                 rabbit_boot:commit_patches(Staged)),
    ?assertNot(filelib:is_file(File)),
    ?assertEqual(undefined, persistent_term:get(?PT_PATCH_EBINS, undefined)).

%% The code path has already switched. The temporary file is the only
%% copy of the new manifest, and it blocks the next stage.

commit_keeps_tmp_when_the_rename_fails(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    {ok, Staged} = rabbit_boot:stage_patches(["/p/a-2"]),
    {ok, TmpBefore} = file:read_file(Tmp),
    ok = file:make_dir(File),
    ?assertMatch({error, {cannot_write_applied_patches_file, File, _}},
                 rabbit_boot:commit_patches(Staged)),
    ?assertEqual({ok, TmpBefore}, file:read_file(Tmp)),
    ?assertEqual(undefined, persistent_term:get(?PT_PATCH_EBINS, undefined)).

unicode_dirs_roundtrip(Config) ->
    use_dir(Config),
    persistent_term:put(?PT_INSTALLED_VSN, ?VSN),
    Dirs = ["/opt/patchés/rabbit_mqtt-4.2.1", "/opt/パッチ/rabbit-4.2.1"],
    {ok, Staged} = rabbit_boot:stage_patches(Dirs),
    ok = rabbit_boot:commit_patches(Staged),
    ?assertEqual({ok, ?VSN, Dirs}, rabbit_boot:read_patches()).

installed_vsn_is_read_from_rabbit_app(_Config) ->
    ok = application:load(rabbit),
    {ok, Vsn} = application:get_key(rabbit, vsn),
    ?assertEqual(Vsn, rabbit_boot:installed_vsn()),
    ?assertEqual(Vsn, persistent_term:get(?PT_INSTALLED_VSN)).

installed_vsn_is_cached(_Config) ->
    persistent_term:put(?PT_INSTALLED_VSN, "1.2.3"),
    ?assertEqual("1.2.3", rabbit_boot:installed_vsn()),
    persistent_term:put(?PT_INSTALLED_VSN, undefined),
    ?assertEqual(undefined, rabbit_boot:installed_vsn()).

%% -------------------------------------------------------------------
%% Code path.
%% -------------------------------------------------------------------

dir_to_app_one_app_file(Config) ->
    Dir = make_app(Config, "patches", my_app, "2.0"),
    ?assertEqual({ok, my_app}, rabbit_boot:dir_to_app(Dir)),
    %% The name comes from the .app file, not from the directory name.
    Other = make_app(Config, "patches", other_app, "2.0", "renamed"),
    ?assertEqual({ok, other_app}, rabbit_boot:dir_to_app(Other)).

dir_to_app_no_app_file(Config) ->
    Dir = filename:join(?config(tc_dir, Config), "empty"),
    ok = filelib:ensure_path(filename:join(Dir, "ebin")),
    ?assertEqual(error, rabbit_boot:dir_to_app(Dir)),
    ?assertEqual({error, enoent},
                 rabbit_boot:dir_to_app(filename:join(Dir, "missing"))).

dir_to_app_several_app_files(Config) ->
    Dir = make_app(Config, "patches", my_app, "2.0"),
    ok = file:write_file(filename:join([Dir, "ebin", "another.app"]), <<>>),
    ?assertEqual(error, rabbit_boot:dir_to_app(Dir)).

%% `[' in a directory name is a literal. `filelib:wildcard/1' would
%% treat it as a pattern and report that the `.app' file is missing.

dir_to_app_wildcard_chars_in_dirname(Config) ->
    Dir = make_app(Config, "patches", my_app, "2.0", "patch[1]"),
    ?assertEqual({ok, my_app}, rabbit_boot:dir_to_app(Dir)).

patched_apps_from_persistent_term(Config) ->
    ?assertEqual([], rabbit_boot:patched_apps()),
    A = make_app(Config, "patches", app_a, "2.0"),
    B = make_app(Config, "patches", app_b, "3.0"),
    Gone = filename:join(?config(tc_dir, Config), "gone"),
    persistent_term:put(?PT_PATCH_EBINS, [filename:join(D, "ebin")
                                          || D <- [A, Gone, B]]),
    ?assertEqual([app_a, app_b], rabbit_boot:patched_apps()).

add_patch_paths_without_file(Config) ->
    use_dir(Config),
    Path = code:get_path(),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(Path, code:get_path()),
    ?assertEqual([], rabbit_boot:patched_apps()).

add_patch_paths_puts_patches_in_front(Config) ->
    File = use_dir(Config),
    Installed = make_app(Config, "installed", app_a, "1.0"),
    true = code:add_pathz(filename:join(Installed, "ebin")),
    A = make_app(Config, "patches", app_a, "2.0"),
    B = make_app(Config, "patches", app_b, "2.0"),
    write_term(File, {applied_patches, 1, ?VSN, [A, B]}),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    [First, Second | _] = Path = code:get_path(),
    ?assertEqual(lists:sort([ebin(A), ebin(B)]), lists:sort([First, Second])),
    ?assert(index(ebin(A), Path) < index(ebin(Installed), Path)),
    ?assertEqual([ebin(A), ebin(B)], persistent_term:get(?PT_PATCH_EBINS)),
    ?assertEqual([app_a, app_b], rabbit_boot:patched_apps()),
    %% The patched version is the one the code server finds.
    ?assertEqual(filename:join(ebin(A), "app_a.app"),
                 code:where_is_file("app_a.app")).

add_patch_paths_ignores_other_version(Config) ->
    File = use_dir(Config),
    A = make_app(Config, "patches", app_a, "2.0"),
    write_term(File, {applied_patches, 1, "0.0.1", [A]}),
    Path = code:get_path(),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(Path, code:get_path()),
    ?assertEqual([], rabbit_boot:patched_apps()),
    %% The file is left as is: it is rewritten by the next patch.
    ?assertEqual({ok, "0.0.1", [A]}, rabbit_boot:read_patches()).

add_patch_paths_ignores_unknown_installed_version(Config) ->
    File = use_dir(Config),
    A = make_app(Config, "patches", app_a, "2.0"),
    write_term(File, {applied_patches, 1, ?VSN, [A]}),
    Path = code:get_path(),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(undefined)),
    ?assertEqual(Path, code:get_path()),
    ?assertEqual([], rabbit_boot:patched_apps()).

add_patch_paths_fails_on_invalid_file(Config) ->
    File = use_dir(Config),
    write_term(File, {applied_patches, 99, ?VSN, []}),
    ?assertExit({applied_patches_file, {invalid_applied_patches_file, File}},
                rabbit_boot:add_patch_paths(?VSN)).

%% `code:replace_path/2' keeps a relative directory, and the code server
%% resolves it against the cwd. The directory existing is not enough.

add_patch_paths_fails_on_relative_dir(Config) ->
    File = use_dir(Config),
    Dir = make_app(Config, "patches", app_a, "2.0"),
    Rel = filename:basename(Dir),
    {ok, Cwd} = file:get_cwd(),
    ok = file:set_cwd(filename:dirname(Dir)),
    try
        ?assert(filelib:is_dir(Rel)),
        write_term(File, {applied_patches, 1, ?VSN, [Rel]}),
        Path = code:get_path(),
        ?assertExit({applied_patches_file,
                     {invalid_applied_patches_file, File}},
                    rabbit_boot:add_patch_paths(?VSN)),
        ?assertEqual(Path, code:get_path())
    after
        ok = file:set_cwd(Cwd)
    end.

%% A valid temporary manifest is not applied. Boot uses the committed
%% file, or stays unpatched when that file is missing.

add_patch_paths_ignores_uncommitted_manifest(Config) ->
    File = use_dir(Config),
    Tmp = File ++ ".tmp",
    A = make_app(Config, "patches", app_a, "2.0"),
    B = make_app(Config, "patches", app_b, "2.0"),
    Path = code:get_path(),
    write_term(Tmp, {applied_patches, 1, ?VSN, ["/ok"|bad]}),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(Path, code:get_path()),
    write_term(Tmp, {applied_patches, 1, ?VSN, [B]}),
    {ok, TmpBefore} = file:read_file(Tmp),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(Path, code:get_path()),
    ?assertEqual({ok, TmpBefore}, file:read_file(Tmp)),
    ?assertNot(filelib:is_file(File)),
    write_term(File, {applied_patches, 1, ?VSN, [A]}),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(ebin(A), hd(code:get_path())),
    ?assertNot(lists:member(ebin(B), code:get_path())),
    ?assertEqual({ok, TmpBefore}, file:read_file(Tmp)),
    ?assertEqual({ok, ?VSN, [A]}, rabbit_boot:read_patches()).

add_patch_paths_fails_on_missing_dir(Config) ->
    File = use_dir(Config),
    Gone = filename:join(?config(tc_dir, Config), "gone"),
    write_term(File, {applied_patches, 1, ?VSN, [Gone]}),
    ?assertExit({cannot_add_patch_path, Gone, bad_directory},
                rabbit_boot:add_patch_paths(?VSN)).

%% `code:add_patha/1' accepts an `ebin' that cannot be listed.
%% That is not the same as a directory with no single `.app' file.

add_patch_paths_fails_on_unreadable_dir(Config) ->
    File = use_dir(Config),
    Dir = make_app(Config, "patches", app_a, "2.0"),
    Ebin = ebin(Dir),
    ok = file:change_mode(Ebin, 8#111),
    try
        case file:list_dir(Ebin) of
            {ok, _} ->
                {skip, "Running with privileges that ignore file permissions"};
            {error, eacces} ->
                write_term(File, {applied_patches, 1, ?VSN, [Dir]}),
                ?assertExit({cannot_add_patch_path, Dir, eacces},
                            rabbit_boot:add_patch_paths(?VSN))
        end
    after
        ok = file:change_mode(Ebin, 8#755)
    end.

add_patch_paths_keeps_wildcard_chars_in_dirname(Config) ->
    File = use_dir(Config),
    %% The basename up to the first `-' is the application name.
    %% `code:replace_path/2' rejects anything else.
    Dir = make_app(Config, "patches", my_app, "2.0", "my_app-patch[1]"),
    write_term(File, {applied_patches, 1, ?VSN, [Dir]}),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertEqual(ebin(Dir), hd(code:get_path())),
    ?assertEqual([ebin(Dir)], persistent_term:get(?PT_PATCH_EBINS)),
    ?assertEqual([my_app], rabbit_boot:patched_apps()).

%% A listed `ebin' with no single `.app' file is not an application.
%% Boot refuses it, the same way it refuses a missing directory.

add_patch_paths_fails_on_ambiguous_directory(Config) ->
    File = use_dir(Config),
    Empty = filename:join(?config(tc_dir, Config), "empty"),
    ok = filelib:ensure_path(ebin(Empty)),
    write_term(File, {applied_patches, 1, ?VSN, [Empty]}),
    ?assertExit({cannot_add_patch_path, Empty, ambiguous_app},
                rabbit_boot:add_patch_paths(?VSN)),
    Two = make_app(Config, "patches", app_a, "2.0"),
    ok = file:write_file(filename:join(ebin(Two), "another.app"), <<>>),
    write_term(File, {applied_patches, 1, ?VSN, [Two]}),
    ?assertExit({cannot_add_patch_path, Two, ambiguous_app},
                rabbit_boot:add_patch_paths(?VSN)).

%% The installed ebin stays reachable if the patch directory is only
%% prepended. `code:which/1' then loads a module the patch removed.

add_patch_paths_drops_removed_module(Config) ->
    File = use_dir(Config),
    Installed = make_app(Config, "installed", app_a, "1.0"),
    Gone = rabbit_boot_removed_mod,
    write_mod(ebin(Installed), Gone),
    true = code:add_pathz(ebin(Installed)),
    Patch = make_app(Config, "patches", app_a, "2.0"),
    write_term(File, {applied_patches, 1, ?VSN, [Patch]}),
    ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
    ?assertNot(lists:member(ebin(Installed), code:get_path())),
    ?assertEqual(non_existing, code:which(Gone)),
    ?assertEqual(filename:join(ebin(Patch), "app_a_mod.beam"),
                 code:which(app_a_mod)),
    unload(app_a_mod).

%% A restart loads `rabbit_env' after `add_patch_paths/1'. With
%% `RABBITMQ_PLUGINS_DIR' unset, the default plugins directory is
%% derived from that beam, so a `rabbit_common' patch must not move it.

restart_keeps_installed_plugins_dir(Config) ->
    File = use_dir(Config),
    InstalledBeam = code:which(rabbit_env),
    InstalledEbin = filename:dirname(InstalledBeam),
    Patch = filename:join([?config(tc_dir, Config), "patches",
                           "rabbit_common-1.1"]),
    PatchEbin = ebin(Patch),
    ok = copy_dir(InstalledEbin, PatchEbin),
    write_term(File, {applied_patches, 1, ?VSN, [Patch]}),
    PluginsVar = os:getenv("RABBITMQ_PLUGINS_DIR"),
    BareVar = os:getenv("PLUGINS_DIR"),
    ConfVar = os:getenv("RABBITMQ_CONF_ENV_FILE"),
    os:unsetenv("RABBITMQ_PLUGINS_DIR"),
    os:unsetenv("PLUGINS_DIR"),
    %% A missing file skips `rabbitmq-env.conf'. The flag in the
    %% persistent term is only read when `rabbit_env' is compiled
    %% with `TEST', and this suite is not.
    true = os:putenv("RABBITMQ_CONF_ENV_FILE",
                     filename:join(?config(tc_dir, Config), "no-such.conf")),
    unload(rabbit_env),
    ?assertNot(code:is_loaded(rabbit_env)),
    try
        ?assertEqual(ok, rabbit_boot:add_patch_paths(?VSN)),
        %% Not loaded yet: `which/1' searches the path the restart will load.
        ?assertEqual(filename:join(PatchEbin, "rabbit_env.beam"),
                     code:which(rabbit_env)),
        Context = rabbit_env:get_context(),
        ?assertEqual(default,
                     maps:get(plugins_path, maps:get(var_origins, Context))),
        ?assertEqual(installed_plugins_dir(InstalledEbin),
                     maps:get(plugins_path, Context))
    after
        restore_env("RABBITMQ_PLUGINS_DIR", PluginsVar),
        restore_env("PLUGINS_DIR", BareVar),
        restore_env("RABBITMQ_CONF_ENV_FILE", ConfVar),
        true = code:set_path(?config(saved_code_path, Config)),
        [unload(Mod) || {Mod, Path} <- code:all_loaded(),
                        is_list(Path), filename:dirname(Path) =:= PatchEbin],
        {module, rabbit_env} = code:load_file(rabbit_env)
    end.

%% `rabbit_plugins' must not put the installed ebin directory of a
%% patched plugin back in front of its patch directory.

plugin_dir_of_patched_app_not_added(Config) ->
    Installed = make_app(Config, "plugins", rabbit_boot_test_plugin, "1.0"),
    Patch = make_app(Config, "patches", rabbit_boot_test_plugin, "2.0"),
    true = code:add_patha(ebin(Patch)),
    persistent_term:put(?PT_PATCH_EBINS, [ebin(Patch)]),
    ok = rabbit_plugins:prepare_dir_plugin(
           filename:join(ebin(Installed), "rabbit_boot_test_plugin.app")),
    Path = code:get_path(),
    ?assertEqual(ebin(Patch), hd(Path)),
    ?assertNot(lists:member(ebin(Installed), Path)),
    ?assertEqual("2.0", rabbit_boot_test_plugin_mod:vsn()),
    ?assertEqual(filename:join(ebin(Patch), "rabbit_boot_test_plugin_mod.beam"),
                 code:which(rabbit_boot_test_plugin_mod)),
    unload(rabbit_boot_test_plugin_mod).

%% `filelib:wildcard/1' treats `[' as a pattern, so a patch directory
%% whose name contains one would skip the beam probe.

plugin_probe_reads_patch_dir_with_wildcard_chars(Config) ->
    Installed = make_app(Config, "plugins", rabbit_boot_test_plugin, "1.0"),
    Patch = make_app(Config, "patches", rabbit_boot_test_plugin, "2.0",
                     "rabbit_boot_test_plugin-patch[1]"),
    ok = file:write_file(filename:join(ebin(Patch),
                                       "rabbit_boot_test_plugin_mod.beam"),
                         <<"not a beam">>),
    true = code:add_patha(ebin(Patch)),
    persistent_term:put(?PT_PATCH_EBINS, [ebin(Patch)]),
    unload(rabbit_boot_test_plugin_mod),
    ?assertThrow({plugin_built_with_incompatible_erlang, "rabbit_boot_test_plugin"},
                 rabbit_plugins:prepare_dir_plugin(
                   filename:join(ebin(Installed), "rabbit_boot_test_plugin.app"))).

plugin_dir_of_unpatched_app_added(Config) ->
    Installed = make_app(Config, "plugins", rabbit_boot_test_plugin, "1.0"),
    Patch = make_app(Config, "patches", other_plugin, "2.0"),
    persistent_term:put(?PT_PATCH_EBINS, [ebin(Patch)]),
    ok = rabbit_plugins:prepare_dir_plugin(
           filename:join(ebin(Installed), "rabbit_boot_test_plugin.app")),
    ?assertEqual(ebin(Installed), hd(code:get_path())),
    ?assertEqual("1.0", rabbit_boot_test_plugin_mod:vsn()),
    unload(rabbit_boot_test_plugin_mod).

%% The beam probe must read the patched ebin. The installed directory
%% still contains a module the patch removed.

plugin_probe_reads_the_patched_ebin(Config) ->
    Installed = make_app(Config, "plugins", rabbit_boot_test_plugin, "1.0"),
    ok = file:delete(filename:join(ebin(Installed),
                                   "rabbit_boot_test_plugin_mod.beam")),
    write_mod(ebin(Installed), rabbit_boot_plugin_removed_mod),
    Patch = make_app(Config, "patches", rabbit_boot_test_plugin, "2.0"),
    true = code:add_patha(ebin(Patch)),
    persistent_term:put(?PT_PATCH_EBINS, [ebin(Patch)]),
    ok = rabbit_plugins:prepare_dir_plugin(
           filename:join(ebin(Installed), "rabbit_boot_test_plugin.app")),
    ?assertNot(lists:member(ebin(Installed), code:get_path())),
    ?assertEqual(filename:join(ebin(Patch), "rabbit_boot_test_plugin_mod.beam"),
                 code:which(rabbit_boot_test_plugin_mod)),
    unload(rabbit_boot_test_plugin_mod).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

%% Points the enabled plugins file to the directory of the testcase and
%% returns the applied patches file.
use_dir(Config) ->
    Dir = ?config(tc_dir, Config),
    true = os:putenv("RABBITMQ_ENABLED_PLUGINS_FILE",
                     filename:join(Dir, "enabled_plugins")),
    File = filename:join(Dir, "applied_patches"),
    ?assertEqual(File, rabbit_boot:applied_patches_file()),
    File.

write_term(File, Term) ->
    ok = file:write_file(File, io_lib:format("~tp.~n", [Term])).

make_app(Config, Parent, App, Vsn) ->
    make_app(Config, Parent, App, Vsn, atom_to_list(App) ++ "-" ++ Vsn).

%% Creates `Parent/DirName/ebin' with a `.app' file and, for the test
%% plugin, a module that returns the version.
make_app(Config, Parent, App, Vsn, DirName) ->
    Dir = filename:join([?config(tc_dir, Config), Parent, DirName]),
    Ebin = filename:join(Dir, "ebin"),
    ok = filelib:ensure_path(Ebin),
    Mod = list_to_atom(atom_to_list(App) ++ "_mod"),
    AppSpec = {application, App, [{vsn, Vsn},
                                  {modules, [Mod]},
                                  {applications, [kernel, stdlib]}]},
    ok = file:write_file(filename:join(Ebin, atom_to_list(App) ++ ".app"),
                         io_lib:format("~tp.~n", [AppSpec])),
    Forms = [{attribute, 1, module, Mod},
             {attribute, 2, export, [{vsn, 0}]},
             {function, 3, vsn, 0,
              [{clause, 3, [], [], [{string, 3, Vsn}]}]}],
    {ok, Mod, Bin} = compile:forms(Forms, []),
    ok = file:write_file(filename:join(Ebin, atom_to_list(Mod) ++ ".beam"), Bin),
    Dir.

ebin(Dir) ->
    filename:join(Dir, "ebin").

write_mod(Ebin, Mod) ->
    Forms = [{attribute, 1, module, Mod},
             {attribute, 2, export, [{vsn, 0}]},
             {function, 3, vsn, 0,
              [{clause, 3, [], [], [{atom, 3, installed}]}]}],
    {ok, Mod, Bin} = compile:forms(Forms, []),
    ok = file:write_file(filename:join(Ebin, atom_to_list(Mod) ++ ".beam"), Bin).

index(Elem, List) ->
    index(Elem, List, 1).

index(Elem, [Elem | _], N) -> N;
index(Elem, [_ | Rest], N) -> index(Elem, Rest, N + 1);
index(_, [], _)            -> infinity.

unload(Mod) ->
    _ = code:purge(Mod),
    _ = code:delete(Mod),
    _ = code:purge(Mod),
    ok.

copy_dir(From, To) ->
    ok = filelib:ensure_path(To),
    {ok, Names} = file:list_dir(From),
    lists:foreach(
      fun(Name) ->
              {ok, _} = file:copy(filename:join(From, Name),
                                  filename:join(To, Name))
      end, Names).

restore_env(Var, false) ->
    os:unsetenv(Var);
restore_env(Var, Value) ->
    os:putenv(Var, Value).

%% Same result as `rabbit_env:get_default_plugins_path_from_env/1' for
%% an installed `ebin' directory.
installed_plugins_dir(Ebin) ->
    PluginsDir = filename:dirname(filename:dirname(Ebin)),
    case {os:type(), PluginsDir} of
        {{unix, _}, "/usr/lib/rabbitmq/" ++ _} ->
            "/usr/lib/rabbitmq/plugins:" ++ PluginsDir;
        _ ->
            PluginsDir
    end.
