%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Hot patching of a single application on a running node.
%%
%% A patch is one application directory (the parent of `ebin') with
%% the new modules, a `.app' file with the new version and a `.appup'
%% file that upgrades from the running version. The installed
%% application is left untouched.
%%
%% The upgrade runs the `.appup' instructions with the same functions
%% `release_handler:upgrade_app/2' uses, but keeps the application
%% environment as it is: `upgrade_app/2' would reset it to the `.app'
%% defaults because RabbitMQ sets its configuration at runtime.
%%
%% Once the code path has switched, the directory is recorded in the
%% applied patches file (see `rabbit_boot'), which is read on the next
%% start. The file is checked for writability before any code is touched.

-module(rabbit_patch).

-export([upgrade/2]).

-spec upgrade(App, Dir) -> {ok, Unpurged} | restart_emulator | {error, Reason}
    when App :: atom(),
         Dir :: file:filename(),
         Unpurged :: [{module(), soft_purge | brutal_purge}],
         Reason :: term().

upgrade(App, Dir0) when is_atom(App) ->
    %% The caller may be killed while the upgrade runs. The worker is
    %% not linked, so it can still commit the patch.
    Parent = self(),
    Ref = make_ref(),
    {Pid, Mon} = spawn_monitor(
                   fun() ->
                           %% `global:trans/2' would lock every connected
                           %% node. The file is local.
                           try
                               Result = global:trans(
                                          {rabbit_patch, self()},
                                          fun() -> upgrade1(App, Dir0) end,
                                          [node()]),
                               Parent ! {Ref, {ok, Result}}
                           catch
                               Class:Reason:Stack ->
                                   Parent ! {Ref, {raise, Class, Reason, Stack}}
                           end
                   end),
    receive
        {Ref, {ok, Result}} ->
            receive
                {'DOWN', Mon, process, Pid, _} ->
                    Result
            end;
        {Ref, {raise, Class, Reason, Stack}} ->
            receive
                {'DOWN', Mon, process, Pid, _} ->
                    ok
            end,
            erlang:raise(Class, Reason, Stack);
        {'DOWN', Mon, process, Pid, Reason} ->
            exit(Reason)
    end.

upgrade1(App, Dir0) ->
    %% `release_handler' resolves relative directories from the
    %% Erlang root directory, and the patches file must contain
    %% absolute directories.
    Dir = filename:absname(Dir0),
    %% `upgrade_script/2' accepts an `ebin' with this application's
    %% `.app' file plus another. The next boot refuses that directory.
    case rabbit_boot:dir_to_app(Dir) of
        {ok, App} ->
            %% `code:replace_path/2' keeps the basename up to the first
            %% `-'. A mismatch is `bad_name', which `release_handler' ignores.
            AppName = atom_to_list(App),
            case discard_after_hyphen(filename:basename(Dir)) of
                AppName ->
                    %% We do not add `Dir' to the code path here: `upgrade_script/2'
                    %% finds the running version through `code:lib_dir/1' and
                    %% `eval_script/5' switches the path at `point_of_no_return'.
                    try release_handler:upgrade_script(App, Dir) of
                        {ok, NewVsn, Script} ->
                            upgrade(App, NewVsn, Dir, Script)
                    catch
                        throw:Reason ->
                            {error, Reason}
                    end;
                _Name ->
                    {error, {bad_name, Dir}}
            end;
        {ok, Other} ->
            {error, {wrong_app, Other, Dir}};
        error ->
            {error, {ambiguous_app, Dir}};
        {error, Reason} ->
            {error, {cannot_list_patch_dir, Dir, Reason}}
    end.

upgrade(App, NewVsn, Dir, Script) ->
    AppFile = filename:join([Dir, "ebin", atom_to_list(App) ++ ".app"]),
    case file:consult(AppFile) of
        {ok, [AppSpec]} ->
            %% The new content of the applied patches file is written
            %% before the upgrade, so we know the file can be updated
            %% before any code is changed.
            case stage(App, Dir) of
                {ok, Staged} ->
                    upgrade(App, NewVsn, Dir, Script, AppSpec, Staged);
                {error, _} = Error ->
                    Error
            end;
        {ok, _} ->
            {error, {invalid_app_file, AppFile}};
        {error, Reason} ->
            {error, {cannot_read_app_file, AppFile, Reason}}
    end.

upgrade(App, NewVsn, Dir, Script, AppSpec, Staged) ->
    case eval_upgrade(App, NewVsn, Dir, Script, Staged) of
        {switched, Res, EnvBefore} ->
            %% Commit outside the `catch' that discards the temporary
            %% file. `eval_script/5' has already switched the code path,
            %% so a later failure must leave the patch recorded.
            case rabbit_boot:commit_patches(Staged) of
                ok ->
                    applied(AppSpec, EnvBefore, Res);
                {error, Reason} ->
                    {error, {upgrade_applied, Reason}}
            end;
        Other ->
            Other
    end.

eval_upgrade(App, NewVsn, Dir, Script, Staged) ->
    try
        EnvBefore = application_controller:prep_config_change(),
        case release_handler_1:eval_script(Script, [],
                                           [{App, NewVsn, Dir}],
                                           [{App, NewVsn, Dir}], []) of
            {ok, _Unpurged} = Res ->
                {switched, Res, EnvBefore};
            %% Returned only after `point_of_no_return'. The environment
            %% is left for the restarted node to load.
            restart_emulator = Res ->
                {switched, Res, restart_emulator};
            %% An instruction failed after `point_of_no_return'.
            {'EXIT', Reason} ->
                {switched, {error, {upgrade_applied, Reason}}, no_env};
            Other ->
                ok = rabbit_boot:discard_patches(Staged),
                Other
        end
    catch
        Class:Exception:Stacktrace ->
            ok = rabbit_boot:discard_patches(Staged),
            erlang:raise(Class, Exception, Stacktrace)
    end.

applied(_AppSpec, restart_emulator, restart_emulator = Res) ->
    Res;
applied(_AppSpec, no_env, Res) ->
    Res;
applied(AppSpec, EnvBefore, Res) ->
    ok = application_controller:change_application_data(
           [AppSpec], current_config()),
    _ = application_controller:config_change(EnvBefore),
    Res.

%% `change_application_data/2' replaces the whole configuration of the
%% application controller and resets the environment of the upgraded
%% application from that configuration. We give it the current
%% environment of every application, including the values set at
%% runtime with `application:set_env/4', so that nothing is lost.

current_config() ->
    Apps = lists:usort([A || [A, _, _] <- ets:match(ac_tab, {{env, '$1', '$2'}, '$3'})]),
    [{A, application:get_all_env(A)} || A <- Apps].

stage(App, Dir) ->
    case rabbit_boot:installed_vsn() of
        undefined ->
            {error, cannot_determine_installed_version};
        InstalledVsn ->
            case rabbit_boot:read_patches() of
                {ok, InstalledVsn, Dirs} ->
                    stage(App, Dir, Dirs);
                %% `rabbit_boot' ignores entries for another version.
                {ok, _, _} ->
                    stage(App, Dir, []);
                %% A read error must not become an empty list: the next
                %% upgrade would drop every other application.
                {error, _} = Error ->
                    Error
            end
    end.

stage(App, Dir, Dirs0) ->
    Dirs = [D || D <- Dirs0, rabbit_boot:dir_to_app(D) =/= {ok, App}],
    rabbit_boot:stage_patches(Dirs ++ [Dir]).

%% Same cut as `code_server:get_name/1'. The first `-' starts the version,
%% so `a-b-1.0' is application `a', not `a-b'.
discard_after_hyphen("-" ++ _) ->
    [];
discard_after_hyphen([H | T]) ->
    [H | discard_after_hyphen(T)];
discard_after_hyphen([]) ->
    [].
