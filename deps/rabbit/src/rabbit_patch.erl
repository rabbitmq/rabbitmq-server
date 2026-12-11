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
%% `install/1' unpacks a zip archive into `<data_dir>/patches' and
%% upgrades that application. The archive contains one application
%% directory, `App-Vsn/ebin/App.app'.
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

-export([upgrade/2, install/1]).

-spec install(Archive) -> {ok, Unpurged} | restart_emulator | {error, Reason}
    when Archive :: file:filename(),
         Unpurged :: [{module(), soft_purge | brutal_purge}],
         Reason :: term().

install(Archive0) ->
    Archive = filename:absname(Archive0),
    case application:get_env(rabbit, data_dir) of
        {ok, DataDir} ->
            Root = filename:join(DataDir, "patches"),
            %% Same lock as `upgrade/2'. The directory check and
            %% the unpack must not run beside another install.
            with_patch_lock(fun() -> install(Root, Archive) end);
        undefined ->
            {error, cannot_determine_data_dir}
    end.

install(Root, Archive) ->
    case file:read_file(Archive) of
        {ok, Bin} ->
            case archive_members(Bin) of
                {ok, App, Top, Members} ->
                    install_members(Root, App, Top, Members);
                {error, {cannot_read_patch_archive, Reason}} ->
                    {error, {cannot_read_patch_archive, Archive, Reason}};
                {error, Reason} ->
                    {error, {invalid_patch_archive, Archive, Reason}}
            end;
        {error, Reason} ->
            {error, {cannot_read_patch_archive, Archive, Reason}}
    end.

install_members(Root, App, Top, Members) ->
    Dest = filename:join(Root, Top),
    case prepare_patch_dir(Root) of
        ok ->
            case filelib:is_file(Dest) of
                true ->
                    {error, {patch_dir_exists, Dest}};
                false ->
                    case set_mode(Root) of
                        ok ->
                            write_tree(Root, Dest, App, Members);
                        {error, _} = Error ->
                            Error
                    end
            end;
        {error, _} = Error ->
            Error
    end.

prepare_patch_dir(Root) ->
    case filelib:ensure_path(Root) of
        ok ->
            ok;
        {error, Reason} ->
            {error, {cannot_create_patch_dir, Root, Reason}}
    end.

%% Created files and directories take the umask. Group or other write
%% must not be left on the tree. Windows has no equivalent of these bits.
set_mode(Path) ->
    case os:type() of
        {win32, _} ->
            ok;
        _ ->
            case file:change_mode(Path, 8#755) of
                ok ->
                    ok;
                {error, Reason} ->
                    {error, {cannot_set_patch_mode, Path, Reason}}
            end
    end.

set_tree_mode(Path) ->
    case set_mode(Path) of
        ok ->
            case file:list_dir(Path) of
                {ok, Names} ->
                    set_tree_modes(Path, Names);
                {error, enotdir} ->
                    ok;
                {error, Reason} ->
                    {error, {cannot_set_patch_mode, Path, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

set_tree_modes(_Dir, []) ->
    ok;
set_tree_modes(Dir, [Name | Names]) ->
    case set_tree_mode(filename:join(Dir, Name)) of
        ok ->
            set_tree_modes(Dir, Names);
        {error, _} = Error ->
            Error
    end.

write_tree(Root, Dest, App, Members) ->
    case write_members(Root, Members) of
        ok ->
            case set_tree_mode(Dest) of
                ok ->
                    case sync_installed(Root, Dest) of
                        ok ->
                            finish_install(App, Dest);
                        {error, _} = Error ->
                            _ = rabbit_file:recursive_delete([Dest]),
                            Error
                    end;
                {error, _} = Error ->
                    _ = rabbit_file:recursive_delete([Dest]),
                    Error
            end;
        {error, _} = Error ->
            _ = rabbit_file:recursive_delete([Dest]),
            Error
    end.

write_members(_Root, []) ->
    ok;
write_members(Root, [{Name, Bin} | Members]) ->
    Path = filename:join(Root, Name),
    case write_member(Path, Name, Bin) of
        ok ->
            write_members(Root, Members);
        {error, Reason} ->
            {error, {cannot_write_patch_file, Path, Reason}}
    end.

write_member(Path, Name, Bin) ->
    case lists:last(Name) of
        $/ ->
            filelib:ensure_path(Path);
        _ ->
            case filelib:ensure_dir(Path) of
                ok ->
                    write_synced(Path, Bin);
                {error, _} = Error ->
                    Error
            end
    end.

%% A `.tmp' sibling can itself be an archive member.
write_synced(Path, Bin) ->
    case file:open(Path, [binary, write, raw]) of
        {ok, Fd} ->
            Written = case file:write(Fd, Bin) of
                          ok ->
                              file:sync(Fd);
                          {error, _} = Error ->
                              Error
                      end,
            case file:close(Fd) of
                ok ->
                    Written;
                {error, Reason} when Written =:= ok ->
                    {error, Reason};
                {error, _} ->
                    Written
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% `upgrade1/2' commits the manifest in another directory, so the
%% bytes and these directory entries are synced first. Opening a
%% directory needs the `directory' mode; Windows rejects it.
sync_installed(Root, Dest) ->
    case sync_dir(Root) of
        ok ->
            sync_tree(Dest);
        {error, _} = Error ->
            Error
    end.

sync_tree(Path) ->
    case sync_dir(Path) of
        ok ->
            case file:list_dir(Path) of
                {ok, Names} ->
                    sync_dirs(Path, Names);
                {error, Reason} ->
                    {error, {cannot_sync_patch_dir, Path, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

sync_dirs(_Dir, []) ->
    ok;
sync_dirs(Dir, [Name | Names]) ->
    Path = filename:join(Dir, Name),
    case filelib:is_dir(Path) of
        true ->
            case sync_tree(Path) of
                ok ->
                    sync_dirs(Dir, Names);
                {error, _} = Error ->
                    Error
            end;
        false ->
            sync_dirs(Dir, Names)
    end.

sync_dir(Path) ->
    case os:type() of
        {win32, _} ->
            ok;
        _ ->
            case file:open(Path, [read, raw, directory]) of
                {ok, Fd} ->
                    Result = file:sync(Fd),
                    _ = file:close(Fd),
                    case Result of
                        ok ->
                            ok;
                        {error, Reason} ->
                            {error, {cannot_sync_patch_dir, Path, Reason}}
                    end;
                {error, Reason} ->
                    {error, {cannot_sync_patch_dir, Path, Reason}}
            end
    end.

finish_install(App, Dest) ->
    case upgrade1(App, Dest) of
        %% `eval_script/5' has switched the code path. The directory
        %% must stay.
        {error, {upgrade_applied, _}} = Error ->
            Error;
        {error, _} = Error ->
            _ = rabbit_file:recursive_delete([Dest]),
            Error;
        Result ->
            Result
    end.

%% `zip:list_dir/1' returns the central-directory name. `zip:unzip/2'
%% returns the local-file-header name, and the two can differ. A name
%% with `..' would be written outside the patches directory.
archive_members(Bin) ->
    case zip:list_dir(Bin) of
        {ok, Entries} ->
            Names = [Name || {zip_file, Name, _, _, _, _} <- Entries],
            case one_app(Names) of
                {ok, App, Top} ->
                    archive_members(Bin, App, Top, Names);
                {error, _} = Error ->
                    Error
            end;
        {error, Reason} ->
            {error, {cannot_read_patch_archive, Reason}}
    end.

archive_members(Bin, App, Top, Names) ->
    case zip:unzip(Bin, [memory]) of
        {ok, Members} ->
            Written = lists:sort([Name || {Name, _} <- Members]),
            case Written =:= lists:sort(Names) of
                true ->
                    {ok, App, Top, Members};
                false ->
                    {error, unsafe_path}
            end;
        {error, Reason} ->
            {error, {cannot_read_patch_archive, Reason}}
    end.

one_app(Names) ->
    case [Name || Name <- Names, not safe_name(Name)] of
        [] ->
            case app_files(Names, []) of
                {ok, [{App, Top}]} ->
                    case lists:all(fun(Name) -> under(Name, Top) end, Names) of
                        true ->
                            {ok, App, Top};
                        false ->
                            {error, extra_files}
                    end;
                {ok, []} ->
                    {error, no_app_file};
                {ok, _} ->
                    {error, multiple_apps};
                {error, _} = Error ->
                    Error
            end;
        _ ->
            {error, unsafe_path}
    end.

app_files([], Found) ->
    {ok, lists:usort(Found)};
app_files([Name | Names], Found) ->
    case app_path(Name) of
        {ok, AppTop} ->
            app_files(Names, [AppTop | Found]);
        error ->
            app_files(Names, Found);
        {error, _} = Error ->
            Error
    end.

app_path(Name) ->
    case components(Name) of
        [Top, "ebin", File] ->
            case filename:extension(File) of
                ".app" ->
                    %% The name comes from the archive. A new atom would
                    %% stay in the table for the life of the node.
                    try list_to_existing_atom(filename:basename(File, ".app")) of
                        App ->
                            {ok, {App, Top}}
                    catch
                        error:badarg ->
                            {error, unknown_app}
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

components(Name) ->
    [Component || Component <- filename:split(Name), Component =/= "."].

safe_name(Name) ->
    filename:pathtype(Name) =:= relative andalso
        not lists:member("..", filename:split(Name)).

under(Name, Top) ->
    case components(Name) of
        [Top | _] ->
            true;
        _ ->
            false
    end.

-spec upgrade(App, Dir) -> {ok, Unpurged} | restart_emulator | {error, Reason}
    when App :: atom(),
         Dir :: file:filename(),
         Unpurged :: [{module(), soft_purge | brutal_purge}],
         Reason :: term().

upgrade(App, Dir0) when is_atom(App) ->
    with_patch_lock(fun() -> upgrade1(App, Dir0) end).

%% The caller may be killed while the upgrade runs. The worker is
%% not linked, so it can still commit the patch.
with_patch_lock(Fun) ->
    Parent = self(),
    Ref = make_ref(),
    {Pid, Mon} = spawn_monitor(
                   fun() ->
                           %% `global:trans/2' would lock every connected
                           %% node. The file is local.
                           try
                               Result = global:trans(
                                          {rabbit_patch, self()},
                                          fun() -> Fun() end,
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
