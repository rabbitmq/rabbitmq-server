%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Entry point of the node (`-s rabbit_boot boot').
%%
%% It puts the application directories recorded by hot patches (see
%% `rabbit_patch') at the front of the code path before RabbitMQ
%% starts, so that a patched application keeps its patched code after
%% a restart.
%%
%% The applied patches file lives next to the enabled plugins file
%% and is handled the same way: it is in the directory of
%% `RABBITMQ_ENABLED_PLUGINS_FILE' (by default `$SYS_PREFIX/etc/rabbitmq'
%% on Unix and `$RABBITMQ_BASE' on Windows) and is called
%% `applied_patches'. It is not removed by a package upgrade, so it
%% records the version of RabbitMQ it was written for and is ignored
%% when the installed version is different.
%%
%% The Cluster Operator sets `RABBITMQ_ENABLED_PLUGINS_FILE' to
%% `/operator/enabled_plugins'. `/operator' is an emptyDir, and the
%% setup container copies only `enabled_plugins' there. Replacing the
%% pod drops the manifest and the node boots unpatched, as a stopgap
%% until the image is updated. The unpacked `App-Vsn' directory under
%% `<data_dir>/patches' stays. `apply_patch' returns
%% `{error, {patch_dir_exists, Dest}}' until that directory is
%% removed. A different path would also have to keep the patch
%% directory: a missing recorded directory refuses to boot.
%%
%% The file contains a single term:
%%
%%   {applied_patches, 1, InstalledVsn, [AppDir]}.
%%
%% `InstalledVsn' is the `vsn' in the `rabbit.app' file of the installed
%% tree, as seen before any patch is applied. `AppDir' is an absolute
%% application directory (the parent of `ebin'), at most one per
%% application. The format must stay stable.
%%
%% This module must only call modules from `kernel' and `stdlib' before
%% it has updated the code path: any module from a patchable application
%% loaded before that point would be the unpatched version. For the same
%% reason it cannot call `rabbit_env' and has its own, minimal,
%% resolution of the enabled plugins file: the `RABBITMQ_ENABLED_PLUGINS_FILE'
%% or `ENABLED_PLUGINS_FILE' environment variable, else the default
%% location. The scripts export those variables, and `SYS_PREFIX' or
%% `RABBITMQ_BASE', after loading `rabbitmq-env.conf', so a value set
%% only there is visible here.
%%
%% The patched ebin directories are also stored in a persistent term so
%% that `rabbit_env:context_to_code_path/1', which puts the plugins
%% directories at the front of the code path, can keep them in front.

-module(rabbit_boot).

-export([boot/0,
         applied_patches_file/0,
         installed_vsn/0,
         read_patches/0,
         stage_patches/1,
         commit_patches/1,
         discard_patches/1,
         patched_apps/0,
         patch_ebin/1,
         dir_to_app/1]).

-ifdef(TEST).
-export([add_patch_paths/1]).
-endif.

-define(FORMAT_VERSION, 1).
-define(PT_PATCH_EBINS, {rabbit_boot, patch_ebins}).
-define(PT_INSTALLED_VSN, {rabbit_boot, installed_vsn}).
-define(PT_INSTALLED_ENV_DIR, {rabbit_boot, installed_env_dir}).

-record(staged, {file, tmp, dirs}).

-spec boot() -> ok.

boot() ->
    %% The installed version must be read before the code path changes.
    Vsn = installed_vsn(),
    ok = add_patch_paths(Vsn),
    rabbit:boot().

%% -------------------------------------------------------------------
%% Location of the file.
%% -------------------------------------------------------------------

-spec applied_patches_file() -> file:filename().

applied_patches_file() ->
    filename:join(filename:dirname(enabled_plugins_file()), "applied_patches").

%% Same resolution as `rabbit_env:enabled_plugins_file/1'.

enabled_plugins_file() ->
    case get_prefixed_env_var("ENABLED_PLUGINS_FILE") of
        false -> default_enabled_plugins_file();
        Value -> filename:join(filename:split(Value))
    end.

default_enabled_plugins_file() ->
    ConfigBaseDir =
        case os:type() of
            {win32, _} ->
                filename:join(filename:split(rabbitmq_base()));
            _ ->
                SysPrefix = case get_env_var("SYS_PREFIX") of
                                false -> "";
                                Prefix -> Prefix
                            end,
                filename:join([SysPrefix, "etc", "rabbitmq"])
        end,
    filename:join(ConfigBaseDir, "enabled_plugins").

rabbitmq_base() ->
    case get_env_var("RABBITMQ_BASE") of
        false -> filename:join(get_env_var("APPDATA"), "RabbitMQ");
        Value -> Value
    end.

get_env_var(VarName) ->
    case os:getenv(VarName) of
        false -> false;
        ""    -> false;
        Value -> Value
    end.

get_prefixed_env_var(Suffix) ->
    case get_env_var("RABBITMQ_" ++ Suffix) of
        false -> get_env_var(Suffix);
        Value -> Value
    end.

%% -------------------------------------------------------------------
%% Installed version.
%% -------------------------------------------------------------------

%% The version of the installed `rabbit' application: it does not change
%% when `rabbit' itself is patched. It is computed once, by `boot/0',
%% before the code path is changed.

-spec installed_vsn() -> string() | undefined.

installed_vsn() ->
    case persistent_term:get(?PT_INSTALLED_VSN, none) of
        none ->
            Vsn = read_installed_vsn(),
            persistent_term:put(?PT_INSTALLED_VSN, Vsn),
            Vsn;
        Vsn ->
            Vsn
    end.

read_installed_vsn() ->
    case code:lib_dir(rabbit) of
        {error, _} ->
            undefined;
        LibDir ->
            case file:consult(filename:join([LibDir, "ebin", "rabbit.app"])) of
                {ok, [{application, rabbit, Props}]} ->
                    proplists:get_value(vsn, Props);
                _ ->
                    undefined
            end
    end.

%% -------------------------------------------------------------------
%% Reading the file.
%% -------------------------------------------------------------------

%% Returns `{ok, Vsn, Dirs}' where `Vsn' is the version stored in the file
%% (`undefined' and no directories if there is no file).

-spec read_patches() ->
    {ok, string() | undefined, [file:filename()]} | {error, term()}.

read_patches() ->
    File = applied_patches_file(),
    case file:consult(File) of
        {ok, [Term]} ->
            case manifest(Term) of
                {ok, _, _} = Ok ->
                    Ok;
                error ->
                    {error, {invalid_applied_patches_file, File}}
            end;
        {ok, _} ->
            {error, {invalid_applied_patches_file, File}};
        {error, enoent} ->
            {ok, undefined, []};
        {error, Reason} ->
            {error, {cannot_read_applied_patches_file, File, Reason}}
    end.

manifest({applied_patches, ?FORMAT_VERSION, Vsn, Dirs}) ->
    case io_lib:char_list(Vsn) andalso absolute_dirs(Dirs) of
        true ->
            {ok, Vsn, Dirs};
        false ->
            error
    end;
manifest(_) ->
    error.

%% `lists:all/2' raises `function_clause' on an improper list.
%% `code:replace_path/2' keeps a relative directory, and the code
%% server resolves it against the cwd.
absolute_dirs([Dir | Dirs]) ->
    io_lib:char_list(Dir) andalso
        filename:pathtype(Dir) =:= absolute andalso
        absolute_dirs(Dirs);
absolute_dirs([]) ->
    true;
absolute_dirs(_) ->
    false.

%% -------------------------------------------------------------------
%% Writing the file, in two steps.
%% -------------------------------------------------------------------

%% `stage_patches/1' writes the new content next to the file. It fails if
%% the directory is not writable, or if the temporary file is already
%% there, which lets the caller know before it changes anything.
%% `commit_patches/1' then renames it in place.

-spec stage_patches([file:filename()]) -> {ok, term()} | {error, term()}.

stage_patches(Dirs) ->
    case installed_vsn() of
        undefined ->
            {error, cannot_determine_installed_version};
        Vsn ->
            File = applied_patches_file(),
            Tmp = File ++ ".tmp",
            Term = {applied_patches, ?FORMAT_VERSION, Vsn, Dirs},
            Data = unicode:characters_to_binary(io_lib:format("~tp.~n", [Term])),
            case file:open(Tmp, [binary, write, exclusive]) of
                {ok, Fd} ->
                    %% Sync before close. A crash after the rename can
                    %% leave `applied_patches' empty, and boot refuses
                    %% to start.
                    case write_and_sync(Fd, Data) of
                        ok ->
                            {ok, #staged{file = File, tmp = Tmp, dirs = Dirs}};
                        {error, Reason} ->
                            %% Drop a file this call created. A leftover
                            %% makes the next stage fail with `eexist'.
                            _ = file:delete(Tmp),
                            {error, {cannot_write_applied_patches_file,
                                     File, Reason}}
                    end;
                {error, eexist} ->
                    Hint = lists:flatten(stage_manifest(File, Tmp, Vsn)),
                    {error, {cannot_write_applied_patches_file, Tmp, eexist,
                             Hint}};
                {error, Reason} ->
                    _ = file:delete(Tmp),
                    {error, {cannot_write_applied_patches_file, File, Reason}}
            end
    end.

%% Close the file even when the write or the sync fails.
write_and_sync(Fd, Data) ->
    Written = case file:write(Fd, Data) of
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
    end.

-spec commit_patches(term()) -> ok | {error, term()}.

commit_patches(#staged{file = File, tmp = Tmp, dirs = Dirs}) ->
    case file:rename(Tmp, File) of
        ok ->
            set_patch_ebins(Dirs);
        {error, Reason} ->
            %% The code path has already switched. This file is the
            %% only copy of the new manifest, and it blocks the next
            %% stage until it is renamed or removed.
            {error, {cannot_write_applied_patches_file, File, Reason}}
    end.

-spec discard_patches(term()) -> ok.

discard_patches(#staged{tmp = Tmp}) ->
    _ = file:delete(Tmp),
    ok.

%% -------------------------------------------------------------------
%% Applied patches of this node.
%% -------------------------------------------------------------------

-spec patched_apps() -> [atom()].

patched_apps() ->
    [App || Ebin <- persistent_term:get(?PT_PATCH_EBINS, []),
            {ok, App} <- [dir_to_app(filename:dirname(Ebin))]].

-spec patch_ebin(atom()) -> file:filename() | undefined.

patch_ebin(App) when is_atom(App) ->
    case [Ebin || Ebin <- persistent_term:get(?PT_PATCH_EBINS, []),
                  dir_to_app(filename:dirname(Ebin)) =:= {ok, App}] of
        [Ebin | _] ->
            Ebin;
        [] ->
            undefined
    end.

%% The name is the basename of the only `.app' file in `ebin'.
%% The path is not a wildcard. `{error, Reason}' means `ebin' could
%% not be listed, which is not "no single `.app' file" (`error').

-spec dir_to_app(file:filename()) ->
          {ok, atom()} | error | {error, file:posix() | badarg}.

dir_to_app(Dir) ->
    case file:list_dir(filename:join(Dir, "ebin")) of
        {ok, Names} ->
            case [Name || Name <- Names, filename:extension(Name) =:= ".app"] of
                [AppFile] ->
                    {ok, list_to_atom(filename:basename(AppFile, ".app"))};
                _ ->
                    error
            end;
        {error, Reason} ->
            {error, Reason}
    end.

set_patch_ebins(Dirs) ->
    persistent_term:put(?PT_PATCH_EBINS,
                        [filename:join(Dir, "ebin") || Dir <- Dirs]).

add_patch_paths(InstalledVsn) ->
    %% The default plugins directory is derived from `rabbit_env'.
    %% Record the installed directory before the path changes.
    ok = remember_installed_env_dir(),
    case read_patches() of
        {ok, InstalledVsn, Dirs} ->
            try
                Usable = [D || D <- Dirs, usable_patch_dir(D)],
                lists:foreach(fun add_patch_path/1, Usable),
                set_patch_ebins(Usable)
            catch
                exit:Reason:Stack ->
                    %% The node is about to stop, so this must not say
                    %% that it boots from the committed file.
                    ok = warn_uncommitted_manifest(stopped, InstalledVsn),
                    erlang:raise(exit, Reason, Stack)
            end,
            %% A missing file is `{ok, undefined, []}`, so it matches
            %% here when the installed version is also unknown.
            Kind = case filelib:is_file(applied_patches_file()) of
                       true -> applied;
                       false -> unpatched
                   end,
            warn_uncommitted_manifest(Kind, InstalledVsn);
        {ok, _, []} ->
            ok = warn_uncommitted_manifest(unpatched, InstalledVsn),
            ok;
        {ok, Vsn, Dirs} ->
            ok = warn_uncommitted_manifest(unpatched, InstalledVsn),
            io:format(standard_error,
                      "Ignoring ~b applied patch(es) listed in ~ts: they were "
                      "applied to RabbitMQ ~ts but the installed version is ~ts~n",
                      [length(Dirs), applied_patches_file(), Vsn,
                       installed_vsn_string(InstalledVsn)]);
        {error, Reason} ->
            ok = warn_uncommitted_manifest(stopped, InstalledVsn),
            exit({applied_patches_file, Reason})
    end.

installed_vsn_string(undefined) -> "unknown";
installed_vsn_string(Vsn)       -> Vsn.

%% A crash between `stage_patches/1' and `commit_patches/1' leaves this
%% file. The running code is already gone.
warn_uncommitted_manifest(Kind, InstalledVsn) ->
    File = applied_patches_file(),
    Tmp = File ++ ".tmp",
    case filelib:is_file(Tmp) of
        true ->
            io:format(standard_error, "~ts~n",
                      [boot_manifest(Kind, File, Tmp, InstalledVsn)]),
            ok;
        false ->
            ok
    end.

boot_manifest(applied, File, Tmp, InstalledVsn) ->
    ["Ignoring uncommitted manifest ", Tmp, ". This node boots from ",
     File, ". ", boot_action(File, manifest_kind(Tmp, InstalledVsn))];
boot_manifest(unpatched, File, Tmp, InstalledVsn) ->
    ["Ignoring uncommitted manifest ", Tmp,
     ". This node boots unpatched. ",
     boot_action(File, manifest_kind(Tmp, InstalledVsn))];
boot_manifest(stopped, File, Tmp, InstalledVsn) ->
    ["Ignoring uncommitted manifest ", Tmp, ". ",
     boot_action(File, manifest_kind(Tmp, InstalledVsn))].

stage_manifest(File, Tmp, Vsn) ->
    [Tmp, " is an uncommitted manifest. Another upgrade may still be "
     "using it. ", stage_action(File, manifest_kind(Tmp, Vsn))].

%% A rename is only safe when the temporary term is for this version.
%% `file:open/2' creates the file before the term is written.
manifest_kind(Tmp, InstalledVsn) ->
    case file:consult(Tmp) of
        {ok, [Term]} ->
            case manifest(Term) of
                {ok, InstalledVsn, _} ->
                    rename;
                {ok, _, _} ->
                    other_version;
                error ->
                    incomplete
            end;
        _ ->
            incomplete
    end.

boot_action(File, rename) ->
    io_lib:format("Rename it onto ~ts to keep that list, or remove it "
                  "to discard it", [File]);
boot_action(_File, other_version) ->
    "Remove it. It is for another version";
boot_action(_File, incomplete) ->
    "Remove it. It is not a complete manifest".

stage_action(File, rename) ->
    io_lib:format("If none is, rename it onto ~ts to keep that list, or "
                  "remove it to discard it", [File]);
stage_action(_File, other_version) ->
    "If none is, remove it. It is for another version";
stage_action(_File, incomplete) ->
    "If none is, remove it. It is not a complete manifest".

remember_installed_env_dir() ->
    case persistent_term:get(?PT_INSTALLED_ENV_DIR, none) of
        none ->
            case code:which(rabbit_env) of
                File when is_list(File) ->
                    persistent_term:put(?PT_INSTALLED_ENV_DIR,
                                        filename:dirname(File));
                _ ->
                    ok
            end;
        _ ->
            ok
    end.

%% A listed `ebin' with no single `.app' file is not an application.
%% `code:add_patha/1' would still accept the directory.
usable_patch_dir(Dir) ->
    case dir_to_app(Dir) of
        {ok, _} ->
            true;
        error ->
            exit({cannot_add_patch_path, Dir, ambiguous_app});
        {error, enoent} ->
            %% Missing directory: `add_patch_path/1' refuses to boot.
            add_patch_path(Dir),
            true;
        {error, Reason} ->
            %% `code:add_patha/1' still accepts a directory it cannot list.
            exit({cannot_add_patch_path, Dir, Reason})
    end.

add_patch_path(Dir) ->
    Ebin = filename:join(Dir, "ebin"),
    case dir_to_app(Dir) of
        {ok, App} ->
            %% `add_patha/1' leaves the installed directory on the path.
            %% `replace_path/2' drops it. A new name is appended, and
            %% `add_patha/1' then moves this directory to the front.
            case code:replace_path(App, Ebin) of
                true ->
                    true = code:add_patha(Ebin),
                    ok;
                {error, Reason} ->
                    exit({cannot_add_patch_path, Dir, Reason})
            end;
        _ ->
            %% No application name. A missing directory still fails here.
            case code:add_patha(Ebin) of
                true ->
                    ok;
                {error, Reason} ->
                    exit({cannot_add_patch_path, Dir, Reason})
            end
    end.
