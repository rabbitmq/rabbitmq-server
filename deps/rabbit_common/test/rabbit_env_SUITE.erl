%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_env_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Independently hashed, so a broken `hash_secret/1` can't pass by
%% accident.
-define(FIXED_COOKIE_SECRET, "known-fixed-cookie-value").
-define(FIXED_COOKIE_HASH, "4zUzJ7bNnKtIoHjCjz6xww==").

-export([all/0,
         suite/0,
         groups/0,
         init_per_suite/1,
         end_per_suite/1,
         init_per_group/2,
         end_per_group/2,
         init_per_testcase/2,
         end_per_testcase/2,
         check_home_dir/1,
         check_default_values/1,
         check_values_from_reachable_remote_node/1,
         check_values_from_offline_remote_node/1,
         check_context_to_app_env_vars/1,
         check_context_to_code_path/1,
         check_context_to_code_path_keeps_patch_ebins/1,
         check_context_to_code_path_drops_patched_plugin/1,
         check_RABBITMQ_ADVANCED_CONFIG_FILE/1,
         check_RABBITMQ_CONFIG_FILE/1,
         check_RABBITMQ_CONFIG_FILES/1,
         check_RABBITMQ_DEFAULT_PASS/1,
         check_RABBITMQ_DEFAULT_USER/1,
         check_RABBITMQ_DEFAULT_VHOST/1,
         check_RABBITMQ_DIST_PORT/1,
         check_RABBITMQ_ENABLED_PLUGINS/1,
         check_RABBITMQ_ENABLED_PLUGINS_FILE/1,
         check_RABBITMQ_ERLANG_COOKIE/1,
         check_RABBITMQ_FEATURE_FLAGS_FILE/1,
         check_RABBITMQ_KEEP_PID_FILE_ON_EXIT/1,
         check_RABBITMQ_LOG/1,
         check_RABBITMQ_LOG_BASE/1,
         check_RABBITMQ_LOGS/1,
         check_RABBITMQ_MNESIA_BASE/1,
         check_RABBITMQ_MNESIA_DIR/1,
         check_RABBITMQ_MOTD_FILE/1,
         check_RABBITMQ_NODE_IP_ADDRESS/1,
         check_RABBITMQ_NODE_PORT/1,
         check_RABBITMQ_NODENAME/1,
         check_RABBITMQ_PID_FILE/1,
         check_RABBITMQ_PLUGINS_DIR/1,
         check_RABBITMQ_PLUGINS_EXPAND_DIR/1,
         check_RABBITMQ_PRODUCT_NAME/1,
         check_RABBITMQ_PRODUCT_VERSION/1,
         check_RABBITMQ_QUORUM_DIR/1,
         check_RABBITMQ_STREAM_DIR/1,
         check_RABBITMQ_USE_LOGNAME/1,
         check_value_is_yes/1,
         check_log_process_env/1,
         check_log_process_env_shows_unlisted_rabbitmq_vars/1,
         check_log_process_env_shows_erl_crash_dump_and_inetrc/1,
         check_log_process_env_shows_erl_script_vars/1,
         check_log_context/1,
         check_log_context_with_default_values/1,
         check_get_used_env_vars/1,
         check_get_used_env_vars_redacts_secrets/1,
         check_redact_only_known_secrets/1,
         check_redact_does_not_catch_unlisted_rabbitmq_secrets/1,
         check_redact_cookie_non_latin1/1,
         check_parse_conf_env_file_output/1,
         check_post_port_cmd_output_redacts_secrets/1,
         check_post_port_cmd_output_redacts_traced_assignment/1,
         check_post_port_cmd_output_redacts_bare_secrets/1,
         check_post_port_cmd_output_does_not_mask_unlisted_vars/1,
         check_used_env_vars_have_no_unredacted_secrets/1,
         check_get_used_env_vars_recognizes_bare_entries/1,
         check_parse_conf_env_file_output1_reexports_bare_entries/1,
         check_parse_conf_env_file_output1_reexports_unlisted_rabbitmq_vars/1,
         check_parse_conf_env_file_output1_reexports_erl_crash_dump_and_inetrc/1,
         check_parse_conf_env_file_output1_reexports_erl_script_vars/1,
         check_context_keys_have_no_unredacted_secrets/1,
         check_parse_conf_env_file_output_unparseable_line_is_not_logged/1,
         check_parse_conf_env_file_output_win32_unparseable_line_is_not_logged/1,
         check_unicode_characters_to_list_error_is_not_logged/1,
         check_parse_conf_env_file_output_win32/1,
         log/2
        ]).

all() ->
    [
     check_home_dir,
     check_default_values,
     check_values_from_reachable_remote_node,
     check_values_from_offline_remote_node,
     check_context_to_app_env_vars,
     check_context_to_code_path,
     check_context_to_code_path_keeps_patch_ebins,
     check_context_to_code_path_drops_patched_plugin,
     check_RABBITMQ_ADVANCED_CONFIG_FILE,
     check_RABBITMQ_CONFIG_FILE,
     check_RABBITMQ_CONFIG_FILES,
     check_RABBITMQ_DEFAULT_PASS,
     check_RABBITMQ_DEFAULT_USER,
     check_RABBITMQ_DEFAULT_VHOST,
     check_RABBITMQ_DIST_PORT,
     check_RABBITMQ_ENABLED_PLUGINS,
     check_RABBITMQ_ENABLED_PLUGINS_FILE,
     check_RABBITMQ_ERLANG_COOKIE,
     check_RABBITMQ_FEATURE_FLAGS_FILE,
     check_RABBITMQ_KEEP_PID_FILE_ON_EXIT,
     check_RABBITMQ_LOG,
     check_RABBITMQ_LOG_BASE,
     check_RABBITMQ_LOGS,
     check_RABBITMQ_MNESIA_BASE,
     check_RABBITMQ_MNESIA_DIR,
     check_RABBITMQ_MOTD_FILE,
     check_RABBITMQ_NODE_IP_ADDRESS,
     check_RABBITMQ_NODE_PORT,
     check_RABBITMQ_NODENAME,
     check_RABBITMQ_PID_FILE,
     check_RABBITMQ_PLUGINS_DIR,
     check_RABBITMQ_PLUGINS_EXPAND_DIR,
     check_RABBITMQ_PRODUCT_NAME,
     check_RABBITMQ_PRODUCT_VERSION,
     check_RABBITMQ_QUORUM_DIR,
     check_RABBITMQ_USE_LOGNAME,
     check_value_is_yes,
     check_log_process_env,
     check_log_process_env_shows_unlisted_rabbitmq_vars,
     check_log_process_env_shows_erl_crash_dump_and_inetrc,
     check_log_process_env_shows_erl_script_vars,
     check_log_context,
     check_log_context_with_default_values,
     check_get_used_env_vars,
     check_get_used_env_vars_redacts_secrets,
     check_redact_only_known_secrets,
     check_redact_does_not_catch_unlisted_rabbitmq_secrets,
     check_redact_cookie_non_latin1,
     check_parse_conf_env_file_output,
     check_post_port_cmd_output_redacts_secrets,
     check_post_port_cmd_output_redacts_traced_assignment,
     check_post_port_cmd_output_redacts_bare_secrets,
     check_post_port_cmd_output_does_not_mask_unlisted_vars,
     check_used_env_vars_have_no_unredacted_secrets,
     check_get_used_env_vars_recognizes_bare_entries,
     check_parse_conf_env_file_output1_reexports_bare_entries,
     check_parse_conf_env_file_output1_reexports_unlisted_rabbitmq_vars,
     check_parse_conf_env_file_output1_reexports_erl_crash_dump_and_inetrc,
     check_parse_conf_env_file_output1_reexports_erl_script_vars,
     check_context_keys_have_no_unredacted_secrets,
     check_parse_conf_env_file_output_unparseable_line_is_not_logged,
     check_parse_conf_env_file_output_win32_unparseable_line_is_not_logged,
     check_unicode_characters_to_list_error_is_not_logged,
     check_parse_conf_env_file_output_win32
    ].

suite() ->
    [{timetrap, {seconds, 10}}].

groups() ->
    [
     {parallel_tests, [parallel], all()}
    ].

init_per_suite(Config) ->
    persistent_term:put({rabbit_env, load_conf_env_file}, false),
    Config.

end_per_suite(Config) ->
    persistent_term:erase({rabbit_env, load_conf_env_file}),
    Config.

init_per_group(_, Config) -> Config.
end_per_group(_, Config) -> Config.

init_per_testcase(_, Config) -> Config.
end_per_testcase(_, Config) -> Config.

check_home_dir(_) ->
    {Variable, ExpValue} = case os:type() of
                               {win32, _} ->
                                   {"RABBITMQ_BASE",
                                    "value of RABBITMQ_BASE"};
                               {unix, _} ->
                                   {"SYS_PREFIX",
                                    "value of SYS_PREFIX/var/lib/rabbitmq"}
                           end,
    Value = "value of " ++ Variable,
    os:putenv(Variable, Value),
    ?assertMatch(#{home_dir := ExpValue}, rabbit_env:get_context()),

    os:unsetenv(Variable),
    ?assertNotMatch(#{home_dir := ExpValue}, rabbit_env:get_context()),
    ?assertMatch(#{home_dir := _}, rabbit_env:get_context()),

    os:unsetenv(Variable).

check_default_values(_) ->
    %% When `rabbit_env` is built with `TEST` defined, we can override
    %% the OS type.
    persistent_term:put({rabbit_env, os_type}, {unix, undefined}),
    UnixContext = rabbit_env:get_context(),

    persistent_term:put({rabbit_env, os_type}, {win32, undefined}),
    SavedAppData = os:getenv("APPDATA"),
    os:putenv("APPDATA", "%APPDATA%"),
    Win32Context = rabbit_env:get_context(),
    case SavedAppData of
        false -> os:unsetenv("APPDATA");
        _     -> os:putenv("APPDATA", SavedAppData)
    end,

    persistent_term:erase({rabbit_env, os_type}),

    {RFFValue, RFFOrigin} = forced_feature_flags_on_init_expect(),

    Node = get_default_nodename(),
    NodeS = atom_to_list(Node),

    Origins = #{
      additional_config_files => default,
      advanced_config_file => default,
      amqp_ipaddr => default,
      amqp_tcp_port => default,
      conf_env_file => default,
      default_user => default,
      default_pass => default,
      default_vhost => default,
      enabled_plugins => default,
      enabled_plugins_file => default,
      erlang_cookie => default,
      erlang_dist_tcp_port => default,
      feature_flags_file => default,
      forced_feature_flags_on_init => RFFOrigin,
      interactive_shell => default,
      keep_pid_file_on_exit => default,
      log_base_dir => default,
      log_levels => default,
      main_config_file => default,
      main_log_file => default,
      data_base_dir => default,
      data_dir => default,
      motd_file => default,
      nodename => default,
      nodename_type => default,
      os_type => environment,
      output_supports_colors => default,
      pid_file => default,
      plugins_expand_dir => default,
      plugins_path => default,
      product_name => default,
      product_version => default,
      quorum_queue_dir => default,
      rabbitmq_home => default,
      stream_queue_dir => default
     },

    ?assertEqual(
       #{additional_config_files => "/etc/rabbitmq/conf.d/*.conf",
         advanced_config_file => "/etc/rabbitmq/advanced.config",
         amqp_ipaddr => "auto",
         amqp_tcp_port => 5672,
         conf_env_file => "/etc/rabbitmq/rabbitmq-env.conf",
         config_base_dir => "/etc/rabbitmq",
         home_dir => "/var/lib/rabbitmq",
         dbg_mods => [],
         dbg_output => stdout,
         default_user => undefined,
         default_pass => undefined,
         default_vhost => undefined,
         enabled_plugins => undefined,
         enabled_plugins_file => "/etc/rabbitmq/enabled_plugins",
         erlang_cookie => undefined,
         erlang_dist_tcp_port => 25672,
         feature_flags_file =>
           "/var/lib/rabbitmq/mnesia/" ++ NodeS ++ "-feature_flags",
         forced_feature_flags_on_init => RFFValue,
         interactive_shell => false,
         keep_pid_file_on_exit => false,
         log_base_dir => "/var/log/rabbitmq",
         log_levels => undefined,
         main_config_file => "/etc/rabbitmq/rabbitmq",
         main_log_file => "/var/log/rabbitmq/" ++ NodeS ++ ".log",
         data_base_dir => "/var/lib/rabbitmq/mnesia",
         data_dir => "/var/lib/rabbitmq/mnesia/" ++ NodeS,
         motd_file => "/etc/rabbitmq/motd",
         nodename => Node,
         nodename_type => shortnames,
         os_type => {unix, undefined},
         output_supports_colors => true,
         pid_file => "/var/lib/rabbitmq/mnesia/" ++ NodeS ++ ".pid",
         plugins_expand_dir =>
           "/var/lib/rabbitmq/mnesia/" ++ NodeS ++ "-plugins-expand",
         plugins_path => maps:get(plugins_path, UnixContext),
         product_name => undefined,
         product_version => undefined,
         quorum_queue_dir =>
           "/var/lib/rabbitmq/mnesia/" ++ NodeS ++ "/quorum",
         rabbitmq_home => maps:get(rabbitmq_home, UnixContext),
         stream_queue_dir =>
           "/var/lib/rabbitmq/mnesia/" ++ NodeS ++ "/stream",
         split_nodename => rabbit_nodes_common:parts(Node),
         sys_prefix => "",

         var_origins => Origins#{sys_prefix => default}},
       UnixContext),

    ?assertEqual(
       #{additional_config_files => "%APPDATA%/RabbitMQ/conf.d/*.conf",
         advanced_config_file => "%APPDATA%/RabbitMQ/advanced.config",
         amqp_ipaddr => "auto",
         amqp_tcp_port => 5672,
         conf_env_file => "%APPDATA%/RabbitMQ/rabbitmq-env-conf.bat",
         config_base_dir => "%APPDATA%/RabbitMQ",
         home_dir => "%APPDATA%/RabbitMQ",
         dbg_mods => [],
         dbg_output => stdout,
         default_user => undefined,
         default_pass => undefined,
         default_vhost => undefined,
         enabled_plugins => undefined,
         enabled_plugins_file => "%APPDATA%/RabbitMQ/enabled_plugins",
         erlang_cookie => undefined,
         erlang_dist_tcp_port => 25672,
         feature_flags_file =>
           "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ "-feature_flags",
         forced_feature_flags_on_init => RFFValue,
         interactive_shell => false,
         keep_pid_file_on_exit => false,
         log_base_dir => "%APPDATA%/RabbitMQ/log",
         log_levels => undefined,
         main_config_file => "%APPDATA%/RabbitMQ/rabbitmq",
         main_log_file => "%APPDATA%/RabbitMQ/log/" ++ NodeS ++ ".log",
         data_base_dir => "%APPDATA%/RabbitMQ/db",
         data_dir => "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ "-mnesia",
         motd_file => "%APPDATA%/RabbitMQ/motd.txt",
         nodename => Node,
         nodename_type => shortnames,
         os_type => {win32, undefined},
         output_supports_colors => false,
         pid_file => "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ ".pid",
         plugins_expand_dir =>
           "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ "-plugins-expand",
         plugins_path => maps:get(plugins_path, Win32Context),
         product_name => undefined,
         product_version => undefined,
         quorum_queue_dir =>
           "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ "-mnesia/quorum",
         rabbitmq_base => "%APPDATA%/RabbitMQ",
         rabbitmq_home => maps:get(rabbitmq_home, Win32Context),
         stream_queue_dir =>
           "%APPDATA%/RabbitMQ/db/" ++ NodeS ++ "-mnesia/stream",
         split_nodename => rabbit_nodes_common:parts(Node),

         var_origins => Origins#{rabbitmq_base => default}},
       Win32Context).

forced_feature_flags_on_init_expect() ->
    %% In the case of mixed-versions-cluster testing in CI, the test
    %% sets $RABBITMQ_FEATURE_FLAGS to an empty string. This obviously
    %% changes the context returned by rabbit_env.
    case os:getenv("RABBITMQ_FEATURE_FLAGS") of
        false -> {undefined, default};
        ""    -> {[], environment}
    end.

check_values_from_reachable_remote_node(Config) ->
    PrivDir = ?config(priv_dir, Config),

    DataDir = filename:join(PrivDir, "mnesia"),
    RabbitAppDir = filename:join(PrivDir, "rabbit"),
    RabbitEbinDir = filename:join(RabbitAppDir, "ebin"),

    FeatureFlagsFile = filename:join(PrivDir, "feature_flags"),
    PluginsDir = filename:join(PrivDir, "plugins"),
    EnabledPluginsFile = filename:join(PrivDir, "enabled_plugins"),

    ok = file:make_dir(DataDir),
    ok = file:make_dir(RabbitAppDir),
    ok = file:make_dir(RabbitEbinDir),

    %% Create a fake `rabbit` application.
    App = {application,
           rabbit,
           [{vsn, "fake-rabbit"}]},
    AppFile = filename:join(RabbitEbinDir, "rabbit.app"),
    AppContent = io_lib:format("~tp.~n", [App]),
    ok = file:write_file(AppFile, AppContent),

    %% Start a fake RabbitMQ node.
    Node = rabbit_nodes_common:make(
             {atom_to_list(?FUNCTION_NAME), "localhost"}),
    NodeS = atom_to_list(Node),
    true = os:putenv("RABBITMQ_NODENAME", NodeS),
    Args = ["-noinput",
            "-sname", atom_to_list(Node),
            "-pa", filename:dirname(code:which(rabbit_env)),
            "-pa", filename:dirname(code:where_is_file("rabbit_common.app")),
            "-pa", filename:dirname(code:which(rabbit)),
            "-pa", RabbitEbinDir,
            "-mnesia", "dir",
            rabbit_misc:format("~tp", [DataDir]),
            "-rabbit", "feature_flags_file",
            rabbit_misc:format("~tp", [FeatureFlagsFile]),
            "-rabbit", "plugins_dir",
            rabbit_misc:format("~tp", [PluginsDir]),
            "-rabbit", "enabled_plugins_file",
            rabbit_misc:format("~tp", [EnabledPluginsFile]),
            "-eval",
            "ok = application:load(mnesia),"
            "ok = application:load(rabbit)."],
    PortName = {spawn_executable, os:find_executable("erl")},
    PortSettings = [{cd, PrivDir},
                    {args, Args},
                    {env, [{"ERL_LIBS", false}]},
                    {line, 512},
                    exit_status,
                    stderr_to_stdout],
    ct:pal(
      "Starting fake RabbitMQ node with the following settings:~n~tp",
      [PortSettings]),
    Pid = spawn_link(
            fun() ->
                    Port = erlang:open_port(PortName, PortSettings),
                    consume_stdout(Port, Node)
            end),
    wait_for_remote_node(Node),

    try
        persistent_term:put({rabbit_env, os_type}, {unix, undefined}),
        TakeFromRemoteNode = {Node, 120000},
        UnixContext = rabbit_env:get_context(TakeFromRemoteNode),

        persistent_term:erase({rabbit_env, os_type}),

        {RFFValue, RFFOrigin} = forced_feature_flags_on_init_expect(),

        Origins = #{
          additional_config_files => default,
          advanced_config_file => default,
          amqp_ipaddr => default,
          amqp_tcp_port => default,
          conf_env_file => default,
          default_user => default,
          default_pass => default,
          default_vhost => default,
          enabled_plugins => default,
          enabled_plugins_file => remote_node,
          erlang_cookie => default,
          erlang_dist_tcp_port => default,
          feature_flags_file => remote_node,
          forced_feature_flags_on_init => RFFOrigin,
          interactive_shell => default,
          keep_pid_file_on_exit => default,
          log_base_dir => default,
          log_levels => default,
          main_config_file => default,
          main_log_file => default,
          data_base_dir => default,
          data_dir => remote_node,
          motd_file => default,
          nodename => environment,
          nodename_type => default,
          os_type => environment,
          output_supports_colors => default,
          pid_file => default,
          plugins_expand_dir => default,
          plugins_path => remote_node,
          product_name => default,
          product_version => default,
          quorum_queue_dir => default,
          rabbitmq_home => default,
          stream_queue_dir => default
         },

        ?assertEqual(
           #{additional_config_files => "/etc/rabbitmq/conf.d/*.conf",
             advanced_config_file => "/etc/rabbitmq/advanced.config",
             amqp_ipaddr => "auto",
             amqp_tcp_port => 5672,
             conf_env_file => "/etc/rabbitmq/rabbitmq-env.conf",
             config_base_dir => "/etc/rabbitmq",
             home_dir => "/var/lib/rabbitmq",
             dbg_mods => [],
             dbg_output => stdout,
             default_user => undefined,
             default_pass => undefined,
             default_vhost => undefined,
             enabled_plugins => undefined,
             enabled_plugins_file => EnabledPluginsFile,
             erlang_cookie => undefined,
             erlang_dist_tcp_port => 25672,
             feature_flags_file => FeatureFlagsFile,
             forced_feature_flags_on_init => RFFValue,
             from_remote_node => TakeFromRemoteNode,
             interactive_shell => false,
             keep_pid_file_on_exit => false,
             log_base_dir => "/var/log/rabbitmq",
             log_levels => undefined,
             main_config_file => "/etc/rabbitmq/rabbitmq",
             main_log_file => "/var/log/rabbitmq/" ++ NodeS ++ ".log",
             data_base_dir => undefined,
             data_dir => DataDir,
             motd_file => undefined,
             nodename => Node,
             nodename_type => shortnames,
             os_type => {unix, undefined},
             output_supports_colors => true,
             pid_file => undefined,
             plugins_expand_dir => undefined,
             plugins_path => PluginsDir,
             product_name => undefined,
             product_version => undefined,
             quorum_queue_dir => DataDir ++ "/quorum",
             rabbitmq_home => maps:get(rabbitmq_home, UnixContext),
             stream_queue_dir => DataDir ++ "/stream",
             split_nodename => rabbit_nodes_common:parts(Node),
             sys_prefix => "",

             var_origins => Origins#{sys_prefix => default}},
           UnixContext)
    after
        os:unsetenv("RABBITMQ_NODENAME"),
        unlink(Pid),
        rpc:call(Node, erlang, halt, [])
    end.

consume_stdout(Port, Nodename) ->
    receive
        {Port, {exit_status, X}} ->
            ?assertEqual(0, X);
        {Port, {data, Out}} ->
            ct:pal("stdout: ~tp", [Out]),
            consume_stdout(Port, Nodename)
    end.

wait_for_remote_node(Nodename) ->
    case net_adm:ping(Nodename) of
        pong ->
            Ret = erpc:call(
                    Nodename, application, get_env, [rabbit, plugins_dir]),
            case Ret of
                {ok, Val} when is_list(Val) ->
                    ok;
                _ ->
                    timer:sleep(200),
                    wait_for_remote_node(Nodename)
            end;
        pang ->
            timer:sleep(200),
            wait_for_remote_node(Nodename)
    end.

check_values_from_offline_remote_node(_) ->
    Node = rabbit_nodes_common:make(
             {atom_to_list(?FUNCTION_NAME), "localhost"}),
    NodeS = atom_to_list(Node),
    true = os:putenv("RABBITMQ_NODENAME", NodeS),

    persistent_term:put({rabbit_env, os_type}, {unix, undefined}),
    UnixContext = rabbit_env:get_context(offline),

    persistent_term:erase({rabbit_env, os_type}),
    os:unsetenv("RABBITMQ_NODENAME"),

    {RFFValue, RFFOrigin} = forced_feature_flags_on_init_expect(),

    Origins = #{
      additional_config_files => default,
      advanced_config_file => default,
      amqp_ipaddr => default,
      amqp_tcp_port => default,
      conf_env_file => default,
      default_user => default,
      default_pass => default,
      default_vhost => default,
      enabled_plugins => default,
      enabled_plugins_file => default,
      erlang_cookie => default,
      erlang_dist_tcp_port => default,
      feature_flags_file => default,
      forced_feature_flags_on_init => RFFOrigin,
      interactive_shell => default,
      keep_pid_file_on_exit => default,
      log_base_dir => default,
      log_levels => default,
      main_config_file => default,
      main_log_file => default,
      data_base_dir => default,
      data_dir => default,
      motd_file => default,
      nodename => environment,
      nodename_type => default,
      os_type => environment,
      output_supports_colors => default,
      pid_file => default,
      plugins_expand_dir => default,
      plugins_path => default,
      product_name => default,
      product_version => default,
      quorum_queue_dir => default,
      rabbitmq_home => default,
      stream_queue_dir => default
     },

    ?assertEqual(
       #{additional_config_files => "/etc/rabbitmq/conf.d/*.conf",
         advanced_config_file => "/etc/rabbitmq/advanced.config",
         amqp_ipaddr => "auto",
         amqp_tcp_port => 5672,
         conf_env_file => "/etc/rabbitmq/rabbitmq-env.conf",
         config_base_dir => "/etc/rabbitmq",
         home_dir => "/var/lib/rabbitmq",
         dbg_mods => [],
         dbg_output => stdout,
         default_user => undefined,
         default_pass => undefined,
         default_vhost => undefined,
         enabled_plugins => undefined,
         enabled_plugins_file => undefined,
         erlang_cookie => undefined,
         erlang_dist_tcp_port => 25672,
         feature_flags_file => undefined,
         forced_feature_flags_on_init => RFFValue,
         from_remote_node => offline,
         interactive_shell => false,
         keep_pid_file_on_exit => false,
         log_base_dir => "/var/log/rabbitmq",
         log_levels => undefined,
         main_config_file => "/etc/rabbitmq/rabbitmq",
         main_log_file => "/var/log/rabbitmq/" ++ NodeS ++ ".log",
         data_base_dir => undefined,
         data_dir => undefined,
         motd_file => undefined,
         nodename => Node,
         nodename_type => shortnames,
         os_type => {unix, undefined},
         output_supports_colors => true,
         pid_file => undefined,
         plugins_expand_dir => undefined,
         plugins_path => undefined,
         product_name => undefined,
         product_version => undefined,
         quorum_queue_dir => undefined,
         rabbitmq_home => maps:get(rabbitmq_home, UnixContext),
         stream_queue_dir => undefined,
         split_nodename => rabbit_nodes_common:parts(Node),
         sys_prefix => "",

         var_origins => Origins#{sys_prefix => default}},
       UnixContext).

check_context_to_app_env_vars(_) ->
    %% When `rabbit_env` is built with `TEST` defined, we can override
    %% the OS type.
    persistent_term:put({rabbit_env, os_type}, {unix, undefined}),
    UnixContext = rabbit_env:get_context(),

    persistent_term:erase({rabbit_env, os_type}),

    Vars = [{mnesia, dir, maps:get(data_dir, UnixContext)},
            {ra, data_dir, maps:get(quorum_queue_dir, UnixContext)},
            {osiris, data_dir, maps:get(stream_queue_dir, UnixContext)},
            {rabbit, feature_flags_file,
             maps:get(feature_flags_file, UnixContext)},
            {rabbit, plugins_dir, maps:get(plugins_path, UnixContext)},
            {rabbit, plugins_expand_dir,
             maps:get(plugins_expand_dir, UnixContext)},
            {rabbit, enabled_plugins_file,
             maps:get(enabled_plugins_file, UnixContext)}],

    lists:foreach(
      fun({App, Param, _}) ->
              ?assertEqual(undefined, application:get_env(App, Param))
      end,
      Vars),

    rabbit_env:context_to_app_env_vars(UnixContext),
    lists:foreach(
      fun({App, Param, Value}) ->
              ?assertEqual({ok, Value}, application:get_env(App, Param))
      end,
      Vars),

    lists:foreach(
      fun({App, Param, _}) ->
              application:unset_env(App, Param),
              ?assertEqual(undefined, application:get_env(App, Param))
      end,
      Vars),

    rabbit_env:context_to_app_env_vars_no_logging(UnixContext),
    lists:foreach(
      fun({App, Param, Value}) ->
              ?assertEqual({ok, Value}, application:get_env(App, Param))
      end,
      Vars).

%% The ebin directories of hot-patched applications, recorded by
%% `rabbit_boot' in a persistent term, must stay ahead of the plugins
%% directories, which contain the unpatched version of the same
%% applications.
check_context_to_code_path_keeps_patch_ebins(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Base = filename:join(PrivDir, ?FUNCTION_NAME),
    PluginsDir = filename:join(Base, "plugins"),
    InstalledEbinDir = filename:join([PluginsDir, "my_patched_app-1.0", "ebin"]),
    OtherEbinDir = filename:join([PluginsDir, "my_other_app-1.0", "ebin"]),
    PatchEbinDir1 = filename:join([Base, "patches", "my_patched_app-1.1", "ebin"]),
    PatchEbinDir2 = filename:join([Base, "patches", "my_patched_lib-2.1", "ebin"]),
    lists:foreach(fun(Dir) -> ok = filelib:ensure_path(Dir) end,
                  [InstalledEbinDir, OtherEbinDir, PatchEbinDir1, PatchEbinDir2]),
    Ours = [InstalledEbinDir, OtherEbinDir, PatchEbinDir1, PatchEbinDir2],
    Context = #{os_type => {unix, undefined}, plugins_path => PluginsDir},
    try
        %% Without patches, the plugins directories are in front.
        rabbit_env:context_to_code_path(Context),
        ?assertEqual(
           lists:sort([InstalledEbinDir, OtherEbinDir]),
           lists:sort([Dir || Dir <- code:get_path(), lists:member(Dir, Ours)])),

        %% As done at boot: the patches are added first, then the
        %% plugins directories.
        persistent_term:put({rabbit_boot, patch_ebins},
                            [PatchEbinDir1, PatchEbinDir2]),
        true = code:add_patha(PatchEbinDir1),
        true = code:add_patha(PatchEbinDir2),
        rabbit_env:context_to_code_path(Context),
        Path = code:get_path(),
        OursInPath = [Dir || Dir <- Path, lists:member(Dir, Ours)],
        %% Each directory is in the code path once, the patches first
        %% and in the recorded order.
        ?assertEqual(4, length(OursInPath)),
        ?assertEqual([PatchEbinDir1, PatchEbinDir2],
                     lists:sublist(OursInPath, 2)),
        ?assertEqual([PatchEbinDir1, PatchEbinDir2], lists:sublist(Path, 2))
    after
        persistent_term:erase({rabbit_boot, patch_ebins}),
        [code:del_path(Dir) || Dir <- Ours]
    end.

%% `code:which/1' walks every directory. The installed ebin of a
%% patched plugin must not be added, or a module the patch removed
%% loads again after a restart.
check_context_to_code_path_drops_patched_plugin(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Base = filename:join(PrivDir, ?FUNCTION_NAME),
    PluginsDir = filename:join(Base, "plugins"),
    InstalledEbinDir = filename:join([PluginsDir, "my_patched_app-1.0", "ebin"]),
    OtherEbinDir = filename:join([PluginsDir, "my_other_app-1.0", "ebin"]),
    PatchEbinDir = filename:join([Base, "patches", "my_patched_app-1.1", "ebin"]),
    lists:foreach(fun(Dir) -> ok = filelib:ensure_path(Dir) end,
                  [InstalledEbinDir, OtherEbinDir, PatchEbinDir]),
    Gone = rabbit_env_removed_mod,
    Forms = [{attribute, 1, module, Gone},
             {attribute, 2, export, [{vsn, 0}]},
             {function, 3, vsn, 0,
              [{clause, 3, [], [], [{atom, 3, installed}]}]}],
    {ok, Gone, Bin} = compile:forms(Forms, []),
    ok = file:write_file(filename:join(InstalledEbinDir,
                                       "rabbit_env_removed_mod.beam"), Bin),
    Context = #{os_type => {unix, undefined}, plugins_path => PluginsDir},
    Ours = [InstalledEbinDir, OtherEbinDir, PatchEbinDir],
    try
        true = code:add_patha(PatchEbinDir),
        persistent_term:put({rabbit_boot, patch_ebins}, [PatchEbinDir]),
        rabbit_env:context_to_code_path(Context),
        ?assertEqual(non_existing, code:which(Gone)),
        ?assertNot(lists:member(InstalledEbinDir, code:get_path())),
        ?assert(lists:member(OtherEbinDir, code:get_path())),
        ?assertEqual(PatchEbinDir, hd(code:get_path()))
    after
        persistent_term:erase({rabbit_boot, patch_ebins}),
        [code:del_path(Dir) || Dir <- Ours]
    end.

check_context_to_code_path(Config) ->
    PrivDir = ?config(priv_dir, Config),
    PluginsDir1 = filename:join(
                     PrivDir, rabbit_misc:format("~ts-1", [?FUNCTION_NAME])),
    MyPlugin1Dir = filename:join(PluginsDir1, "my_plugin1"),
    MyPlugin1EbinDir = filename:join(MyPlugin1Dir, "ebin"),
    PluginsDir2 = filename:join(
                     PrivDir, rabbit_misc:format("~ts-2", [?FUNCTION_NAME])),
    MyPlugin2Dir = filename:join(PluginsDir2, "my_plugin2"),
    MyPlugin2EbinDir = filename:join(MyPlugin2Dir, "ebin"),

    ok = file:make_dir(PluginsDir1),
    ok = file:make_dir(MyPlugin1Dir),
    ok = file:make_dir(MyPlugin1EbinDir),
    ok = file:make_dir(PluginsDir2),
    ok = file:make_dir(MyPlugin2Dir),
    ok = file:make_dir(MyPlugin2EbinDir),

    %% On Unix.
    %%
    %% We can't test the Unix codepath on Windows because the drive letter
    %% separator conflicts with the path separator (they are both ':').
    %% However, the Windows codepath can be tested on both Unix and Windows.
    case os:type() of
        {unix, _} ->
            UnixPluginsPath = PluginsDir1 ++ ":" ++ PluginsDir2,
            true = os:putenv("RABBITMQ_PLUGINS_DIR", UnixPluginsPath),
            persistent_term:put({rabbit_env, os_type}, {unix, undefined}),
            UnixContext = rabbit_env:get_context(),

            persistent_term:erase({rabbit_env, os_type}),
            os:unsetenv("RABBITMQ_PLUGINS_DIR"),

            ?assertEqual(UnixPluginsPath, maps:get(plugins_path, UnixContext)),

            OldCodePath1 = code:get_path(),
            ?assertNot(lists:member(MyPlugin1EbinDir, OldCodePath1)),
            ?assertNot(lists:member(MyPlugin2EbinDir, OldCodePath1)),

            rabbit_env:context_to_code_path(UnixContext),

            NewCodePath1 = code:get_path(),
            ?assert(lists:member(MyPlugin1EbinDir, NewCodePath1)),
            ?assert(lists:member(MyPlugin2EbinDir, NewCodePath1)),
            ?assertEqual(
               [MyPlugin1EbinDir, MyPlugin2EbinDir],
               lists:filter(
                 fun(Dir) ->
                         Dir =:= MyPlugin1EbinDir orelse
                         Dir =:= MyPlugin2EbinDir
                 end, NewCodePath1)),

            true = code:del_path(MyPlugin1EbinDir),
            true = code:del_path(MyPlugin2EbinDir);
        _ ->
            ok
    end,

    %% On Windows.
    Win32PluginsPath = PluginsDir1 ++ ";" ++ PluginsDir2,
    true = os:putenv("RABBITMQ_PLUGINS_DIR", Win32PluginsPath),
    persistent_term:put({rabbit_env, os_type}, {win32, undefined}),
    Win32Context = rabbit_env:get_context(),

    persistent_term:erase({rabbit_env, os_type}),
    os:unsetenv("RABBITMQ_PLUGINS_DIR"),

    ?assertEqual(Win32PluginsPath, maps:get(plugins_path, Win32Context)),

    OldCodePath2 = code:get_path(),
    ?assertNot(lists:member(MyPlugin1EbinDir, OldCodePath2)),
    ?assertNot(lists:member(MyPlugin2EbinDir, OldCodePath2)),

    rabbit_env:context_to_code_path(Win32Context),

    NewCodePath2 = code:get_path(),
    ?assert(lists:member(MyPlugin1EbinDir, NewCodePath2)),
    ?assert(lists:member(MyPlugin2EbinDir, NewCodePath2)),
    ?assertEqual(
       [MyPlugin1EbinDir, MyPlugin2EbinDir],
       lists:filter(
         fun(Dir) ->
                 Dir =:= MyPlugin1EbinDir orelse
                 Dir =:= MyPlugin2EbinDir
         end, NewCodePath2)),

    true = code:del_path(MyPlugin1EbinDir),
    true = code:del_path(MyPlugin2EbinDir).

check_RABBITMQ_ADVANCED_CONFIG_FILE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_ADVANCED_CONFIG_FILE",
                            advanced_config_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_CONFIG_FILE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_CONFIG_FILE",
                            main_config_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_CONFIG_FILES(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_CONFIG_FILES",
                            additional_config_files,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_DEFAULT_PASS(_) ->
    Value1 = random_string(),
    check_variable("RABBITMQ_DEFAULT_PASS",
                   default_pass,
                   Value1, list_to_binary(Value1)).

check_RABBITMQ_DEFAULT_USER(_) ->
    Value1 = random_string(),
    check_variable("RABBITMQ_DEFAULT_USER",
                   default_user,
                   Value1, list_to_binary(Value1)).

check_RABBITMQ_DEFAULT_VHOST(_) ->
    Value1 = random_string(),
    check_variable("RABBITMQ_DEFAULT_VHOST",
                   default_vhost,
                   Value1, list_to_binary(Value1)).

check_RABBITMQ_DIST_PORT(_) ->
    Value1 = random_int(),
    Value2 = random_int(),
    check_prefixed_variable("RABBITMQ_DIST_PORT",
                            erlang_dist_tcp_port,
                            25672,
                            integer_to_list(Value1), Value1,
                            integer_to_list(Value2), Value2).

check_RABBITMQ_ENABLED_PLUGINS(_) ->
    Value1 = [random_atom(), random_atom()],
    Value2 = [random_atom(), random_atom()],
    check_prefixed_variable("RABBITMQ_ENABLED_PLUGINS",
                            enabled_plugins,
                            '_',
                            "", [],
                            "", []),
    check_prefixed_variable("RABBITMQ_ENABLED_PLUGINS",
                            enabled_plugins,
                            '_',
                            rabbit_misc:format("~ts,~ts", Value1), Value1,
                            rabbit_misc:format("~ts,~ts", Value2), Value2).

check_RABBITMQ_ENABLED_PLUGINS_FILE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_ENABLED_PLUGINS_FILE",
                            enabled_plugins_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_ERLANG_COOKIE(_) ->
    Value1 = random_atom(),
    check_variable("RABBITMQ_ERLANG_COOKIE",
                   erlang_cookie,
                   atom_to_list(Value1), Value1).

check_RABBITMQ_FEATURE_FLAGS_FILE(_) ->
    Value1 = random_string(),
    check_variable("RABBITMQ_FEATURE_FLAGS_FILE",
                   feature_flags_file,
                   Value1, Value1).

check_RABBITMQ_KEEP_PID_FILE_ON_EXIT(_) ->
    Value1 = true,
    Value2 = false,
    check_prefixed_variable("RABBITMQ_KEEP_PID_FILE_ON_EXIT",
                            keep_pid_file_on_exit,
                            false,
                            atom_to_list(Value1), Value1,
                            atom_to_list(Value2), Value2).

check_RABBITMQ_LOG(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            "critical", #{global => critical},
                            "emergency", #{global => emergency}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1, #{Value1 => info},
                            Value2, #{Value2 => info}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1 ++ ",none", #{global => none,
                                                 Value1 => info},
                            Value2 ++ ",none", #{global => none,
                                                 Value2 => info}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1 ++ "=debug", #{Value1 => debug},
                            Value2 ++ "=info", #{Value2 => info}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1 ++ ",-color", #{Value1 => info,
                                                   color => false},
                            Value2 ++ ",+color", #{Value2 => info,
                                                   color => true}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1 ++ "=notice,-color", #{Value1 => notice,
                                                          color => false},
                            Value2 ++ "=warning,+color", #{Value2 => warning,
                                                           color => true}),
    check_prefixed_variable("RABBITMQ_LOG",
                            log_levels,
                            '_',
                            Value1 ++ "=error," ++ Value2, #{Value1 => error,
                                                             Value2 => info},
                            Value2 ++ "=alert," ++ Value1, #{Value1 => info,
                                                             Value2 => alert}).

check_RABBITMQ_LOG_BASE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_LOG_BASE",
                            log_base_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_LOGS(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_LOGS",
                            main_log_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_MNESIA_BASE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_MNESIA_BASE",
                            data_base_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_MNESIA_DIR(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_MNESIA_DIR",
                            data_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_NODE_IP_ADDRESS(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_NODE_IP_ADDRESS",
                            amqp_ipaddr,
                            "auto",
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_NODE_PORT(_) ->
    Value1 = random_int(),
    Value2 = random_int(),
    check_prefixed_variable("RABBITMQ_NODE_PORT",
                            amqp_tcp_port,
                            5672,
                            integer_to_list(Value1), Value1,
                            integer_to_list(Value2), Value2).

check_RABBITMQ_NODENAME(_) ->
    DefaultNodename = get_default_nodename(),
    {_, DefaultHostname} = rabbit_nodes_common:parts(DefaultNodename),

    Value1 = random_atom(),
    Value2 = random_atom(),
    check_prefixed_variable("RABBITMQ_NODENAME",
                            nodename,
                            DefaultNodename,
                            atom_to_list(Value1),
                            list_to_atom(
                              atom_to_list(Value1) ++ "@" ++ DefaultHostname),
                            atom_to_list(Value2),
                            list_to_atom(
                              atom_to_list(Value2) ++ "@" ++ DefaultHostname)),

    Value3 = list_to_atom(random_string() ++ "@" ++ random_string()),
    Value4 = list_to_atom(random_string() ++ "@" ++ random_string()),
    check_prefixed_variable("RABBITMQ_NODENAME",
                            nodename,
                            DefaultNodename,
                            atom_to_list(Value3), Value3,
                            atom_to_list(Value4), Value4).

check_RABBITMQ_PID_FILE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_PID_FILE",
                            pid_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_PLUGINS_DIR(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_PLUGINS_DIR",
                            plugins_path,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_PLUGINS_EXPAND_DIR(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_PLUGINS_EXPAND_DIR",
                            plugins_expand_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_PRODUCT_NAME(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_PRODUCT_NAME",
                            product_name,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_PRODUCT_VERSION(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_PRODUCT_VERSION",
                            product_version,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_MOTD_FILE(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_MOTD_FILE",
                            motd_file,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_QUORUM_DIR(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_QUORUM_DIR",
                            quorum_queue_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).

check_RABBITMQ_STREAM_DIR(_) ->
    Value1 = random_string(),
    Value2 = random_string(),
    check_prefixed_variable("RABBITMQ_STREAM_DIR",
                            stream_queue_dir,
                            '_',
                            Value1, Value1,
                            Value2, Value2).
check_RABBITMQ_USE_LOGNAME(_) ->
    check_prefixed_variable("RABBITMQ_USE_LONGNAME",
                            nodename_type,
                            shortnames,
                            "true", longnames,
                            "false", shortnames).

check_value_is_yes(_) ->
    ?assert(rabbit_env:value_is_yes("1")),
    ?assert(rabbit_env:value_is_yes("yes")),
    ?assert(rabbit_env:value_is_yes("true")),
    ?assertNot(rabbit_env:value_is_yes("0")),
    ?assertNot(rabbit_env:value_is_yes("no")),
    ?assertNot(rabbit_env:value_is_yes("false")),
    ?assertNot(rabbit_env:value_is_yes(random_string() ++ ".")).

check_log_process_env(_) ->
    PassSecret = "pass-secret-" ++ random_string(),
    PlainValue = "plain-value-" ++ random_string(),
    UnusedValue = "unused-value-" ++ random_string(),
    UnusedVar = "RABBIT_ENV_SUITE_TEST_UNUSED",
    Lines = with_env_vars(
              [{"RABBITMQ_ERLANG_COOKIE", ?FIXED_COOKIE_SECRET},
               {"RABBITMQ_DEFAULT_PASS", PassSecret},
               {"RABBITMQ_LOGS", PlainValue},
               {UnusedVar, UnusedValue}],
              fun() -> capture_debug_log(fun rabbit_env:log_process_env/0) end),
    ?assertNot(log_contains(Lines, ?FIXED_COOKIE_SECRET)),
    ?assertNot(log_contains(Lines, PassSecret)),
    ?assert(log_contains(Lines, "******")),
    ?assert(log_contains(Lines, ?FIXED_COOKIE_HASH)),
    %% A used, non-sensitive var logs its real value.
    ?assert(log_contains(Lines, PlainValue)),
    %% An unused var's name is logged, never its value.
    ?assertNot(log_contains(Lines, UnusedValue)),
    ?assert(log_contains(Lines, UnusedVar ++ " (unused)")).

%% Any `RABBITMQ_*` variable is controlled by RabbitMQ itself, even
%% one only consumed by the launch scripts and not read by
%% `rabbit_env` directly; showing its real value is safe.
check_log_process_env_shows_unlisted_rabbitmq_vars(_) ->
    Value = "boot-module-" ++ random_string(),
    Lines = with_env_vars(
              [{"RABBITMQ_BOOT_MODULE", Value}],
              fun() -> capture_debug_log(fun rabbit_env:log_process_env/0) end),
    ?assert(log_contains(Lines, Value)),
    ?assertNot(
       log_contains(Lines, "RABBITMQ_BOOT_MODULE (unused)")).

%% Not `RABBITMQ_`-prefixed, but genuinely read by rabbit's own
%% runtime code (rabbit_prelaunch_logging/rabbit_peer_discovery).
check_log_process_env_shows_erl_crash_dump_and_inetrc(_) ->
    CrashDumpValue = "crash-dump-" ++ random_string(),
    InetrcValue = "inetrc-" ++ random_string(),
    Lines = with_env_vars(
              [{"ERL_CRASH_DUMP", CrashDumpValue},
               {"ERL_INETRC", InetrcValue}],
              fun() -> capture_debug_log(fun rabbit_env:log_process_env/0) end),
    ?assert(log_contains(Lines, CrashDumpValue)),
    ?assert(log_contains(Lines, InetrcValue)),
    ?assertNot(log_contains(Lines, "ERL_CRASH_DUMP (unused)")),
    ?assertNot(log_contains(Lines, "ERL_INETRC (unused)")).

%% Not `RABBITMQ_`-prefixed, but genuinely read/exported by
%% `scripts/rabbitmq-env`; "(unused)" would be a false claim for
%% these, since they're used, just not by rabbit_env directly.
check_log_process_env_shows_erl_script_vars(_) ->
    LibsValue = "libs-" ++ random_string(),
    PortValue = "epmd-port-" ++ random_string(),
    AddressValue = "epmd-address-" ++ random_string(),
    EtsTablesValue = "ets-tables-" ++ random_string(),
    PortsValue = "ports-" ++ random_string(),
    Lines = with_env_vars(
              [{"ERL_LIBS", LibsValue},
               {"ERL_EPMD_PORT", PortValue},
               {"ERL_EPMD_ADDRESS", AddressValue},
               {"ERL_MAX_ETS_TABLES", EtsTablesValue},
               {"ERL_MAX_PORTS", PortsValue}],
              fun() -> capture_debug_log(fun rabbit_env:log_process_env/0) end),
    ?assert(log_contains(Lines, LibsValue)),
    ?assert(log_contains(Lines, PortValue)),
    ?assert(log_contains(Lines, AddressValue)),
    ?assert(log_contains(Lines, EtsTablesValue)),
    ?assert(log_contains(Lines, PortsValue)),
    ?assertNot(log_contains(Lines, "ERL_LIBS (unused)")),
    ?assertNot(log_contains(Lines, "ERL_EPMD_PORT (unused)")),
    ?assertNot(log_contains(Lines, "ERL_EPMD_ADDRESS (unused)")),
    ?assertNot(log_contains(Lines, "ERL_MAX_ETS_TABLES (unused)")),
    ?assertNot(log_contains(Lines, "ERL_MAX_PORTS (unused)")).

%% Sets each `{Var, Value}`, runs `Fun`, then restores each `Var` to
%% whatever it was before (unset if it wasn't set), even if `Fun`
%% throws.
with_env_vars(VarValues, Fun) ->
    Saved = [{Var, os:getenv(Var)} || {Var, _} <- VarValues],
    lists:foreach(fun({Var, Value}) -> os:putenv(Var, Value) end, VarValues),
    try
        Fun()
    after
        lists:foreach(
          fun({Var, false}) -> os:unsetenv(Var);
             ({Var, Value}) -> os:putenv(Var, Value)
          end, Saved)
    end.

check_log_context(_) ->
    CookieSecret = list_to_atom(?FIXED_COOKIE_SECRET),
    PassSecret = list_to_binary("pass-secret-" ++ random_string()),
    PlainValue = list_to_binary("plain-value-" ++ random_string()),
    Context = maps:merge(
                rabbit_env:get_context(),
                #{erlang_cookie => CookieSecret,
                  default_pass => PassSecret,
                  default_vhost => PlainValue}),
    Lines = capture_debug_log(fun() -> rabbit_env:log_context(Context) end),
    ?assertNot(log_contains(Lines, ?FIXED_COOKIE_SECRET)),
    ?assertNot(log_contains(Lines, binary_to_list(PassSecret))),
    ?assert(log_contains(Lines, "******")),
    ?assert(log_contains(Lines, ?FIXED_COOKIE_HASH)),
    ?assert(log_contains(Lines, binary_to_list(PlainValue))).

%% Must not crash when unset.
check_log_context_with_default_values(_) ->
    %% `get_prefixed_env_var/1` falls back to the unprefixed name.
    Lines = without_env_vars(
              ["RABBITMQ_ERLANG_COOKIE", "ERLANG_COOKIE",
               "RABBITMQ_DEFAULT_PASS", "DEFAULT_PASS"],
              fun() ->
                      Context = rabbit_env:get_context(),
                      ?assertMatch(
                         #{erlang_cookie := undefined,
                           default_pass := undefined},
                         Context),
                      capture_debug_log(
                        fun() -> rabbit_env:log_context(Context) end)
              end),
    ?assert(log_contains(Lines, "erlang_cookie: undefined")),
    ?assert(log_contains(Lines, "default_pass: undefined")).

%% Like `with_env_vars/2`, but forces each `Var` unset for the
%% duration of `Fun` instead of setting it.
without_env_vars(Vars, Fun) ->
    Saved = [{Var, os:getenv(Var)} || Var <- Vars],
    lists:foreach(fun os:unsetenv/1, Vars),
    try
        Fun()
    after
        lists:foreach(
          fun({_Var, false}) -> ok;
             ({Var, Value}) -> os:putenv(Var, Value)
          end, Saved)
    end.

%% Captures `?LOG_DEBUG` output via a temporary logger handler.
capture_debug_log(Fun) ->
    Ref = make_ref(),
    HandlerId = list_to_atom(
                  "rabbit_env_SUITE_log_capture_" ++
                  integer_to_list(erlang:unique_integer([positive]))),
    #{level := PrevLevel} = logger:get_primary_config(),
    ok = logger:set_primary_config(level, debug),
    ok = logger:add_handler(
           HandlerId, ?MODULE,
           #{config => #{pid => self(), ref => Ref}, level => debug}),
    try
        Fun()
    after
        _ = logger:remove_handler(HandlerId),
        ok = logger:set_primary_config(level, PrevLevel)
    end,
    [format_event(Event) || Event <- drain_log_events(Ref, [])].

drain_log_events(Ref, Acc) ->
    receive
        {Ref, Event} -> drain_log_events(Ref, [Event | Acc])
    after 500 ->
        lists:reverse(Acc)
    end.

format_event(#{msg := {Fmt, Args}}) when is_list(Fmt) ->
    lists:flatten(io_lib:format(Fmt, Args));
format_event(_) ->
    "".

log_contains(Lines, Needle) ->
    lists:any(fun(Line) -> string:find(Line, Needle) =/= nomatch end, Lines).

%% Used by `capture_debug_log/1`.
log(LogEvent, #{config := #{pid := Pid, ref := Ref}}) ->
    Pid ! {Ref, LogEvent},
    ok.

check_get_used_env_vars(_) ->
    os:putenv("RABBITMQ_LOGS", "-"),
    os:putenv("CONFIG_FILE", "filename"),
    Vars = rabbit_env:get_used_env_vars(),
    ?assert(lists:keymember("RABBITMQ_LOGS", 1, Vars)),
    ?assert(lists:keymember("CONFIG_FILE", 1, Vars)),
    ?assertNot(lists:keymember("HOME", 1, Vars)),
    ?assertNot(lists:keymember("PATH", 1, Vars)),
    os:unsetenv("RABBITMQ_LOGS"),
    os:unsetenv("CONFIG_FILE").

%% `SYS_PREFIX` is listed bare (no `RABBITMQ_` prefix) in
%% `?USED_ENV_VARS`; it must still be recognized as used.
check_get_used_env_vars_recognizes_bare_entries(_) ->
    Value = "prefix-" ++ random_string(),
    Vars = with_env_vars(
             [{"SYS_PREFIX", Value}],
             fun() -> rabbit_env:get_used_env_vars() end),
    ?assertEqual(Value, proplists:get_value("SYS_PREFIX", Vars)).

%% `SYS_PREFIX` set via `$RABBITMQ_CONF_ENV_FILE` and not already in
%% the OS environment must be re-exported, so `sys_prefix/1`'s later
%% `os:getenv/1` picks it up.
check_parse_conf_env_file_output1_reexports_bare_entries(_) ->
    without_env_vars(
      ["SYS_PREFIX"],
      fun() ->
              Value = "prefix-" ++ random_string(),
              Context = #{os_type => os:type()},
              rabbit_env:parse_conf_env_file_output1(
                Context, ["SYS_PREFIX=" ++ Value]),
              ?assertEqual(Value, os:getenv("SYS_PREFIX"))
      end).

%% Any `RABBITMQ_*` variable set via `$RABBITMQ_CONF_ENV_FILE`, not
%% just the ones `rabbit_env` reads directly, must be re-exported.
check_parse_conf_env_file_output1_reexports_unlisted_rabbitmq_vars(_) ->
    without_env_vars(
      ["RABBITMQ_BOOT_MODULE"],
      fun() ->
              Value = "boot-module-" ++ random_string(),
              Context = #{os_type => os:type()},
              rabbit_env:parse_conf_env_file_output1(
                Context, ["RABBITMQ_BOOT_MODULE=" ++ Value]),
              ?assertEqual(Value, os:getenv("RABBITMQ_BOOT_MODULE"))
      end).

%% Same, for two of the other non-prefixed `?USED_ENV_VARS` entries.
check_parse_conf_env_file_output1_reexports_erl_crash_dump_and_inetrc(_) ->
    without_env_vars(
      ["ERL_CRASH_DUMP", "ERL_INETRC"],
      fun() ->
              CrashDumpValue = "crash-dump-" ++ random_string(),
              InetrcValue = "inetrc-" ++ random_string(),
              Context = #{os_type => os:type()},
              rabbit_env:parse_conf_env_file_output1(
                Context,
                ["ERL_CRASH_DUMP=" ++ CrashDumpValue,
                 "ERL_INETRC=" ++ InetrcValue]),
              ?assertEqual(CrashDumpValue, os:getenv("ERL_CRASH_DUMP")),
              ?assertEqual(InetrcValue, os:getenv("ERL_INETRC"))
      end).

%% Same, for the vars scripts/rabbitmq-env reads or exports.
check_parse_conf_env_file_output1_reexports_erl_script_vars(_) ->
    Vars = ["ERL_LIBS", "ERL_EPMD_PORT", "ERL_EPMD_ADDRESS",
            "ERL_MAX_ETS_TABLES", "ERL_MAX_PORTS"],
    without_env_vars(
      Vars,
      fun() ->
              Values = [{Var, Var ++ "-" ++ random_string()} || Var <- Vars],
              Context = #{os_type => os:type()},
              rabbit_env:parse_conf_env_file_output1(
                Context,
                [Var ++ "=" ++ Value || {Var, Value} <- Values]),
              lists:foreach(
                fun({Var, Value}) ->
                        ?assertEqual(Value, os:getenv(Var))
                end, Values)
      end).

%% Only the known secrets are redacted, by exact name (prefixed or
%% not), never by a name that merely looks sensitive.
check_redact_only_known_secrets(_) ->
    ?assertEqual("******",
                 rabbit_env:redact("RABBITMQ_DEFAULT_PASS", "any-value")),
    ?assertEqual("******", rabbit_env:redact("DEFAULT_PASS", "any-value")),
    ?assertEqual("******", rabbit_env:redact(default_pass, <<"any-value">>)),
    ?assertEqual(?FIXED_COOKIE_HASH,
                 rabbit_env:redact("RABBITMQ_ERLANG_COOKIE",
                                   ?FIXED_COOKIE_SECRET)),
    ?assertEqual(?FIXED_COOKIE_HASH,
                 rabbit_env:redact("ERLANG_COOKIE", ?FIXED_COOKIE_SECRET)),
    ?assertEqual(?FIXED_COOKIE_HASH,
                 rabbit_env:redact(erlang_cookie,
                                   list_to_atom(?FIXED_COOKIE_SECRET))),
    ?assertEqual("any-value", rabbit_env:redact("SECRET_COOKIE", "any-value")),
    ?assertEqual("any-value", rabbit_env:redact("HTTP_COOKIE", "any-value")).

%% An accepted trade-off: `redact/2` only masks the exact names in
%% `?REDACTED_VARS`, so a var that merely looks like a secret is
%% shown as-is.
check_redact_does_not_catch_unlisted_rabbitmq_secrets(_) ->
    Value = "any-value-" ++ random_string(),
    Vars = with_env_vars(
             [{"RABBITMQ_SOME_PASSWORD", Value}],
             fun() -> rabbit_env:get_used_env_vars() end),
    %% If it weren't used, it wouldn't appear at all; if it were
    %% redacted, its value wouldn't come back unchanged.
    ?assertEqual(Value, proplists:get_value("RABBITMQ_SOME_PASSWORD", Vars)).

%% Must not crash on a non-Latin-1 cookie.
check_redact_cookie_non_latin1(_) ->
    NonLatin1 = [26085, 26412],
    ?assertEqual(
       base64:encode_to_string(erlang:md5(unicode:characters_to_binary(NonLatin1))),
       rabbit_env:redact("RABBITMQ_ERLANG_COOKIE", NonLatin1)).

%% `os_env` is reachable without debug logging enabled.
check_get_used_env_vars_redacts_secrets(_) ->
    PassSecret = "pass-secret-" ++ random_string(),
    os:putenv("RABBITMQ_ERLANG_COOKIE", ?FIXED_COOKIE_SECRET),
    os:putenv("RABBITMQ_DEFAULT_PASS", PassSecret),
    try
        Vars = rabbit_env:get_used_env_vars(),
        ?assertEqual("******",
                     proplists:get_value("RABBITMQ_DEFAULT_PASS", Vars)),
        ?assertEqual(?FIXED_COOKIE_HASH,
                     proplists:get_value("RABBITMQ_ERLANG_COOKIE", Vars))
    after
        os:unsetenv("RABBITMQ_ERLANG_COOKIE"),
        os:unsetenv("RABBITMQ_DEFAULT_PASS")
    end.

check_variable(Variable, Key, ValueToSet, Comparison) ->
    os:putenv(Variable, ValueToSet),
    ?assertMatch(#{Key := Comparison}, rabbit_env:get_context()),

    os:unsetenv(Variable),
    Context = rabbit_env:get_context(),
    ?assertNotMatch(#{Key := Comparison}, Context),
    ?assertMatch(#{Key := _}, Context).

check_prefixed_variable("RABBITMQ_" ++ Variable = PrefixedVariable,
                        Key,
                        DefaultValue,
                        Value1ToSet, Comparison1,
                        Value2ToSet, Comparison2) ->
    os:putenv(Variable, Value1ToSet),
    os:unsetenv(PrefixedVariable),
    ?assertMatch(#{Key := Comparison1}, rabbit_env:get_context()),

    os:putenv(PrefixedVariable, Value2ToSet),
    ?assertMatch(#{Key := Comparison2}, rabbit_env:get_context()),

    os:unsetenv(Variable),
    os:unsetenv(PrefixedVariable),
    Context = rabbit_env:get_context(),
    case DefaultValue of
        '_' ->
            ?assertNotMatch(#{Key := Comparison1}, Context),
            ?assertNotMatch(#{Key := Comparison2}, Context),
            ?assertMatch(#{Key := _}, Context);
        _ ->
            ?assertMatch(#{Key := DefaultValue}, Context)
    end.

random_int()    -> rand:uniform(50000).
random_string() -> integer_to_list(random_int()).
random_atom()   -> list_to_atom(random_string()).

get_default_nodename() ->
    CTNode = node(),
    NodeS = re:replace(
              atom_to_list(CTNode),
              "^[^@]+@(.*)$",
              "rabbit@\\1",
              [{return, list}]),
    list_to_atom(NodeS).

check_parse_conf_env_file_output_win32(_) ->
    ?assertEqual(
       #{},
       rabbit_env:parse_conf_env_file_output_win32(
         [],
         #{}
        )),
    ?assertEqual(
       #{"UNQUOTED" => "a",
         "UNICODE" => [39, 43, 43, 32, 1550, 32, 39],
         "DOUBLE_QUOTED" => "c"},
       rabbit_env:parse_conf_env_file_output_win32(
         %% a relatively rarely used Unicode character
         ["++ ؎ ",
          "UNQUOTED=a",
          "UNICODE='++ ؎ '",
          "DOUBLE_QUOTED=\"c\""],
         #{}
        )).

check_parse_conf_env_file_output(_) ->
    ?assertEqual(
       #{},
       rabbit_env:parse_conf_env_file_output2(
         [],
         #{}
        )),
    ?assertEqual(
       #{"UNQUOTED" => "a",
         "UNICODE" => [43, 43, 32, 1550, 32],
         "SINGLE_QUOTED" => "b",
         "DOUBLE_QUOTED" => "c",
         "SINGLE_DOLLAR" => "d"},
       rabbit_env:parse_conf_env_file_output2(
         %% a relatively rarely used Unicode character
         ["++ ؎ ",
          "UNQUOTED=a",
          "UNICODE='++ ؎ '",
          "SINGLE_QUOTED='b'",
          "DOUBLE_QUOTED=\"c\"",
          "SINGLE_DOLLAR=$'d'"],
         #{}
        )),
    ?assertEqual(
       #{"DOUBLE_QUOTED" => "\\' \" \\v",
         "SINGLE_DOLLAR" => "' \" \\ \007 z z z z"},
       rabbit_env:parse_conf_env_file_output2(
         ["DOUBLE_QUOTED=\"\\' \\\" \\v\"",
          "SINGLE_DOLLAR=$'\\' \\\" \\\\ \\a \\172 \\x7a \\u007A \\U0000007a'"
         ],
         #{}
        )),
    ?assertEqual(
       #{"A" => "a",
         "B" => "b",
         "SINGLE_QUOTED_MULTI_LINE" => "\n'foobar'",
         "DOUBLE_QUOTED_MULTI_LINE" => "Line1\nLine2"},
       rabbit_env:parse_conf_env_file_output2(
         ["A=a",
          "SINGLE_QUOTED_MULTI_LINE='",
          "'\"'\"'foobar'\"'\"",
          "DOUBLE_QUOTED_MULTI_LINE=\"Line1",
          "Line\\",
          "2\"",
          "B=b"],
         #{}
        )),
    ?assertEqual(
       #{"shellHook" =>
         "\n"
         "function isShellInteractive {\n"
         "  # shell is interactive if $- contains 'i'\n"
         "  [[ $- == *i* ]]\n"
         "}\n"},
       rabbit_env:parse_conf_env_file_output2(
         ["shellHook='",
          "function isShellInteractive {",
          "  # shell is interactive if $- contains '\\''i'\\''",
          "  [[ $- == *i* ]]",
          "}",
          "'"],
         #{}
        )).

%% Only the log line is redacted; the parser still gets the real
%% values.
check_post_port_cmd_output_redacts_secrets(_) ->
    CookieSecret = "cookie-secret-" ++ random_string(),
    PassSecret = "pass-secret-" ++ random_string(),
    Output = string:join(
               ["RABBITMQ_ERLANG_COOKIE=" ++ CookieSecret,
                "RABBITMQ_DEFAULT_PASS=" ++ PassSecret,
                "RABBITMQ_DEFAULT_USER=guest"],
               "\n"),
    Context = #{os_type => os:type()},
    {Lines, LogLines} =
    capture_and_return(
      fun() -> rabbit_env:post_port_cmd_output(Context, Output, 0) end),
    ?assert(lists:member("RABBITMQ_ERLANG_COOKIE=" ++ CookieSecret, Lines)),
    ?assert(lists:member("RABBITMQ_DEFAULT_PASS=" ++ PassSecret, Lines)),
    ?assertNot(log_contains(LogLines, CookieSecret)),
    ?assertNot(log_contains(LogLines, PassSecret)),
    ?assert(log_contains(LogLines, "******")),
    ?assert(log_contains(LogLines, "RABBITMQ_DEFAULT_USER=guest")).

%% `sh -x` (see `do_load_conf_env_file/3`) traces `export VAR=value`
%% as `++ export VAR=value` and `++ VAR=value` before the real `set`
%% dump line; all three must be redacted, not just the last one.
check_post_port_cmd_output_redacts_traced_assignment(_) ->
    PassSecret = "pass-secret-" ++ random_string(),
    Output = string:join(
               ["++ export RABBITMQ_DEFAULT_PASS=" ++ PassSecret,
                "++ RABBITMQ_DEFAULT_PASS=" ++ PassSecret,
                "RABBITMQ_DEFAULT_PASS=" ++ PassSecret],
               "\n"),
    Context = #{os_type => os:type()},
    {_Lines, LogLines} =
    capture_and_return(
      fun() -> rabbit_env:post_port_cmd_output(Context, Output, 0) end),
    ?assertNot(log_contains(LogLines, PassSecret)).

%% Same trade-off as `redact/2`: only the exact names in
%% `?SH_MASKED_VARS` are masked, even though the `set` dump also
%% carries the shell child's inherited, non-RabbitMQ variables.
check_post_port_cmd_output_does_not_mask_unlisted_vars(_) ->
    Secret = "AKIA-secret-" ++ random_string(),
    Output = "AWS_SECRET_ACCESS_KEY=" ++ Secret,
    Context = #{os_type => os:type()},
    {_Lines, LogLines} =
    capture_and_return(
      fun() -> rabbit_env:post_port_cmd_output(Context, Output, 0) end),
    ?assert(log_contains(LogLines, Secret)).

%% Bare (non-`RABBITMQ_`-prefixed) forms are exact-listed too.
check_post_port_cmd_output_redacts_bare_secrets(_) ->
    PassSecret = "pass-secret-" ++ random_string(),
    CookieSecret = "cookie-secret-" ++ random_string(),
    Output = string:join(
               ["DEFAULT_PASS=" ++ PassSecret,
                "ERLANG_COOKIE=" ++ CookieSecret],
               "\n"),
    Context = #{os_type => os:type()},
    {_Lines, LogLines} =
    capture_and_return(
      fun() -> rabbit_env:post_port_cmd_output(Context, Output, 0) end),
    ?assertNot(log_contains(LogLines, PassSecret)),
    ?assertNot(log_contains(LogLines, CookieSecret)).

%% Every sensitive-looking `?USED_ENV_VARS` entry must be in
%% `?REDACTED_VARS`, so adding a future secret-bearing var without
%% also redacting it doesn't go unnoticed.
check_used_env_vars_have_no_unredacted_secrets(_) ->
    LooksSensitive =
    fun(Var) ->
            Lower = string:lowercase(Var),
            lists:any(fun(Part) -> string:find(Lower, Part) =/= nomatch end,
                      ["pass", "secret", "token", "cookie"])
    end,
    IsRedacted =
    fun(Var) ->
            BareForm = case Var of
                           "RABBITMQ_" ++ Rest -> Rest;
                           _ -> Var
                       end,
            %% Both forms are reachable via `var_is_used/1`'s
            %% bare-form fallback, so both must be redacted.
            rabbit_env:redact(Var, "x") =/= "x" andalso
            rabbit_env:redact(BareForm, "x") =/= "x"
    end,
    Unredacted = [Var || Var <- rabbit_env:used_env_vars(),
                          LooksSensitive(Var),
                          not IsRedacted(Var)],
    ?assertEqual([], Unredacted).

%% Same invariant as `check_used_env_vars_have_no_unredacted_secrets`,
%% but for `Context` map keys.
check_context_keys_have_no_unredacted_secrets(_) ->
    LooksSensitive =
    fun(Key) ->
            Lower = string:lowercase(atom_to_list(Key)),
            lists:any(fun(Part) -> string:find(Lower, Part) =/= nomatch end,
                      ["pass", "secret", "token", "cookie"])
    end,
    Context = rabbit_env:get_context(),
    Unredacted = [Key || Key <- maps:keys(Context),
                          LooksSensitive(Key),
                          rabbit_env:redact(Key, "x") =:= "x"],
    ?assertEqual([], Unredacted).

%% Can't redact by name; must not log content.
check_parse_conf_env_file_output_unparseable_line_is_not_logged(_) ->
    SecretFragment = "pass-secret-" ++ random_string(),
    LogLines = capture_debug_log(
                 fun() ->
                         rabbit_env:parse_conf_env_file_output2(
                           [SecretFragment], #{})
                 end),
    ?assertNot(log_contains(LogLines, SecretFragment)),
    %% Not vacuous: the warning was actually logged, just without
    %% the line's content.
    ?assert(log_contains(LogLines, "Failed to parse")).

check_parse_conf_env_file_output_win32_unparseable_line_is_not_logged(_) ->
    SecretFragment = "pass-secret-" ++ random_string(),
    LogLines = capture_debug_log(
                 fun() ->
                         rabbit_env:parse_conf_env_file_output_win32(
                           [SecretFragment], #{})
                 end),
    ?assertNot(log_contains(LogLines, SecretFragment)),
    ?assert(log_contains(LogLines, "Failed to parse")).

%% Decoding errors on secret-bearing input must not log content.
check_unicode_characters_to_list_error_is_not_logged(_) ->
    SecretFragment = "pass-secret-" ++ random_string(),
    Input = <<(list_to_binary("RABBITMQ_DEFAULT_PASS=" ++ SecretFragment))/binary,
              255>>,
    LogLines = capture_debug_log(
                 fun() -> rabbit_env:unicode_characters_to_list(Input) end),
    ?assertNot(log_contains(LogLines, SecretFragment)),
    ?assert(log_contains(LogLines, "error converting")).

%% Like `capture_debug_log/1`, but also returns `Fun`'s return value.
capture_and_return(Fun) ->
    RetRef = make_ref(),
    Lines = capture_debug_log(fun() -> self() ! {RetRef, Fun()} end),
    receive
        {RetRef, Ret} -> {Ret, Lines}
    after 0 ->
        error(no_return_value)
    end.
