%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(config_schema_SUITE).

-include_lib("eunit/include/eunit.hrl").

-compile(export_all).

all() ->
    [
        run_snippets,
        {group, validation}
    ].

groups() ->
    [
        {validation, [parallel], [
            information_unit_validation,
            stream_default_retention_validation
        ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:run_setup_steps(Config),
    rabbit_ct_config_schema:init_schemas(rabbit, Config1).


end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

run_snippets(Config) ->
    rabbit_ct_config_schema:run_snippets(Config).

information_unit_validation(_Config) ->
    Schema = cuttlefish_schema:files(
               [filename:join(code:priv_dir(rabbit), "schema/rabbit.schema")]),
    Keys = [["disk_free_limit", "absolute"],
            ["vm_memory_high_watermark", "absolute"],
            ["total_memory_available_override_value"]],
    [?assertNotMatch({error, _, _},
                     cuttlefish_generator:map(Schema, [{Key, Value}]),
                     {Key, Value})
     || Key <- Keys, Value <- ["512KiB", "2t", "2Ti", "1pi", " 2GB"]],
    [?assertMatch({error, validation, _},
                  cuttlefish_generator:map(Schema, [{Key, Value}]),
                  {Key, Value})
     || Key <- Keys, Value <- ["10xkb", "10bytes", "abc", "1.5GB", "-1GB", "-1", "10ГБ"]],
    StreamKeys = [["stream", "read_ahead"], ["stream", "read_ahead_limit"]],
    [?assertNotMatch({error, _, _},
                     cuttlefish_generator:map(Schema, [{Key, Value}]),
                     {Key, Value})
     || Key <- StreamKeys, Value <- ["512KiB", "64kb", "4096"]],
    [?assertMatch({error, validation, _},
                  cuttlefish_generator:map(Schema, [{Key, Value}]),
                  {Key, Value})
     || Key <- StreamKeys, Value <- ["10xkb", "1.5MB", "-1", "abc"]],
    [?assertNotMatch({error, _, _},
                     cuttlefish_generator:map(Schema, [{["stream", "read_ahead"], Value}]),
                     Value)
     || Value <- ["true", "false", "0"]],
    ?assertMatch({error, validation, _},
                 cuttlefish_generator:map(Schema, [{["stream", "read_ahead"], "on"}])),
    ?assertMatch({error, validation, _},
                 cuttlefish_generator:map(Schema, [{["disk_free_limit", "relative"], -1.0}])),
    ?assertNotMatch({error, _, _},
                    cuttlefish_generator:map(Schema, [{["disk_free_limit", "relative"], 1.5}])).

stream_default_retention_validation(_Config) ->
    Schema = cuttlefish_schema:files(
               [filename:join(code:priv_dir(rabbit), "schema/rabbit.schema")]),
    MaxAge = ["stream", "default_retention", "max_age"],
    MaxBytes = ["stream", "default_retention", "max_length_bytes"],
    [?assertMatch({error, validation, _},
                  cuttlefish_generator:map(Schema, [{MaxAge, Value}]),
                  Value)
     || Value <- ["0D", "7", "7d", "-1h", "1.5h", "abc"]],
    [?assertMatch({error, validation, _},
                  cuttlefish_generator:map(Schema, [{MaxBytes, Value}]),
                  Value)
     || Value <- ["10xkb", "1.5GB", "-1", "abc", "0", "0GB"]].
