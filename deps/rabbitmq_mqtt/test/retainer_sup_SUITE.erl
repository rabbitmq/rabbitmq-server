%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(retainer_sup_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").

all() ->
    [concurrent_starts_return_one_retainer,
     retainers_start_at_boot,
     starts_are_refused_while_a_vhost_is_deleted].

suite() -> [{timetrap, {seconds, 30}}].

init_per_testcase(_, Config) ->
    ok = meck:new(rabbit_vhost, [no_link]),
    ok = meck:expect(rabbit_vhost, list_names, 0, []),
    ok = meck:new(rabbit_mqtt_retainer, [passthrough, no_link]),
    ok = meck:expect(rabbit_mqtt_retainer, start_link,
                     fun(VHost) -> start_retainer(VHost) end),
    Config.

end_per_testcase(_, _) ->
    meck:unload(rabbit_mqtt_retainer),
    meck:unload(rabbit_vhost).

concurrent_starts_return_one_retainer(_) ->
    VHost = <<"concurrent-retainer-starts">>,
    with_supervisor(fun() ->
        [Retainer] = lists:usort(await_callers(start_callers(VHost))),
        ?assert(is_pid(Retainer)),
        ?assertEqual(Retainer, rabbit_mqtt_retainer:whereis(VHost)),
        ?assertEqual(1, meck:num_calls(rabbit_mqtt_retainer, start_link, [VHost]))
    end).

retainers_start_at_boot(_) ->
    VHost = <<"boot-start">>,
    ok = meck:expect(rabbit_vhost, list_names, 0, [VHost]),
    with_supervisor(fun() ->
        Retainer = rabbit_mqtt_retainer:whereis(VHost),
        ?assert(is_pid(Retainer)),
        ?assertEqual([{VHost, Retainer, worker, [rabbit_mqtt_retainer]}],
                     supervisor:which_children(rabbit_mqtt_retainer_sup))
    end).

starts_are_refused_while_a_vhost_is_deleted(_) ->
    VHost = <<"deleted-vhost">>,
    with_supervisor(fun() ->
        ?assert(is_pid(rabbit_mqtt_retainer_sup:start_child_for_vhost(VHost))),
        ok = supervisor:terminate_child(rabbit_mqtt_retainer_sup, VHost),
        ?assertEqual({error, vhost_being_deleted}, rabbit_mqtt_retainer_sup:start_child_for_vhost(VHost)),
        ?assertEqual(1, meck:num_calls(rabbit_mqtt_retainer, start_link, [VHost])),
        ok = supervisor:delete_child(rabbit_mqtt_retainer_sup, VHost),
        ?assert(is_pid(rabbit_mqtt_retainer_sup:start_child_for_vhost(VHost)))
    end).

with_supervisor(Fun) ->
    {ok, Sup} = rabbit_mqtt_retainer_sup:start_link(),
    unlink(Sup),
    try Fun()
    after gen_server:stop(Sup)
    end.

start_retainer(VHost) ->
    Pid = spawn_link(fun() -> receive stop -> ok end end),
    true = register(rabbit_mqtt_util:vhost_name_to_table_name(VHost), Pid),
    {ok, Pid}.

start_callers(VHost) ->
    Parent = self(),
    [spawn_monitor(fun() ->
        Result = rabbit_mqtt_retainer_sup:start_child_for_vhost(VHost),
        Parent ! {self(), Result}
    end) || _ <- lists:seq(1, 100)].

await_callers(Workers) ->
    [begin
        Result = receive
                     {Pid, Reply} -> Reply;
                     {'DOWN', Monitor, process, Pid, Reason} -> ct:fail({caller_failed, Reason})
                 after 10000 -> ct:fail(caller_not_finished)
                 end,
        receive
            {'DOWN', Monitor, process, Pid, normal} -> ok;
            {'DOWN', Monitor, process, Pid, Reason1} -> ct:fail({caller_failed, Reason1})
        after 10000 -> ct:fail(caller_not_stopped)
        end,
        Result
    end || {Pid, Monitor} <- Workers].
