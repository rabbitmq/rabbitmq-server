%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_mqtt_retained_metrics).

-export([init/0, init_vhost/1, delete_vhost/1, store/3, write_deltas/2,
         increment/4, observe/3, snapshot/0, buckets/0]).

-define(TABLE, ?MODULE).

-spec init() -> ok.
init() ->
    _ = case ets:whereis(?TABLE) of
        undefined -> ets:new(?TABLE, [named_table, public, {read_concurrency, true},
                                      {write_concurrency, true}]);
        _ -> ok
    end,
    ok.

-spec init_vhost(binary()) -> ok.
init_vhost(VHost) ->
    try ets:member(?TABLE, {vhost, VHost}) of
        true -> ok;
        false -> create_vhost(VHost)
    catch error:badarg -> ok
    end.

create_vhost(VHost) ->
    Rows = [{{vhost, VHost}} |
            [{{counter, VHost, Name, Label}, 0} ||
                {Name, Labels} <- counters(), Label <- Labels] ++
            [histogram_row(VHost, replay_duration_seconds)]],
    try
        ets:insert_new(?TABLE, Rows),
        ok
    catch error:badarg -> ok
    end.

-spec delete_vhost(binary()) -> ok.
delete_vhost(VHost) ->
    Keys = [{vhost, VHost}, {store, VHost}] ++
           [{counter, VHost, Name, Label} || {Name, Labels} <- counters(), Label <- Labels] ++
           [{histogram, VHost, replay_duration_seconds}],
    try
        lists:foreach(fun(Key) -> ets:delete(?TABLE, Key) end, Keys ++ write_keys(VHost)),
        ok
    catch error:badarg -> ok
    end.

-spec store(binary(), rabbit_mqtt_retained_msg_store:metrics_reader() | undefined, map()) -> ok.
store(VHost, Reader, Limits) ->
    init_vhost(VHost),
    try
        lists:foreach(fun(Key) -> ets:delete(?TABLE, Key) end, write_keys(VHost)),
        ets:insert(?TABLE, [{{store, VHost}, self(), Reader, Limits},
                           {{writes, VHost, self()}, 0, 0, 0}]),
        ok
    catch error:badarg -> ok
    end.

write_keys(VHost) ->
    case ets:lookup(?TABLE, {store, VHost}) of
        [{_, Pid, _, _}] -> [{writes, VHost, Pid}];
        [] -> []
    end.

counters() ->
    [{replays_total, [completed, limited, cancelled, error]},
     {writes_total, [ok, quota_exceeded, overloaded, timeout, error, superseded]},
     {replay_messages_total, [none]}].

%% Changes to the number of pending writes in each state, accumulated by the caller.
-spec write_deltas(binary(), #{atom() => integer()}) -> ok.
write_deltas(VHost, Deltas) ->
    case [{write_position(S), N} || S := N <- Deltas, N =/= 0] of
        [] -> ok;
        Updates -> update({writes, VHost, self()}, Updates)
    end.

write_position(waiting) -> 2;
write_position(submitted) -> 3;
write_position(uncertain) -> 4.

-spec increment(binary(), atom(), atom(), non_neg_integer()) -> ok.
increment(_VHost, _Name, _Label, 0) -> ok;
increment(VHost, Name, Label, N) -> update({counter, VHost, Name, Label}, {2, N}).

%% Store disjoint buckets; construct cumulative buckets only when scraping.
-spec observe(binary(), atom(), integer() | undefined) -> ok.
observe(VHost, Name, Started) when is_integer(Started) ->
    Micros = max(0, erlang:monotonic_time(microsecond) - Started),
    Position = bucket_position(Micros, buckets(), 4),
    update({histogram, VHost, Name}, [{2, 1}, {3, Micros}, {Position, 1}]);
observe(_VHost, _Name, undefined) -> ok.

-spec buckets() -> [pos_integer()].
buckets() -> [1000, 10000, 100000, 500000, 1000000, 2500000, 5000000, 10000000, 30000000].

bucket_position(N, [B | _], Pos) when N =< B -> Pos;
bucket_position(N, [_ | Rest], Pos) -> bucket_position(N, Rest, Pos + 1);
bucket_position(_, [], Pos) -> Pos.

histogram_row(VHost, Name) ->
    list_to_tuple([{histogram, VHost, Name} | lists:duplicate(length(buckets()) + 3, 0)]).

update(Key, Updates) ->
    try ets:update_counter(?TABLE, Key, Updates) of _ -> ok
    catch error:badarg -> ok
    end.

-spec snapshot() -> [tuple()].
snapshot() ->
    try ets:tab2list(?TABLE) catch error:badarg -> [] end.
