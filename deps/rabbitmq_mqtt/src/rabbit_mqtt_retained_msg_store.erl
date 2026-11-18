%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_retained_msg_store).

-include("rabbit_mqtt.hrl").
-include("rabbit_mqtt_packet.hrl").
-include_lib("kernel/include/logger.hrl").
-export([start/1, status/0, wildcard_replay/0, init_wildcard_replay_support/0,
         reset_wildcard_replay/0,
         lookup/2, stored_size/2, match/4,
         purge/1, info/1, terminate/1]).
-export([expires_internally/1]).
-export([store_batch/2, handle_event/2]).
-export([expire/2, expired/1]).
-export([delete_vhost/1, metrics_reader/1, store_metrics/0, read_handle/1]).
-export_type([state/0, expire/0, store_info/0, cursor/0, continuation/0, match_result/0, match_options/0]).
-export_type([write/0, write_result/0, write_completion/0, metrics_reader/0, store_metric/0]).

-define(STATE, ?MODULE).
%% Caches whether the configured backend exports `match/4` for wildcard subscriptions.
-define(WILDCARD_REPLAY_SUPPORTED_KEY, {?MODULE, wildcard_replay_supported}).
-record(?STATE, {store_mod :: module(),
                 store_state :: term(),
                 expires_internally :: boolean(),
                 matches :: boolean()}).
-opaque state() :: #?STATE{}.

-type store_info() :: #{count := non_neg_integer(),
                        size_bytes := non_neg_integer()}.

-type metrics_reader() :: {module(), atom(), [term()]}.

-type store_metric() :: {Name :: atom(), gauge | counter, Help :: string(),
                         [{Labels :: [{atom(), binary() | atom()}], number()}]}.

-type match_options() :: #{limit := pos_integer()}.

-opaque cursor() :: {backend, term()}.
-type continuation() :: start | done | cursor().
-type match_result() :: {ok, [{topic(), mqtt_msg() | mqtt_msg_v0()}],
                        done | {continue, term()}} | {error, term()}.

-type expire() :: #{topic() :=
                    {InsertionTimestamp :: integer(),
                     MessageExpiryInterval :: pos_integer()}}.

-type write() :: #{ref := reference(), topic := topic(),
                   message := mqtt_msg() | undefined, confirm := boolean()}.
-type write_result() :: ok | {error, term()} | {uncertain, term()}.
-type write_completion() :: {reference(), write_result()}.

-callback new(Directory :: file:name_all(), rabbit_types:vhost()) ->
    State :: any().

%% Recovery must fence unfinished writes before accepting writes from the replacement instance.
-callback recover(Directory :: file:name_all(), rabbit_types:vhost()) ->
    {ok, State :: any(), expire()} |
    {error, uninitialized}.

-callback lookup(topic(), State :: any()) ->
    mqtt_msg() | mqtt_msg_v0() | undefined | {error, term()}.

%% The size `mc_mqtt:size/1` gives for the message stored under the topic, without reading it.
%% Quota checks use `lookup/2` instead when this is absent.
-callback stored_size(topic(), State :: any()) ->
    non_neg_integer() | undefined | {error, term()}.

%% A store that exports this callback replays retained messages for wildcard filters.
%% Without it, a filter is looked up as a topic name.
%% Traversal is live: concurrent updates may be observed or missed.
%% A page contains at most `limit` entries; continuations belong to this filter.
%% Without concurrent updates, traversal returns each match once and reaches `done`.
%% A continuation is a discardable value and must not keep any backend resource alive.
-callback match(topic_filter(), match_options(),
                start | {continue, term()}, State :: any()) -> match_result().

%% Handles and cursors must be process-independent and safe to discard.
%% Page resources must be released on return or worker death. This must not block.
-callback read_handle(State :: any()) -> {ok, ReadState :: any()}.

%% Report applied entries, including writes awaiting completion, without pending reservations.
%% `size_bytes` reports storage usage; the retainer estimates growth with `mc_mqtt:size/1`.
%% Avoid scans; locally applied usage makes distributed quotas best-effort.
-callback info(State :: any()) ->
    store_info() | {error, term()}.

%% Remove all retained messages, including expired messages and topics starting with `$`.
-callback purge(State :: any()) -> ok | {error, term()}.

%% Called on one node after a vhost is deleted. Stores that keep
%% messages outside of the vhost's local files remove them here.
-callback delete_vhost(rabbit_types:vhost()) -> ok | {error, term()}.

-callback terminate(State :: any()) ->
    ok.

%% The reader runs in the collector and must capture only stable store identifiers.
-callback metrics_reader(State :: any()) -> metrics_reader().

%% Node-local metrics of the store itself, not specific to a virtual host.
%% Called outside the retainer on every scrape, so it must not call a replica.
-callback store_metrics() -> [store_metric()].

%% Called outside the retainer for store-wide diagnostics, without per-vhost state.
%% Without this callback, diagnostics report only the configured module.
-callback status() -> [[{binary(), term()}]] | {error, term()}.

%% Stores that expire messages themselves must not use node-local expiry timers.
-callback expires_internally() -> boolean().

%% Return one result per write, or `pending` followed by a completion event.
%% Confirmed success means the update has been durably stored; `uncertain` keeps topic and quota reservations.
%% A store that cannot accept a write yet, for instance during a leader election, keeps it
%% `pending` and submits it again itself. Reads wait for pending writes, so the store fails
%% such a write after a few seconds rather than at the retainer's 30 second deadline.
%%
%% Each instance has at most one unfinished write per topic.
%% A terminal result must not allow a later application.
%% The backend orders writes from different retainer processes.
-callback store_batch([write()], State :: any()) ->
    {State :: any(), [{reference(), pending | write_result()}]}.

%% Receives backend messages, including monitor and timer notifications.
%%
%% Complete uncertain writes later without confirming them again.
%% Send `{mqtt_retained_store, [write_completion()]}` or return completions here.
%% Return `{stop, Reason}` if a restart loses pending notifications.
-callback handle_event(term(), State :: any()) ->
    unhandled | {stop, term()} | {State :: any(), [write_completion()]}.

-optional_callbacks([read_handle/1, store_metrics/0, delete_vhost/1, status/0, match/4,
                     expires_internally/0,
                     handle_event/2, stored_size/2]).

-spec init_wildcard_replay_support() -> ok.
init_wildcard_replay_support() ->
    Supported = case configured_store() of
                    {ok, Mod} -> erlang:function_exported(Mod, match, 4);
                    _ -> false
                end,
    persistent_term:put(?WILDCARD_REPLAY_SUPPORTED_KEY, Supported).

-spec wildcard_replay() -> boolean().
wildcard_replay() ->
    case persistent_term:get(?WILDCARD_REPLAY_SUPPORTED_KEY, undefined) of
        undefined ->
            ok = init_wildcard_replay_support(),
            persistent_term:get(?WILDCARD_REPLAY_SUPPORTED_KEY, false);
        Supported -> Supported
    end.

-spec reset_wildcard_replay() -> ok.
reset_wildcard_replay() ->
    _ = persistent_term:erase(?WILDCARD_REPLAY_SUPPORTED_KEY),
    ok.

configured_store() ->
    case application:get_env(?APP_NAME, retained_message_store) of
        {ok, Mod} ->
            case code:ensure_loaded(Mod) of
                {module, Mod} -> {ok, Mod};
                {error, Reason} -> {error, {cannot_load_retained_message_store, Mod, Reason}}
            end;
        undefined -> undefined
    end.

-spec status() -> [[{binary(), term()}]] | {error, term()}.
status() ->
    case configured_store() of
        {ok, Mod} -> status(Mod);
        undefined -> {error, <<"MQTT retained message store is not configured">>};
        {error, _} = Error -> Error
    end.

status(Mod) ->
    case erlang:function_exported(Mod, status, 0) of
        true ->
            case Mod:status() of
                {error, _} = Error -> Error;
                [] -> [[{<<"Store Module">>, Mod}]];
                Rows -> [[{<<"Store Module">>, Mod} | Row] || Row <- Rows]
            end;
        false -> [[{<<"Store Module">>, Mod}]]
    end.

-spec start(rabbit_types:vhost()) -> {state(), expire()}.
start(VHost) ->
    {ok, Mod} = application:get_env(?APP_NAME, retained_message_store),
    {module, Mod} = code:ensure_loaded(Mod),
    case erlang:function_exported(Mod, store_batch, 2) of
        true -> ok;
        false -> error({missing_callback, {Mod, store_batch, 2}})
    end,
    Dir = rabbit:data_dir(),
    ?LOG_INFO("Starting MQTT retained message store ~s for vhost '~ts'",
              [Mod, VHost]),
    {S, Expire} = case Mod:recover(Dir, VHost) of
                      {ok, StoreState, Expire0} ->
                          ?LOG_INFO("Recovered MQTT retained message store ~s for vhost '~ts'",
                                    [Mod, VHost]),
                          {StoreState, Expire0};
                      {error, uninitialized} ->
                          StoreState = Mod:new(Dir, VHost),
                          ?LOG_INFO("Initialized MQTT retained message store ~s for vhost '~ts'",
                                    [Mod, VHost]),
                          {StoreState, #{}}
                  end,
    ExpiresInternally = backend_expires(Mod),
    Timers = case ExpiresInternally of
                 true -> #{};
                 false -> Expire
             end,
    {#?STATE{store_mod = Mod,
             store_state = S,
             expires_internally = ExpiresInternally,
             matches = erlang:function_exported(Mod, match, 4)}, Timers}.

backend_expires(Mod) ->
    erlang:function_exported(Mod, expires_internally, 0) andalso
        Mod:expires_internally().

-spec expires_internally(state()) -> boolean().
expires_internally(#?STATE{expires_internally = Expires}) ->
    Expires.

-spec store_batch([write()], state()) -> {state(), [{reference(), pending | write_result()}]}.
store_batch(Writes, State = #?STATE{store_mod = Mod, store_state = StoreState}) ->
    {NewStoreState, Results} = Mod:store_batch(Writes, StoreState),
    {State#?STATE{store_state = NewStoreState}, Results}.

-spec handle_event(term(), state()) -> unhandled | {stop, term()} | {state(), [write_completion()]}.
handle_event(Event, State = #?STATE{store_mod = Mod, store_state = StoreState}) ->
    case erlang:function_exported(Mod, handle_event, 2) of
        true ->
            case Mod:handle_event(Event, StoreState) of
                unhandled -> unhandled;
                {stop, _} = Stop -> Stop;
                {NewStoreState, Results} -> {State#?STATE{store_state = NewStoreState}, Results}
            end;
        false -> unhandled
    end.

-spec lookup(topic(), state()) ->
    mqtt_msg() | undefined | {error, term()}.
lookup(Topic, #?STATE{store_mod = Mod,
                      store_state = StoreState}) ->
    convert_if_v0(Mod:lookup(Topic, StoreState)).

convert_if_v0(OldMsg) when is_record(OldMsg, mqtt_msg, 7) ->
    convert_mqtt_msg(OldMsg);
convert_if_v0(Other) ->
    Other.

-spec stored_size(topic(), state()) -> non_neg_integer() | undefined | {error, term()}.
stored_size(Topic, State = #?STATE{store_mod = Mod, store_state = StoreState}) ->
    case erlang:function_exported(Mod, stored_size, 2) of
        true ->
            case Mod:stored_size(Topic, StoreState) of
                Size when is_integer(Size), Size >= 0 -> Size;
                undefined -> undefined;
                {error, _} = Error -> Error;
                Other -> {error, {invalid_stored_size, Other}}
            end;
        false ->
            case lookup(Topic, State) of
                #mqtt_msg{} = Msg ->
                    {MetadataSize, PayloadSize} = mc_mqtt:size(Msg),
                    MetadataSize + PayloadSize;
                Other -> Other
            end
    end.

convert_matches(Msgs) ->
    [{Topic, Msg} || {Topic, Msg0} <- Msgs,
                     Msg <- [convert_if_v0(Msg0)],
                     not expired(Msg)].

-spec match(topic_filter(), match_options(), continuation(), state()) ->
    {ok, [{topic(), mqtt_msg()}], done | cursor()} | {error, term()}.
match(Filter, Options = #{limit := Limit}, Cursor, State) when is_integer(Limit), Limit > 0 ->
    try match_page(Filter, Options, Cursor, State)
    catch Class:Reason -> {error, {Class, Reason}}
    end.

match_page(_Filter, _Options, done, _State) ->
    {ok, [], done};
match_page(Filter, Options, start, State = #?STATE{matches = true}) ->
    backend_page(Filter, Options, start, State);
match_page(Filter, _Options, start, State) ->
    case lookup(Filter, State) of
        undefined -> {ok, [], done};
        {error, _} = Error -> Error;
        Msg -> {ok, convert_matches([{Filter, Msg}]), done}
    end;
match_page(Filter, Options, {backend, Cursor}, State) ->
    backend_page(Filter, Options, Cursor, State).

backend_page(Filter, Options = #{limit := Limit}, Cursor,
             #?STATE{store_mod = Mod, store_state = StoreState}) ->
    case Mod:match(Filter, Options, Cursor, StoreState) of
        {ok, Msgs, Next} when is_list(Msgs), length(Msgs) =< Limit ->
            Continuation = case Next of
                               done -> done;
                               {continue, _} -> {backend, Next}
                           end,
            {ok, convert_matches(Msgs), Continuation};
        {error, _} = Error -> Error;
        _ -> {error, invalid_match_page}
    end.

-spec expired(mqtt_msg()) -> boolean().
expired(#mqtt_msg{props = #{'Message-Expiry-Interval' := Interval}, timestamp = Timestamp})
  when is_integer(Interval), is_integer(Timestamp) ->
    os:system_time(second) - Timestamp >= Interval;
expired(_) ->
    false.

-spec purge(state()) -> ok | {error, term()}.
purge(#?STATE{store_mod = Mod, store_state = StoreState}) ->
    try Mod:purge(StoreState)
    catch Class:Reason -> {error, {Class, Reason}}
    end.

-spec info(state()) -> store_info() | {error, term()}.
info(#?STATE{store_mod = Mod,
             store_state = StoreState}) ->
    Mod:info(StoreState).

-spec delete_vhost(rabbit_types:vhost()) -> ok | {error, term()}.
delete_vhost(VHost) ->
    case configured_store() of
        {ok, Mod} ->
            case erlang:function_exported(Mod, delete_vhost, 1) of
                true -> Mod:delete_vhost(VHost);
                false -> ok
            end;
        undefined -> ok;
        {error, _} = Error -> Error
    end.

-spec terminate(state()) -> ok.
terminate(#?STATE{store_mod = Mod,
                  store_state = StoreState}) ->
    ok = Mod:terminate(StoreState).

-spec expire(ets | dets, ets:tid() | dets:tab_name()) -> expire().
expire(Mod, Tab) ->
    Now = os:system_time(second),
    Mod:foldl(
      fun(#retained_message{topic = Topic,
                            mqtt_msg = #mqtt_msg{props = #{'Message-Expiry-Interval' := Expiry},
                                                 timestamp = Timestamp}}, Acc)
            when is_integer(Expiry) andalso
                 is_integer(Timestamp) ->
              if Now - Timestamp >= Expiry ->
                     Mod:delete(Tab, Topic),
                     Acc;
                 true ->
                     maps:put(Topic, {Timestamp, Expiry}, Acc)
              end;
         (_, Acc) ->
              Acc
      end, #{}, Tab).

%% Retained messages written in 3.12 (or earlier) are converted when read in 3.13 (or later).
-spec convert_mqtt_msg(mqtt_msg_v0()) -> mqtt_msg().
convert_mqtt_msg({mqtt_msg, Retain, Qos, Topic, Dup, PacketId, Payload}) ->
    #mqtt_msg{retain = Retain,
              qos = Qos,
              topic = Topic,
              dup = Dup,
              packet_id = PacketId,
              payload = Payload,
              props = #{}}.

-spec metrics_reader(state()) -> metrics_reader().
metrics_reader(#?STATE{store_mod = Mod, store_state = State}) ->
    Mod:metrics_reader(State).

-spec read_handle(state()) -> {ok, state()} | {error, term()}.
read_handle(State) ->
    try make_read_handle(State)
    catch Class:Reason -> {error, {Class, Reason}}
    end.

make_read_handle(State = #?STATE{store_mod = Mod, store_state = Store}) ->
    case erlang:function_exported(Mod, read_handle, 1) of
        false -> {ok, State};
        true ->
            {ok, Handle} = Mod:read_handle(Store),
            {ok, State#?STATE{store_state = Handle}}
    end.

-spec store_metrics() -> [store_metric()].
store_metrics() ->
    case configured_store() of
        {ok, Mod} ->
            case erlang:function_exported(Mod, store_metrics, 0) of
                true -> Mod:store_metrics();
                false -> []
            end;
        _ -> []
    end.
