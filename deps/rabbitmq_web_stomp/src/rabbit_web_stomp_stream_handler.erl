%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_web_stomp_stream_handler).

-behavior(cowboy_stream).

-export([init/3]).
-export([data/4]).
-export([info/3]).
-export([terminate/3]).
-export([early_error/5]).
-export([sync/3]).

-define(SYNC_BYTES, 1_000_000).

-record(state, {next,
                relay :: pid() | undefined,
                timer :: reference() | undefined,
                sync_pending = false :: boolean()}).

init(StreamID, Req, Opts) ->
    {Commands, Next} = cowboy_stream:init(StreamID, Req, Opts),
    {Commands, #state{next = Next}}.

data(StreamID, IsFin, Data, State = #state{next = Next0}) ->
    {Commands, Next} = cowboy_stream:data(StreamID, IsFin, Data, Next0),
    {Commands, State#state{next = Next}}.

info(StreamID, {switch_protocol, Headers, _, InitialState}, State) ->
    do_info(StreamID, {switch_protocol, inject_response_headers(Headers), rabbit_web_stomp_handler, InitialState},
            init_relay(StreamID, relay_pid(InitialState), State));
info(_StreamID, {alarm, stream_buffer_full, on}, State = #state{relay = Pid, timer = undefined}) when is_pid(Pid) ->
    Timeout = application:get_env(rabbitmq_web_stomp, stream_buffer_full_timeout, 30_000),
    {[], State#state{timer = erlang:send_after(Timeout, Pid, send_buffer_limit_reached)}};
info(_StreamID, {alarm, stream_buffer_full, off}, State = #state{relay = Pid, timer = TRef, sync_pending = Pending}) when is_reference(TRef) ->
    _ = erlang:cancel_timer(TRef),
    _ = case Pending of
            true -> Pid ! stream_buffer_synced;
            false -> ok
        end,
    {[], State#state{timer = undefined, sync_pending = false}};
info(_StreamID, stream_buffer_sync, State = #state{relay = Pid, timer = undefined}) when is_pid(Pid) ->
    Pid ! stream_buffer_synced,
    {[], State};
info(_StreamID, stream_buffer_sync, State = #state{relay = Pid}) when is_pid(Pid) ->
    Pid ! stream_buffer_full,
    {[], State#state{sync_pending = true}};
info(_StreamID, stream_buffer_sync, State) ->
    {[], State};
info(_StreamID, {alarm, connection_buffer_full, on}, State = #state{relay = Pid}) when is_pid(Pid) ->
    Pid ! send_buffer_limit_reached,
    {[], State};
info(_StreamID, {alarm, connection_buffer_full, on}, State) ->
    {[reset_command()], State};
%% Erlang delivers the relay's messages before its exit signal, so the stream can be reset.
info(_StreamID, {'EXIT', Pid, _}, State = #state{relay = Pid, timer = TRef}) when is_reference(TRef) ->
    _ = erlang:cancel_timer(TRef),
    {[reset_command()], State#state{relay = undefined, timer = undefined}};
info(StreamID, Info = {'EXIT', Pid, _}, State = #state{relay = Pid}) ->
    do_info(StreamID, Info, State#state{relay = undefined});
info(StreamID, Info, State) ->
    do_info(StreamID, Info, State).

do_info(StreamID, Info, State = #state{next = Next0}) ->
    {Commands, Next} = cowboy_stream:info(StreamID, Info, Next0),
    {Commands, State#state{next = Next}}.

terminate(StreamID, Reason, #state{next = Next}) ->
    cowboy_stream:terminate(StreamID, Reason, Next).

early_error(StreamID, Reason, PartialReq, Resp, Opts) ->
    cowboy_stream:early_error(StreamID, Reason, PartialReq, Resp, Opts).

%% Called by the relay before it sends `Data`. Relayed data bypasses the stream
%% handlers, so the relay periodically waits for the connection process to
%% catch up, and while the stream buffer is full.
sync(_Data, undefined, _Active) ->
    {ok, undefined};
sync(Data, {Stream = {ConnPid, _}, Bytes0}, Active) ->
    case Bytes0 + iolist_size(Data) of
        Bytes when Bytes < ?SYNC_BYTES ->
            {ok, {Stream, Bytes}};
        _ ->
            ConnPid ! {Stream, stream_buffer_sync},
            await_sync(Data, Stream, Active)
    end.

%% While waiting, the relay stops reading, as `cowboy_websocket` does for
%% `{active, false}`, since Cowboy keeps forwarding data to the relay otherwise.
await_sync(Data, Stream = {ConnPid, _}, Active) ->
    receive
        stream_buffer_full ->
            ok = relay_command(Stream, passive, Active),
            Result = await_sync(Data, Stream, false),
            ok = relay_command(Stream, active, Active),
            Result;
        stream_buffer_synced ->
            {ok, {Stream, iolist_size(Data)}};
        send_buffer_limit_reached ->
            send_buffer_limit_reached;
        Exit = {'EXIT', ConnPid, _} ->
            Exit
    end.

relay_command(_Stream, _Command, false) ->
    ok;
relay_command(Stream = {ConnPid, _}, Command, true) ->
    ConnPid ! {'$cowboy_relay_command', Stream, Command},
    ok.

init_relay(_StreamID, undefined, State) ->
    State;
init_relay(StreamID, Pid, State) ->
    Pid ! {stream_buffer_sync, {{self(), StreamID}, 0}},
    State#state{relay = Pid}.

reset_command() ->
    {internal_error, buffer_full, 'Send buffer size limit reached.'}.

relay_pid(#{data_delivery := relay, data_delivery_pid := Pid}) -> Pid;
relay_pid(_) -> undefined.

inject_response_headers(Headers) ->
    case application:get_env(rabbitmq_web_stomp, strict_transport_security) of
        undefined   -> Headers;
        {ok, Value} -> maps:put(<<"strict-transport-security">>, rabbit_data_coercion:to_binary(Value), Headers)
    end.
