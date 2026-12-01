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


-record(state, {next,
                relay :: pid() | {resetting, pid()} | exited | undefined,
                timer :: {reference(), reference()} | undefined}).

init(StreamID, Req, Opts) ->
    {Commands, Next} = cowboy_stream:init(StreamID, Req, Opts),
    {Commands, #state{next = Next}}.

data(StreamID, IsFin, Data, State = #state{next = Next0}) ->
    {Commands, Next} = cowboy_stream:data(StreamID, IsFin, Data, Next0),
    {Commands, State#state{next = Next}}.

info(StreamID, {switch_protocol, Headers, _, InitialState}, State) ->
    do_info(StreamID, {switch_protocol, inject_response_headers(Headers), rabbit_web_stomp_handler, InitialState},
            State#state{relay = relay_pid(InitialState)});
info(StreamID, {alarm, stream_buffer_full, on},
     State = #state{relay = Pid, timer = undefined}) when is_pid(Pid) ->
    Pid ! {send_buffer_full, true},
    {[], start_timer(StreamID, State)};
info(_StreamID, {alarm, stream_buffer_full, off},
     State = #state{relay = Pid, timer = {_, _}}) when is_pid(Pid) ->
    Pid ! {send_buffer_full, false},
    {[], cancel_timer(State)};
info(_StreamID, {alarm, connection_buffer_full, on}, State = #state{relay = Relay})
  when is_pid(Relay); Relay =:= exited ->
    reset(State);
info(_StreamID, {alarm, _, _}, State = #state{relay = Relay}) when Relay =/= undefined ->
    {[], State};
info(_StreamID, {send_buffer_full_timeout, Ref}, State = #state{timer = {_, Ref}}) ->
    reset(State#state{timer = undefined});
info(_StreamID, {send_buffer_full_timeout, _}, State) ->
    {[], State};
info(_StreamID, {'EXIT', Pid, _}, State = #state{relay = {resetting, Pid}}) ->
    {[reset_command()], State};
info(StreamID, Info = {'EXIT', Pid, _}, State = #state{relay = Pid, timer = undefined}) ->
    do_info(StreamID, Info, start_timer(StreamID, State#state{relay = exited}));
info(StreamID, Info = {'EXIT', Pid, _}, State = #state{relay = Pid}) ->
    do_info(StreamID, Info, State#state{relay = exited});
info(StreamID, Info, State) ->
    do_info(StreamID, Info, State).

do_info(StreamID, Info, State = #state{next = Next0}) ->
    {Commands, Next} = cowboy_stream:info(StreamID, Info, Next0),
    {Commands, State#state{next = Next}}.

terminate(StreamID, Reason, State) ->
    #state{next = Next} = cancel_timer(State),
    cowboy_stream:terminate(StreamID, Reason, Next).

early_error(StreamID, Reason, PartialReq, Resp, Opts) ->
    cowboy_stream:early_error(StreamID, Reason, PartialReq, Resp, Opts).

%% Wait for the relay process to exit to avoid a `cowboy_http2` exception.
reset(State = #state{relay = Pid}) when is_pid(Pid) ->
    exit(Pid, shutdown),
    {[], cancel_timer(State#state{relay = {resetting, Pid}})};
reset(State = #state{relay = exited}) ->
    {[reset_command()], cancel_timer(State)}.

reset_command() ->
    {internal_error, buffer_full, 'Send buffer size limit reached.'}.

start_timer(StreamID, State) ->
    Timeout = application:get_env(rabbitmq_web_stomp, send_buffer_full_timeout, 30_000),
    Ref = make_ref(),
    TRef = erlang:send_after(Timeout, self(), {{self(), StreamID}, {send_buffer_full_timeout, Ref}}),
    State#state{timer = {TRef, Ref}}.

cancel_timer(State = #state{timer = undefined}) ->
    State;
cancel_timer(State = #state{timer = {TRef, _}}) ->
    _ = erlang:cancel_timer(TRef),
    State#state{timer = undefined}.

relay_pid(#{data_delivery := relay, data_delivery_pid := Pid}) -> Pid;
relay_pid(_) -> undefined.

inject_response_headers(Headers) ->
    case application:get_env(rabbitmq_web_stomp, strict_transport_security) of
        undefined   -> Headers;
        {ok, Value} -> maps:put(<<"strict-transport-security">>, rabbit_data_coercion:to_binary(Value), Headers)
    end.
