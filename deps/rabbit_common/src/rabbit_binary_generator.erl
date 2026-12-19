%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_binary_generator).
-include("rabbit_framing.hrl").
-include("rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-export([build_simple_method_frame/2,
         build_simple_content_frames/3,
         build_heartbeat_frame/0]).
-export([generate_table/1]).
-export([check_empty_frame_size/0]).
-export([ensure_content_encoded/1, clear_encoded_content/1]).
-export([map_exception/2]).
-export([create_frame/3]).

%%----------------------------------------------------------------------------

-type frame() :: [binary()].

-spec build_simple_method_frame
        (rabbit_types:channel_number(), rabbit_framing:amqp_method_record()) ->
            frame().
-spec build_simple_content_frames
        (rabbit_types:channel_number(), rabbit_types:content(),
         non_neg_integer()) ->
            [frame()].
-spec build_heartbeat_frame() -> frame().
-spec create_frame(1..8, rabbit_types:channel_number(), iodata()) -> iolist().
-spec generate_table(rabbit_framing:amqp_table()) -> binary().
-spec check_empty_frame_size() -> 'ok'.
-spec ensure_content_encoded
        (rabbit_types:content()) ->
            rabbit_types:encoded_content().
-spec clear_encoded_content
        (rabbit_types:content()) ->
            rabbit_types:unencoded_content().
-spec map_exception
        (rabbit_types:channel_number(), rabbit_types:amqp_error() | any()) ->
            {rabbit_types:channel_number(),
             rabbit_framing:amqp_method_record()}.

%%----------------------------------------------------------------------------

build_simple_method_frame(ChannelInt, MethodRecord) ->
    MethodFields = rabbit_framing_amqp_0_9_1:encode_method_fields(MethodRecord),
    MethodName = rabbit_misc:method_record_type(MethodRecord),
    {ClassId, MethodId} = rabbit_framing_amqp_0_9_1:method_id(MethodName),
    create_frame(1, ChannelInt, [<<ClassId:16, MethodId:16>>, MethodFields]).

build_simple_content_frames(ChannelInt, Content, FrameMax) ->
    #content{class_id = ClassId,
             properties_bin = ContentPropertiesBin,
             payload_fragments_rev = PayloadFragmentsRev} =
        ensure_content_encoded(Content),
    {BodySize, ContentFrames} =
        build_content_frames(PayloadFragmentsRev, FrameMax, ChannelInt),
    HeaderFrame = create_frame(2, ChannelInt,
                               [<<ClassId:16, 0:16, BodySize:64>>,
                                ContentPropertiesBin]),
    [HeaderFrame | ContentFrames].

build_content_frames([Frag] = Frags, FrameMax, ChannelInt)
  when byte_size(Frag) > 0,
       FrameMax == 0 orelse byte_size(Frag) + ?EMPTY_FRAME_SIZE =< FrameMax ->
    Size = byte_size(Frag),
    {Size, [[<<?FRAME_BODY:8, ChannelInt:16, Size:32>>, Frags, ?FRAME_END]]};
build_content_frames(FragsRev, FrameMax, ChannelInt) ->
    BodyPayloadMax = if FrameMax == 0 -> iolist_size(FragsRev);
                        true          -> FrameMax - ?EMPTY_FRAME_SIZE
                     end,
    build_content_frames(0, [], BodyPayloadMax, [],
                         lists:reverse(FragsRev), BodyPayloadMax, ChannelInt).

build_content_frames(SizeAcc, FramesAcc, _FragSizeRem, [],
                     [], _BodyPayloadMax, _ChannelInt) ->
    {SizeAcc, lists:reverse(FramesAcc)};
build_content_frames(SizeAcc, FramesAcc, _FragSizeRem, [],
                     [<<>>], _BodyPayloadMax, _ChannelInt) ->
    {SizeAcc, lists:reverse(FramesAcc)};
build_content_frames(SizeAcc, FramesAcc, FragSizeRem, FragAcc,
                     Frags, BodyPayloadMax, ChannelInt)
  when FragSizeRem == 0 orelse Frags == [] ->
    Frame = create_frame(3, ChannelInt, lists:reverse(FragAcc)),
    FrameSize = BodyPayloadMax - FragSizeRem,
    build_content_frames(SizeAcc + FrameSize, [Frame | FramesAcc],
                         BodyPayloadMax, [], Frags, BodyPayloadMax, ChannelInt);
build_content_frames(SizeAcc, FramesAcc, FragSizeRem, FragAcc,
                     [Frag | Frags], BodyPayloadMax, ChannelInt) ->
    Size = size(Frag),
    {NewFragSizeRem, NewFragAcc, NewFrags} =
        if Size == 0           -> {FragSizeRem, FragAcc, Frags};
           Size =< FragSizeRem -> {FragSizeRem - Size, [Frag | FragAcc], Frags};
           true                -> <<Head:FragSizeRem/binary, Tail/binary>> =
                                      Frag,
                                  {0, [Head | FragAcc], [Tail | Frags]}
        end,
    build_content_frames(SizeAcc, FramesAcc, NewFragSizeRem, NewFragAcc,
                         NewFrags, BodyPayloadMax, ChannelInt).

build_heartbeat_frame() ->
    create_frame(?FRAME_HEARTBEAT, 0, <<>>).

create_frame(TypeInt, ChannelInt, Payload) ->
    [<<TypeInt:8, ChannelInt:16, (iolist_size(Payload)):32>>, Payload,
     ?FRAME_END].

%% `field_value_to_binary/2` supports the AMQP 0-8/0-9 standard types, S,
%% I, D, T and F, as well as the QPid extensions b, d, f, l, s, t, x,
%% and V.
%%
%% The functions below also return the encoded size because calling
%% `iolist_size/1` on every table and array is quadratic in the nesting depth.
field_value_to_binary(longstr,       V) -> long_string_to_binary($S, V);
field_value_to_binary(signedint,     V) -> {[$I, <<V:32/signed>>], 5};
field_value_to_binary(decimal,       V) -> {Before, After} = V,
                                       {[$D, Before, <<After:32>>], 6};
field_value_to_binary(timestamp,     V) -> {[$T, <<V:64>>], 9};
field_value_to_binary(table,         V) -> table_to_binary(V);
field_value_to_binary(array,         V) -> array_to_binary(V);
field_value_to_binary(byte,          V) -> {[$b, <<V:8/signed>>], 2};
field_value_to_binary(double,        V) -> {[$d, <<V:64/float>>], 9};
field_value_to_binary(float,         V) -> {[$f, <<V:32/float>>], 5};
field_value_to_binary(long,          V) -> {[$l, <<V:64/signed>>], 9};
field_value_to_binary(short,         V) -> {[$s, <<V:16/signed>>], 3};
field_value_to_binary(bool,          V) -> {[$t, if V -> 1; true -> 0 end], 2};
field_value_to_binary(binary,        V) -> long_string_to_binary($x, V);
field_value_to_binary(unsignedbyte,  V) -> {[$B, <<V:8/unsigned>>], 2};
field_value_to_binary(unsignedshort, V) -> {[$u, <<V:16/unsigned>>], 3};
field_value_to_binary(unsignedint,   V) -> {[$i, <<V:32/unsigned>>], 5};
field_value_to_binary(void,     _V) -> {[$V], 1}.

table_to_binary(Table) when is_list(Table) ->
    {BinTable, Size} = generate_table_iolist(Table, [], 0),
    {[$F, <<Size:32>> | BinTable], Size + 5}.

array_to_binary(Array) when is_list(Array) ->
    {BinArray, Size} = generate_array_iolist(Array, [], 0),
    {[$A, <<Size:32>> | BinArray], Size + 5}.

generate_table(Table) when is_list(Table) ->
    {BinTable, _Size} = generate_table_iolist(Table, [], 0),
    list_to_binary(BinTable).

generate_table_iolist([{FName, T, V} | Rest], Acc, Size) ->
    Len = string_length(FName),
    Len < 256 orelse exit(content_properties_shortstr_overflow),
    {Value, ValueSize} = field_value_to_binary(T, V),
    generate_table_iolist(Rest, [[<<Len:8>>, FName | Value] | Acc],
                          Size + 1 + Len + ValueSize);
generate_table_iolist([], Acc, Size) ->
    {lists:reverse(Acc), Size}.

generate_array_iolist([{T, V} | Rest], Acc, Size) ->
    {Value, ValueSize} = field_value_to_binary(T, V),
    generate_array_iolist(Rest, [Value | Acc], Size + ValueSize);
generate_array_iolist([], Acc, Size) ->
    {lists:reverse(Acc), Size}.

long_string_to_binary(Tag, String) ->
    Len = string_length(String),
    {[Tag, <<Len:32>>, String], 5 + Len}.

string_length(String) when is_binary(String) ->   size(String);
string_length(String)                        -> length(String).

check_empty_frame_size() ->
    %% Intended to ensure that EMPTY_FRAME_SIZE is defined correctly.
    case iolist_size(create_frame(?FRAME_BODY, 0, <<>>)) of
        ?EMPTY_FRAME_SIZE -> ok;
        ComputedSize      -> exit({incorrect_empty_frame_size,
                                   ComputedSize, ?EMPTY_FRAME_SIZE})
    end.

ensure_content_encoded(Content = #content{properties_bin = PropBin})
  when PropBin =/= none ->
    Content;
ensure_content_encoded(Content = #content{properties = Props})
  when Props =/= none ->
    Content#content{properties_bin = rabbit_framing_amqp_0_9_1:encode_properties(Props)}.

clear_encoded_content(Content = #content{properties_bin = none}) ->
    Content;
clear_encoded_content(Content = #content{properties = none}) ->
    %% Only clear when we can rebuild the properties_bin later in
    %% accordance to the content record definition comment - maximum
    %% one of properties and properties_bin can be 'none'
    Content;
clear_encoded_content(Content = #content{}) ->
    Content#content{properties_bin = none}.

%% NB: this function is also used by the Erlang client
map_exception(Channel, Reason) ->
    {SuggestedClose, ReplyCode, ReplyText, FailedMethod} =
        lookup_amqp_exception(Reason),
    {ClassId, MethodId} = case FailedMethod of
                              {_, _} -> FailedMethod;
                              none   -> {0, 0};
                              _      -> rabbit_framing_amqp_0_9_1:method_id(FailedMethod)
                          end,
    case SuggestedClose orelse (Channel == 0) of
        true  -> {0, #'connection.close'{reply_code = ReplyCode,
                                         reply_text = ReplyText,
                                         class_id   = ClassId,
                                         method_id  = MethodId}};
        false -> {Channel, #'channel.close'{reply_code = ReplyCode,
                                            reply_text = ReplyText,
                                            class_id   = ClassId,
                                            method_id  = MethodId}}
    end.

lookup_amqp_exception(#amqp_error{name        = Name,
                                  explanation = Expl,
                                  method      = Method}) ->
    {ShouldClose, Code, Text} = rabbit_framing_amqp_0_9_1:lookup_amqp_exception(Name),
    ExplBin = amqp_exception_explanation(Text, Expl),
    {ShouldClose, Code, ExplBin, Method};
lookup_amqp_exception(Other) ->
    ?LOG_WARNING("Non-AMQP exit reason '~tp'", [Other]),
    {ShouldClose, Code, Text} = rabbit_framing_amqp_0_9_1:lookup_amqp_exception(internal_error),
    {ShouldClose, Code, Text, none}.

amqp_exception_explanation(Text, Expl) ->
    LimitedText = io_lib:format("~ts - ~ts", [Text, Expl], [{chars_limit, 255}]),
    unicode:characters_to_binary(LimitedText).
