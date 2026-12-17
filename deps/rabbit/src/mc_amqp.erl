-module(mc_amqp).
-behaviour(mc).

-include_lib("amqp10_common/include/amqp10_framing.hrl").
-include("mc.hrl").

-export([
         init/1,
         size/1,
         x_header/2,
         x_headers/1,
         property/2,
         routing_headers/2,
         convert_to/3,
         convert_from/3,
         protocol_state/2,
         prepare/2
        ]).

-export([init_from_stream/2,
         decode_bin_until_footer/1]).

-import(rabbit_misc,
        [maps_put_truthy/3]).

-define(MESSAGE_ANNOTATIONS_GUESS_SIZE, 100).

-define(IS_SIMPLE_VALUE(V),
        is_binary(V) orelse
        is_number(V) orelse
        is_boolean(V)).

%% §3.2
-define(DESCRIPTOR_CODE_MESSAGE_ANNOTATIONS, 16#72).
-define(DESCRIPTOR_CODE_DATA, 16#75).
-define(DESCRIPTOR_CODE_AMQP_SEQUENCE, 16#76).
-define(DESCRIPTOR_CODE_AMQP_VALUE, 16#77).
-define(DESCRIPTOR_CODE_FOOTER, 16#78).

%% A section that was omitted by the AMQP sender.
%% We use an empty list as it is cheaper to serialize.
-define(OMITTED_SECTION, []).

-type amqp10_data() :: [#'v1_0.amqp_sequence'{} | #'v1_0.data'{}] | #'v1_0.amqp_value'{}.
-type body_descriptor_code() :: ?DESCRIPTOR_CODE_DATA |
                                ?DESCRIPTOR_CODE_AMQP_SEQUENCE |
                                ?DESCRIPTOR_CODE_AMQP_VALUE.
%% §3.2.5
-type application_properties() :: [{Key :: {utf8, binary()},
                                    Val :: term()}].
%% §3.2.10
-type amqp_annotations() :: [{Key :: {symbol, binary()} | {ulong, non_neg_integer()},
                              Val :: term()}].
-type opt(T) :: T | undefined.

%% This representation was used in v3.13.7. 4.x understands this record for
%% backward compatibility, specifically for the rare case where:
%% 1. a 3.13 node internally parsed a message from a stream via
%% ```
%% Message = mc:init(mc_amqp, amqp10_framing:decode_bin(Bin), #{})
%% ```
%% 2. published this Message to a queue
%% 3. RabbitMQ got upgraded to 4.x
%%
%% This record along with all its conversions in this module can therefore
%% be deleted in some future RabbitMQ version once it's safe to assume that
%% these upgraded messages have all been consumed.
-record(msg,
        {
         header :: opt(#'v1_0.header'{}),
         delivery_annotations = []:: list(),
         message_annotations = [] :: list(),
         properties :: opt(#'v1_0.properties'{}),
         application_properties = [] :: list(),
         data = [] :: amqp10_data(),
         footer = [] :: list()
        }).

%% This representation is used when the message was originally sent with
%% a protocol other than AMQP and the message was not read from a stream.
-record(msg_body_decoded,
        {
         header :: opt(#'v1_0.header'{}),
         message_annotations = [] :: list(),
         properties :: opt(#'v1_0.properties'{}),
         application_properties = [] :: list(),
         data = [] :: amqp10_data(),
         footer = [] :: list()
        }).

%% This representation is used when we received the message from
%% an AMQP client or when we read the message from a stream.
%% This message was parsed only until the start of the body.
-record(msg_body_encoded,
        {
         header :: opt(#'v1_0.header'{}),
         message_annotations = [] :: {amqp_annotations(), binary()} | amqp_annotations(),
         properties :: opt(#'v1_0.properties'{}),
         application_properties = [] :: application_properties(),
         bare_and_footer = uninit :: uninit | binary(),
         bare_and_footer_application_properties_pos = ?OMITTED_SECTION :: non_neg_integer() | ?OMITTED_SECTION,
         bare_and_footer_body_pos = uninit :: uninit | non_neg_integer(),
         body_code = uninit :: uninit | body_descriptor_code()
        }).

%% This representation is how we store the message on disk in classic queues
%% and quorum queues. For better performance and less disk usage, we omit the
%% header because the header fields we're interested in are already set as mc
%% annotations. We store the original bare message unaltered to preserve
%% message hashes on the binary encoding of the bare message [§3.2].
%% We store positions of where the properties, application-properties and body
%% sections start to be able to parse only individual sections after reading
%% the message back from a classic or quorum queue. The record is called v1
%% just in case we ever want to introduce a new v2 on disk representation in
%% the future.
-record(v1,
        {
         %% Non-empty message annotations are stored as received if feature flag
         %% `rabbitmq_5.0.0` is enabled. This takes less memory than the decoded form,
         %% in particular when the message is routed to many queues.
         message_annotations = [] :: binary() | amqp_annotations(),
         bare_and_footer :: binary(),
         bare_and_footer_properties_pos :: 0 | ?OMITTED_SECTION,
         bare_and_footer_application_properties_pos :: non_neg_integer() | ?OMITTED_SECTION,
         bare_and_footer_body_pos :: non_neg_integer(),
         body_code :: body_descriptor_code()
        }).

-opaque state() :: #msg{} | #msg_body_decoded{} | #msg_body_encoded{} | #v1{}.

-export_type([state/0]).

%% API

-spec init_from_stream(binary(), mc:annotations()) ->
    mc:state().
init_from_stream(Payload, #{} = Anns0) ->
    Sections = amqp10_framing:decode_bin(Payload, [{server_mode, false}]),
    Msg = msg_body_encoded(Sections, Payload, #msg_body_encoded{}),
    %% when initalising from stored stream data the recovered
    %% annotations take precendence over the ones provided
    Anns = maps:merge(Anns0, essential_properties(Msg, recover)),
    mc:init(?MODULE, Msg, Anns).

%% CALLBACKS

init(#msg_body_encoded{} = Msg) ->
    {Msg, #{}};
init(Payload) ->
    Sections = amqp10_framing:decode_bin(Payload, [{server_mode, true}]),
    Msg = msg_body_encoded(Sections, Payload, #msg_body_encoded{}),
    Anns = essential_properties(Msg, new),
    {with_message_annotations_section(Sections, Payload, Msg), Anns}.

convert_from(?MODULE, Sections, _Env) when is_list(Sections) ->
    msg_body_decoded(Sections, #msg_body_decoded{});
convert_from(_SourceProto, _, _Env) ->
    not_implemented.

convert_to(?MODULE, Msg = #msg{}, _Env) ->
    convert_from_3_13_msg(Msg);
convert_to(?MODULE, Msg, _Env) ->
    Msg;
convert_to(TargetProto, Msg, Env) ->
    TargetProto:convert_from(?MODULE, msg_to_sections(Msg), Env).

size(#v1{message_annotations = MA,
         bare_and_footer = Body}) ->
    MetaSize = case MA of
                   [] -> 0;
                   _ when is_binary(MA) -> byte_size(MA);
                   _ -> ?MESSAGE_ANNOTATIONS_GUESS_SIZE
               end,
    {MetaSize, byte_size(Body)};
%% Copied from v3.13.7.
%% This might be called in rabbit_fifo_v3 and must therefore not be modified
%% to ensure determinism of quorum queues version 3.
size(#msg{data = Body}) ->
    BodySize = if is_list(Body) ->
                      lists:foldl(
                        fun(#'v1_0.data'{content = Data}, Acc) ->
                                iolist_size(Data) + Acc;
                           (#'v1_0.amqp_sequence'{content = _}, Acc) ->
                                Acc
                        end, 0, Body);
                  is_record(Body, 'v1_0.amqp_value') ->
                      0
               end,
    {_MetaSize = 0, BodySize}.

x_header(Key, Msg) ->
    message_annotation(Key, Msg, undefined).

x_headers(Msg) ->
    #{K => V || {{_T, K}, V} <- message_annotations(Msg)}.

property(_Prop, #msg_body_encoded{properties = undefined}) ->
    undefined;
property(Prop, #msg_body_encoded{properties = Props}) ->
    property0(Prop, Props);
property(_Prop, #msg{properties = undefined}) ->
    undefined;
property(Prop, #msg{properties = Props}) ->
    property0(Prop, Props);
property(_Prop, #v1{bare_and_footer_properties_pos = ?OMITTED_SECTION}) ->
    undefined;
property(Prop, #v1{bare_and_footer = Bin,
                   bare_and_footer_properties_pos = 0,
                   bare_and_footer_application_properties_pos = ApPos,
                   bare_and_footer_body_pos = BodyPos}) ->
    PropsLen = case ApPos of
                   ?OMITTED_SECTION -> BodyPos;
                   _ -> ApPos
               end,
    PropsBin = binary_part(Bin, 0, PropsLen),
    % assertion
    {PropsDescribed, PropsLen} = amqp10_binary_parser:parse(PropsBin),
    Props = amqp10_framing:decode(PropsDescribed),
    property0(Prop, Props).

property0(message_id, #'v1_0.properties'{message_id = Val}) ->
    Val;
property0(user_id, #'v1_0.properties'{user_id = Val}) ->
    Val;
property0(to, #'v1_0.properties'{to = Val}) ->
    Val;
property0(subject, #'v1_0.properties'{subject = Val}) ->
    Val;
property0(reply_to, #'v1_0.properties'{reply_to = Val}) ->
    Val;
property0(correlation_id, #'v1_0.properties'{correlation_id = Val}) ->
    Val;
property0(content_type, #'v1_0.properties'{content_type = Val}) ->
    Val;
property0(content_encoding, #'v1_0.properties'{content_encoding = Val}) ->
    Val;
property0(absolute_expiry_time, #'v1_0.properties'{absolute_expiry_time = Val}) ->
    Val;
property0(creation_time, #'v1_0.properties'{creation_time = Val}) ->
    Val;
property0(group_id, #'v1_0.properties'{group_id = Val}) ->
    Val;
property0(group_sequence, #'v1_0.properties'{group_sequence = Val}) ->
    Val;
property0(reply_to_group_id, #'v1_0.properties'{reply_to_group_id = Val}) ->
    Val;
property0(_Prop, #'v1_0.properties'{}) ->
    undefined.

routing_headers(Msg, Opts) ->
    IncludeX = lists:member(x_headers, Opts),
    X = case IncludeX of
            true ->
                message_annotations_as_simple_map(Msg);
            false ->
                []
        end,
    List = application_properties_as_simple_map(Msg, X),
    maps:from_list(List).

get_property(durable, #msg_body_encoded{header = Header}) ->
    case Header of
        #'v1_0.header'{durable = D} when is_boolean(D) ->
            D;
        _ ->
            false
    end;
get_property(timestamp, #msg_body_encoded{properties = Properties}) ->
    case Properties of
        #'v1_0.properties'{creation_time = {timestamp, Ts}} ->
            Ts;
        _ ->
            undefined
    end;
get_property(ttl, #msg_body_encoded{header = Header}) ->
    case Header of
        #'v1_0.header'{ttl = {uint, Ttl}} ->
            Ttl;
        _ ->
            undefined
    end;
get_property(priority, #msg_body_encoded{header = Header}) ->
    case Header of
        #'v1_0.header'{priority = {ubyte, Priority}} ->
            Priority;
        _ ->
            undefined
    end.

%% protocol_state/2 serialises the protocol state outputting an AMQP encoded message.
-spec protocol_state(state(), mc:annotations()) -> iolist().
protocol_state(Msg0 = #msg_body_decoded{header = Header0,
                                        message_annotations = MA0}, Anns) ->
    Header = update_header_from_anns(Header0, Anns),
    MA = protocol_state_message_annotations(MA0, Anns),
    Msg = Msg0#msg_body_decoded{header = Header,
                                message_annotations = MA},
    Sections = msg_to_sections(Msg),
    encode(Sections);
protocol_state(#msg_body_encoded{header = Header0,
                                 message_annotations = MA0,
                                 bare_and_footer = BareAndFooter}, Anns) ->
    Header = update_header_from_anns(Header0, Anns),
    MA = protocol_state_message_annotations(decoded_message_annotations(MA0), Anns),
    Sections = to_sections(Header, MA, []),
    [encode(Sections), BareAndFooter];
protocol_state(#v1{message_annotations = MA0,
                   bare_and_footer = BareAndFooter}, Anns) ->
    Durable = maps:get(?ANN_DURABLE, Anns, true),
    Priority = case Anns of
                   #{?ANN_PRIORITY := P}
                     when is_integer(P) ->
                       {ubyte, P};
                   _ ->
                       undefined
               end,
    Ttl = case Anns of
              #{ttl := T}
                when is_integer(T) ->
                  {uint, T};
              _ ->
                  undefined
          end,
    Header = update_header_from_anns(#'v1_0.header'{durable = Durable,
                                                    priority = Priority,
                                                    ttl = Ttl}, Anns),
    case is_binary(MA0) of
        true ->
            [amqp10_framing:encode_bin(Header),
             protocol_state_message_annotations_section(MA0, Anns),
             BareAndFooter];
        false ->
            MA = protocol_state_message_annotations(MA0, Anns),
            Sections = to_sections(Header, MA, []),
            [encode(Sections), BareAndFooter]
    end;
protocol_state(#msg{} = Msg, Anns) ->
    protocol_state(convert_from_3_13_msg(Msg), Anns).

prepare(read, Msg) ->
    Msg;
prepare(store, Msg = #v1{}) ->
    Msg;
prepare(store, #msg_body_encoded{
                  message_annotations = MA,
                  properties = Props,
                  bare_and_footer = BF,
                  bare_and_footer_application_properties_pos = AppPropsPos,
                  bare_and_footer_body_pos = BodyPos,
                  body_code = BodyCode})
  when is_integer(BodyPos) ->
    PropsPos = case Props of
                   undefined -> ?OMITTED_SECTION;
                   #'v1_0.properties'{} -> 0
               end,
    #v1{message_annotations = stored_message_annotations(MA),
        bare_and_footer = BF,
        bare_and_footer_properties_pos = PropsPos,
        bare_and_footer_application_properties_pos = AppPropsPos,
        bare_and_footer_body_pos = BodyPos,
        body_code = BodyCode
       };
prepare(store, Msg = #msg{}) ->
    Msg.

%% internal

stored_message_annotations({_MA, MASection}) ->
    MASection;
stored_message_annotations(MA) ->
    MA.

decoded_message_annotations({MA, _MASection}) ->
    MA;
decoded_message_annotations(MA)
  when is_list(MA) ->
    MA;
decoded_message_annotations(MASection) ->
    [#'v1_0.message_annotations'{content = MA}] = amqp10_framing:decode_bin(MASection),
    MA.

msg_to_sections(#msg_body_decoded{header = H,
                                  message_annotations = MAC,
                                  properties = P,
                                  application_properties = APC,
                                  data = Data,
                                  footer = FC}) ->
    S0 = case Data of
             #'v1_0.amqp_value'{} ->
                 [Data];
             _ when is_list(Data) ->
                 Data
         end,
    S = case FC of
            [] ->
                S0;
            _ ->
                S0 ++ [#'v1_0.footer'{content = FC}]
        end,
    to_sections(H, MAC, P, APC, S);
msg_to_sections(#msg_body_encoded{header = H,
                                  message_annotations = MAC,
                                  properties = P,
                                  application_properties = APC,
                                  bare_and_footer = BareAndFooter,
                                  bare_and_footer_body_pos = BodyPos,
                                  body_code = BodyCode}) ->
    BodyAndFooterBin = binary_part(BareAndFooter,
                                   BodyPos,
                                   byte_size(BareAndFooter) - BodyPos),
    BodyAndFooter = case BodyCode of
                        ?DESCRIPTOR_CODE_DATA ->
                            decode_bin_until_footer(BodyAndFooterBin);
                        _ ->
                            [{amqp_encoded_body_and_footer, BodyAndFooterBin}]
                    end,
    to_sections(H, decoded_message_annotations(MAC), P, APC, BodyAndFooter);
msg_to_sections(#v1{message_annotations = MAC,
                    bare_and_footer = BareAndFooterBin,
                    body_code = ?DESCRIPTOR_CODE_DATA}) ->
    BareAndFooter = decode_bin_until_footer(BareAndFooterBin),
    to_sections(undefined, decoded_message_annotations(MAC), BareAndFooter);
msg_to_sections(#v1{message_annotations = MAC,
                    bare_and_footer = BareAndFooter,
                    bare_and_footer_body_pos = BodyPos
                   }) ->
    Tail = case BodyPos =:= 0 of
               true ->
                   [{amqp_encoded_body_and_footer, BareAndFooter}];
               false ->
                   {Bin, BodyAndFooterBin} = split_binary(BareAndFooter, BodyPos),
                   Sections = amqp10_framing:decode_bin(Bin),
                   Sections ++ [{amqp_encoded_body_and_footer, BodyAndFooterBin}]
           end,
    to_sections(undefined, decoded_message_annotations(MAC), Tail);
msg_to_sections(#msg{} = Msg) ->
    msg_to_sections(convert_from_3_13_msg(Msg)).

%% The footer is not size limited on publish and the target protocols drop it.
decode_bin_until_footer(Bin) ->
    amqp10_framing:decode_bin(binary_part(Bin, 0, footer_pos(Bin, 0))).

footer_pos(<<>>, Pos) ->
    Pos;
footer_pos(Bin, Pos) ->
    case amqp10_binary_parser:peek(Bin) of
        {{ulong, ?DESCRIPTOR_CODE_FOOTER}, _} ->
            Pos;
        {{symbol, <<"amqp:footer:map">>}, _} ->
            Pos;
        {_, Size} ->
            <<_:Size/binary, Rest/binary>> = Bin,
            footer_pos(Rest, Pos + Size)
    end.

to_sections(H, MAC, P, APC, Tail) ->
    S0 = case APC of
             [] ->
                 Tail;
             _ ->
                 [#'v1_0.application_properties'{content = APC} | Tail]
         end,
    S = case P of
            undefined ->
                S0;
            _ ->
                [P | S0]
        end,
    to_sections(H, MAC, S).

to_sections(H, MAC, Tail) ->
    S = case MAC of
            [] ->
                Tail;
            _ ->
                [#'v1_0.message_annotations'{content = MAC} | Tail]
        end,
    case H of
        undefined ->
            S;
        _ ->
            [H | S]
    end.

convert_from_3_13_msg(#msg{header = H,
                           delivery_annotations = _,
                           message_annotations = MAC,
                           properties = P,
                           application_properties = APC,
                           data = Data,
                           footer = FC}) ->
    #msg_body_decoded{header = H,
                      message_annotations = MAC,
                      properties = P,
                      application_properties = APC,
                      data = Data,
                      footer = FC}.

-spec protocol_state_message_annotations(amqp_annotations(), mc:annotations()) ->
    amqp_annotations().
protocol_state_message_annotations(MA0, Anns) ->
    MA = lists:filter(fun({{symbol, K}, _}) ->
                              not is_overridden_annotation(K, Anns);
                         (_) ->
                              true
                      end, MA0),
    anns_to_message_annotations(Anns, MA).

protocol_state_message_annotations_section(MASection, Anns) ->
    Entries = message_annotations_entries(MASection),
    {Kept, KeptCount} = kept_entries(Entries, Anns),
    New = [[amqp10_binary_generator:generate(K), amqp10_binary_generator:generate(V)]
           || {K, V} <- anns_to_message_annotations(Anns, [])],
    case KeptCount + 2 * length(New) of
        0 ->
            [];
        Count ->
            Size = iolist_size(New) + iolist_size(Kept),
            MapHeader = if Size + 1 =< 255, Count =< 255 ->
                                <<16#c1, (Size + 1), Count>>;
                           true ->
                                <<16#d1, (Size + 4):32, Count:32>>
                        end,
            [<<?DESCRIBED, 16#53, ?DESCRIPTOR_CODE_MESSAGE_ANNOTATIONS>>, MapHeader, New, Kept]
    end.

message_annotations_entries(<<?DESCRIBED, 16#53, ?DESCRIPTOR_CODE_MESSAGE_ANNOTATIONS, Map/binary>>) ->
    map_entries(Map);
message_annotations_entries(<<?DESCRIBED, 16#80, ?DESCRIPTOR_CODE_MESSAGE_ANNOTATIONS:64, Map/binary>>) ->
    map_entries(Map);
message_annotations_entries(<<?DESCRIBED, 16#a3, 28, "amqp:message-annotations:map", Map/binary>>) ->
    map_entries(Map);
message_annotations_entries(<<?DESCRIBED, 16#b3, 28:32, "amqp:message-annotations:map", Map/binary>>) ->
    map_entries(Map).

map_entries(<<16#c1, Size, _Count, Entries:(Size - 1)/binary>>) ->
    Entries;
map_entries(<<16#d1, Size:32, _Count:32, Entries:(Size - 4)/binary>>) ->
    Entries.

%% Returns the entries not overridden by `Anns` and the number of keys and
%% values in them.
kept_entries(Entries, Anns) ->
    case overridden_entries(Entries, Anns, 0, [], 0) of
        {[], Count} ->
            {Entries, Count};
        {Overridden, Count} ->
            {End, Kept} = lists:foldl(
                            fun({Pos, Len}, {End0, Acc}) ->
                                    {Pos, slice(Entries, Pos + Len, End0, Acc)}
                            end, {byte_size(Entries), []}, Overridden),
            {slice(Entries, 0, End, Kept), Count}
    end.

%% Returns the positions and lengths of the entries overridden by `Anns` in
%% reverse order and the number of keys and values in the other entries.
overridden_entries(<<>>, _Anns, _Pos, Overridden, Count) ->
    {Overridden, Count};
overridden_entries(Bin, Anns, Pos, Overridden, Count) ->
    {Key, KeyLen, ValueBin} = entry_key(Bin),
    Len = KeyLen + value_size(ValueBin),
    <<_:Len/binary, Rest/binary>> = Bin,
    case is_overridden_annotation(Key, Anns) of
        true ->
            overridden_entries(Rest, Anns, Pos + Len, [{Pos, Len} | Overridden], Count);
        false ->
            overridden_entries(Rest, Anns, Pos + Len, Overridden, Count + 2)
    end.

slice(_Bin, Start, Start, Acc) ->
    Acc;
slice(Bin, Start, End, Acc) ->
    [binary_part(Bin, Start, End - Start) | Acc].

find_message_annotation(_Key, <<>>, Default) ->
    Default;
find_message_annotation(Key, Bin, Default) ->
    case entry_key(Bin) of
        {Key, _KeyLen, ValueBin} ->
            {Value, _Size} = amqp10_binary_parser:parse(ValueBin),
            Value;
        {_OtherKey, KeyLen, ValueBin} ->
            Len = KeyLen + value_size(ValueBin),
            <<_:Len/binary, Rest/binary>> = Bin,
            find_message_annotation(Key, Rest, Default)
    end.

%% Message annotation keys were validated to be symbols when the message was received.
entry_key(<<16#a3, Size, Key:Size/binary, ValueBin/binary>>) ->
    {Key, 2 + Size, ValueBin};
entry_key(<<16#b3, Size:32, Key:Size/binary, ValueBin/binary>>) ->
    {Key, 5 + Size, ValueBin}.

%% Unlike `amqp10_binary_parser:peek_value_size/1`, this does not limit the
%% nesting of described values because the parser does not either.
value_size(Bin) ->
    value_size(Bin, 0).

value_size(<<?DESCRIBED, Rest/binary>>, Acc) ->
    DescriptorSize = value_size(Rest, 0),
    <<_:DescriptorSize/binary, Value/binary>> = Rest,
    value_size(Value, Acc + 1 + DescriptorSize);
value_size(Bin, Acc) ->
    Acc + amqp10_binary_parser:peek_value_size(Bin).

is_overridden_annotation(<<"x-exchange">>, Anns) ->
    maps:is_key(?ANN_EXCHANGE, Anns);
is_overridden_annotation(<<"x-routing-key">>, Anns) ->
    maps:is_key(?ANN_ROUTING_KEYS, Anns);
is_overridden_annotation(<<"x-opt-rabbitmq-received-time">>, Anns) ->
    maps:is_key(<<"timestamp_in_ms">>, Anns);
is_overridden_annotation(<<"x-opt-deaths">>, Anns) ->
    maps:is_key(deaths, Anns);
is_overridden_annotation(<<"x-", _/binary>> = K, Anns) ->
    maps:is_key(K, Anns);
is_overridden_annotation(_, _) ->
    false.

anns_to_message_annotations(Anns, MA) ->
    maps:fold(
      fun(?ANN_EXCHANGE, Exchange, L) ->
              [{{symbol, <<"x-exchange">>}, {utf8, Exchange}} | L];
         (?ANN_ROUTING_KEYS, RKeys, L) ->
              RKey = hd(RKeys),
              [{{symbol, <<"x-routing-key">>}, {utf8, RKey}} | L];
         (<<"x-", _/binary>> = K, V, L)
           when V =/= undefined ->
              %% any x-* annotations get added as message annotations
              [{{symbol, K}, mc_util:infer_type(V)} | L];
         (<<"timestamp_in_ms">>, V, L) ->
              [{{symbol, <<"x-opt-rabbitmq-received-time">>},
                {timestamp, V}} | L];
         (deaths, Deaths, L)
           when is_list(Deaths) ->
              Maps = encode_deaths(Deaths),
              [{{symbol, <<"x-opt-deaths">>},
                {array, map, Maps}} | L];
         (_, _, Acc) ->
              Acc
      end, MA, Anns).

encode(Sections) when is_list(Sections) ->
    [amqp10_framing:encode_bin(Section) || Section <- Sections,
                                           not omit(Section)].

omit(#'v1_0.message_annotations'{content = []}) ->
    true;
omit(#'v1_0.properties'{message_id = undefined,
                        user_id = undefined,
                        to = undefined,
                        subject = undefined,
                        reply_to = undefined,
                        correlation_id = undefined,
                        content_type = undefined,
                        content_encoding = undefined,
                        absolute_expiry_time = undefined,
                        creation_time = undefined,
                        group_id = undefined,
                        group_sequence = undefined,
                        reply_to_group_id = undefined}) ->
    true;
omit(#'v1_0.application_properties'{content = []}) ->
    true;
omit(#'v1_0.footer'{content = []}) ->
    true;
omit(_) ->
    false.

message_annotation(Key, #v1{message_annotations = MASection}, Default)
  when is_binary(Key) andalso is_binary(MASection) ->
    find_message_annotation(Key, message_annotations_entries(MASection), Default);
message_annotation(Key, State, Default)
  when is_binary(Key) ->
    case message_annotations(State) of
        [] -> Default;
        MA -> mc_util:amqp_map_get(Key, MA, Default)
    end.

message_annotations(#msg_body_decoded{message_annotations = L}) -> L;
message_annotations(#msg_body_encoded{message_annotations = MA}) -> decoded_message_annotations(MA);
message_annotations(#v1{message_annotations = MA}) -> decoded_message_annotations(MA);
message_annotations(#msg{message_annotations = L}) -> L.

message_annotations_as_simple_map(#msg_body_encoded{message_annotations = MA}) ->
    message_annotations_as_simple_map0(decoded_message_annotations(MA));
message_annotations_as_simple_map(#v1{message_annotations = MA}) ->
    message_annotations_as_simple_map0(decoded_message_annotations(MA));
message_annotations_as_simple_map(#msg{message_annotations = Content}) ->
    message_annotations_as_simple_map0(Content).

message_annotations_as_simple_map0(Content) ->
    %% the section record format really is terrible
    lists:filtermap(fun({{symbol, K}, {_T, V}})
                          when ?IS_SIMPLE_VALUE(V) ->
                            {true, {K, V}};
                       (_) ->
                            false
                    end, Content).

application_properties_as_simple_map(
  #msg_body_encoded{application_properties = Content}, L) ->
    application_properties_as_simple_map0(Content, L);
application_properties_as_simple_map(
  #msg{application_properties = Content}, L) ->
    application_properties_as_simple_map0(Content, L);
application_properties_as_simple_map(
  #v1{bare_and_footer_application_properties_pos = ?OMITTED_SECTION}, L) ->
    L;
application_properties_as_simple_map(
  #v1{bare_and_footer = Bin,
      bare_and_footer_application_properties_pos = ApPos,
      bare_and_footer_body_pos = BodyPos}, L) ->
    ApLen = BodyPos - ApPos,
    ApBin = binary_part(Bin, ApPos, ApLen),
    % assertion
    {ApDescribed, ApLen} = amqp10_binary_parser:parse(ApBin),
    #'v1_0.application_properties'{content = Content} = amqp10_framing:decode(ApDescribed),
    application_properties_as_simple_map0(Content, L).

application_properties_as_simple_map0(Content, L) ->
    %% the section record format really is terrible
    lists:foldl(fun({{utf8, K}, {_T, V}}, Acc)
                      when ?IS_SIMPLE_VALUE(V) ->
                        [{K, V} | Acc];
                   ({{utf8, K}, V}, Acc)
                     when V =:= undefined orelse is_boolean(V) ->
                        [{K, V} | Acc];
                   (_, Acc)->
                        Acc
                end, L, Content).

msg_body_decoded([], #msg_body_decoded{data = [_, _ | _] = Body} = Msg) ->
    Msg#msg_body_decoded{data = lists:reverse(Body)};
msg_body_decoded([], Acc) ->
    Acc;
msg_body_decoded([#'v1_0.header'{} = H | Rem], Msg) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{header = H});
msg_body_decoded([_Ignore = #'v1_0.delivery_annotations'{} | Rem], Msg) ->
    msg_body_decoded(Rem, Msg);
msg_body_decoded([#'v1_0.message_annotations'{content = MAC} | Rem], Msg) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{message_annotations = MAC});
msg_body_decoded([#'v1_0.properties'{} = P | Rem], Msg) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{properties = P});
msg_body_decoded([#'v1_0.application_properties'{content = APC} | Rem], Msg) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{application_properties = APC});
msg_body_decoded([#'v1_0.data'{} = D | Rem], #msg_body_decoded{data = Body} = Msg)
  when is_list(Body) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{data = [D | Body]});
msg_body_decoded([#'v1_0.amqp_sequence'{} = D | Rem], #msg_body_decoded{data = Body} = Msg)
  when is_list(Body) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{data = [D | Body]});
msg_body_decoded([#'v1_0.amqp_value'{} = B | Rem], #msg_body_decoded{} = Msg) ->
    %% an amqp value can only be a singleton
    msg_body_decoded(Rem, Msg#msg_body_decoded{data = B});
msg_body_decoded([#'v1_0.footer'{content = FC} | Rem], Msg) ->
    msg_body_decoded(Rem, Msg#msg_body_decoded{footer = FC}).

msg_body_encoded([#'v1_0.header'{} = H | Rem], Payload, Msg) ->
    msg_body_encoded(Rem, Payload, Msg#msg_body_encoded{header = H});
msg_body_encoded([_Ignore = #'v1_0.delivery_annotations'{} | Rem], Payload, Msg) ->
    msg_body_encoded(Rem, Payload, Msg);
msg_body_encoded([{{pos, _}, #'v1_0.message_annotations'{content = MAC}} | Rem], Payload, Msg) ->
    msg_body_encoded(Rem, Payload, Msg#msg_body_encoded{message_annotations = MAC});
msg_body_encoded([{{pos, Pos}, #'v1_0.properties'{} = Props} | Rem], Payload, Msg) ->
    %% properties is the first bare message section.
    Bin = binary_part_bare_and_footer(Payload, Pos),
    msg_body_encoded(Rem, Pos, Msg#msg_body_encoded{properties = Props,
                                                    bare_and_footer = Bin});
msg_body_encoded([{{pos, Pos}, #'v1_0.application_properties'{content = APC}} | Rem], Payload, Msg)
  when is_binary(Payload) ->
    %% AMQP sender omitted properties section.
    %% application-properties is the first bare message section.
    Bin = binary_part_bare_and_footer(Payload, Pos),
    msg_body_encoded(Rem, Pos, Msg#msg_body_encoded{application_properties = APC,
                                                    bare_and_footer_application_properties_pos = 0,
                                                    bare_and_footer = Bin});
msg_body_encoded([{{pos, Pos}, #'v1_0.application_properties'{content = APC}} | Rem], BarePos, Msg)
  when is_integer(BarePos) ->
    %% properties is the first bare message section.
    %% application-properties is the second bare message section.
    msg_body_encoded(Rem, BarePos, Msg#msg_body_encoded{
                                     application_properties = APC,
                                     bare_and_footer_application_properties_pos = Pos - BarePos
                                    });
%% Base case: The last part must contain the mandatory body:
msg_body_encoded([{{pos, Pos}, {body, Code}}], Payload, Msg)
  when is_binary(Payload) ->
    %% AMQP sender omitted properties and application-properties sections.
    %% The body is the first bare message section.
    Bin = binary_part_bare_and_footer(Payload, Pos),
    Msg#msg_body_encoded{bare_and_footer = Bin,
                         bare_and_footer_body_pos = 0,
                         body_code = Code};
msg_body_encoded([{{pos, Pos}, {body, Code}}], BarePos, Msg)
  when is_integer(BarePos) ->
    Msg#msg_body_encoded{bare_and_footer_body_pos = Pos - BarePos,
                         body_code = Code};
msg_body_encoded([], _, #msg_body_encoded{body_code = uninit}) ->
    throw(missing_amqp_message_body).

%% We extract the binary part of the payload exactly once when the bare message starts.
binary_part_bare_and_footer(Payload, Start) ->
    binary_part(Payload, Start, byte_size(Payload) - Start).

%% In validated message sections, a bare message section follows the
%% message-annotations section.
with_message_annotations_section([{{pos, Pos}, #'v1_0.message_annotations'{content = [_ | _] = MA}},
                                  {{pos, End}, _} | _], Payload, Msg) ->
    case rabbit_feature_flags:is_enabled('rabbitmq_5.0.0', non_blocking) of
        true ->
            MASection = binary_part(Payload, Pos, End - Pos),
            Msg#msg_body_encoded{message_annotations = {MA, MASection}};
        _ ->
            Msg
    end;
with_message_annotations_section([{{pos, _}, _} | _], _Payload, Msg) ->
    Msg;
with_message_annotations_section([_ | Sections], Payload, Msg) ->
    with_message_annotations_section(Sections, Payload, Msg);
with_message_annotations_section([], _Payload, Msg) ->
    Msg.

update_header_from_anns(undefined, Anns) ->
    Durable = maps:get(?ANN_DURABLE, Anns, true),
    Header = #'v1_0.header'{durable = Durable},
    update_header_from_anns(Header, Anns);
update_header_from_anns(Header, Anns) ->
    DeliveryCount = case Anns of
                        #{delivery_count := C} -> C;
                        _ -> 0
                    end,
    Redelivered = case Anns of
                      #{redelivered := R} -> R;
                      _ -> false
                  end,
    FirstAcq = not Redelivered andalso
               DeliveryCount =:= 0 andalso
               not is_map_key(deaths, Anns),
    Header#'v1_0.header'{first_acquirer = FirstAcq,
                         delivery_count = {uint, DeliveryCount}}.

encode_deaths(Deaths) ->
    lists:map(
      fun({{Queue, Reason},
           #death{exchange = Exchange,
                  routing_keys = RoutingKeys,
                  count = Count,
                  anns = Anns = #{first_time := FirstTime,
                                  last_time := LastTime}}}) ->
              RKeys = [{utf8, Rk} || Rk <- RoutingKeys],
              Map0 = [
                      {{symbol, <<"queue">>}, {utf8, Queue}},
                      {{symbol, <<"reason">>}, {symbol, atom_to_binary(Reason)}},
                      {{symbol, <<"count">>}, {ulong, Count}},
                      {{symbol, <<"first-time">>}, {timestamp, FirstTime}},
                      {{symbol, <<"last-time">>}, {timestamp, LastTime}},
                      {{symbol, <<"exchange">>}, {utf8, Exchange}},
                      {{symbol, <<"routing-keys">>}, {array, utf8, RKeys}}
                     ],
              Map = case Anns of
                        #{ttl := Ttl} ->
                            [{{symbol, <<"ttl">>}, {uint, Ttl}} | Map0];
                        _ ->
                            Map0
                    end,
              {map, Map}
      end, Deaths).

essential_properties(#msg_body_encoded{} = Msg, new) ->
    Durable = get_property(durable, Msg),
    Priority = get_property(priority, Msg),
    Timestamp = get_property(timestamp, Msg),
    Ttl = get_property(ttl, Msg),
    Anns0 = #{?ANN_DURABLE => Durable},
    Anns = maps_put_truthy(
             ?ANN_PRIORITY, Priority,
             maps_put_truthy(
               ?ANN_TIMESTAMP, Timestamp,
               maps_put_truthy(
                 ttl, Ttl,
                 Anns0))),
    Anns;
essential_properties(#msg_body_encoded{message_annotations = MA} = Msg, recover) ->
    Anns0 = essential_properties(Msg, new),
    case MA of
        [] ->
            Anns0;
        _ ->
            {Exchange, RoutingKey, CC, ReceivedTime} =
                recoverable_annotations(MA, undefined, undefined, undefined, undefined),
            Anns1 = case Exchange of
                        {utf8, X} ->
                            Anns0#{?ANN_EXCHANGE => X};
                        _ ->
                            Anns0
                    end,
            Anns = case ReceivedTime of
                       {timestamp, Ts} ->
                           Anns1#{?ANN_RECEIVED_AT_TIMESTAMP => Ts};
                       _ ->
                           Anns1
                   end,
            CCs = case CC of
                      {list, L} ->
                          [V || {_T, V} <- L, is_binary(V)];
                      _ ->
                          []
                  end,
            RKeys = case RoutingKey of
                        {utf8, Key} ->
                            [Key | CCs];
                        _ ->
                            CCs
                    end,
            case RKeys of
                [] ->
                    Anns;
                _ ->
                    Anns#{?ANN_ROUTING_KEYS => RKeys}
            end
    end.

recoverable_annotations([], X, RKey, CC, Ts) ->
    {X, RKey, CC, Ts};
recoverable_annotations([{{symbol, <<"x-exchange">>}, V} | Rest], undefined, RKey, CC, Ts) ->
    recoverable_annotations(Rest, V, RKey, CC, Ts);
recoverable_annotations([{{symbol, <<"x-routing-key">>}, V} | Rest], X, undefined, CC, Ts) ->
    recoverable_annotations(Rest, X, V, CC, Ts);
recoverable_annotations([{{symbol, <<"x-cc">>}, V} | Rest], X, RKey, undefined, Ts) ->
    recoverable_annotations(Rest, X, RKey, V, Ts);
recoverable_annotations([{{symbol, <<"x-opt-rabbitmq-received-time">>}, V} | Rest],
                        X, RKey, CC, undefined) ->
    recoverable_annotations(Rest, X, RKey, CC, V);
recoverable_annotations([_ | Rest], X, RKey, CC, Ts) ->
    recoverable_annotations(Rest, X, RKey, CC, Ts).
