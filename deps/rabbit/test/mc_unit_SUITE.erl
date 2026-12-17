-module(mc_unit_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("rabbit_common/include/rabbit_framing.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp10_common/include/amqp10_framing.hrl").
-include_lib("rabbit/include/mc.hrl").

%%%===================================================================
%%% Common Test callbacks
%%%===================================================================

all() ->
    [
     {group, tests},
     {group, encoded_message_annotations}
    ].

groups() ->
    [
     {tests, [shuffle], all_tests()},
     {encoded_message_annotations, [shuffle],
      [amqp_encoded_message_annotations,
       amqp_encoded_message_annotations_encodings,
       amqp_encoded_message_annotations_map_size,
       amqp_encoded_message_annotations_omitted]}
    ].

all_tests() ->
    [
     mc_util_uuid_to_urn_roundtrip,
     mc_util_urn_string_to_uuid_rejects_non_hex_body,
     mc_util_urn_string_to_uuid_rejects_wrong_dash_placement,
     amqpl_defaults,
     amqpl_compat,
     amqpl_table_x_header,
     amqpl_stream_filter_value,
     amqpl_table_x_header_array_of_tbls,
     amqpl_death_records,
     is_death_cycle,
     amqpl_amqp_bin_amqpl,
     amqpl_cc_amqp_bin_amqpl,
     amqp_amqpl_amqp_uuid_correlation_id,
     amqp_amqpl,
     amqp_amqpl_message_id_ulong,
     amqp_amqpl_amqp_message_id_uuid,
     amqp_amqpl_message_id_large,
     amqp_amqpl_message_id_binary,
     amqp_amqpl_message_id_out_of_spec_type_dropped,
     amqp_amqpl_properties_out_of_spec_type_dropped,
     amqp_amqpl_properties_wrong_2_tuple_type_dropped,
     amqp_amqpl_header_out_of_spec_type_dropped,
     amqp_amqpl_unsupported_values_not_converted,
     amqp_amqpl_long_key_in_nested_map_dropped,
     amqp_amqpl_long_key_in_nested_map_in_list_dropped,
     amqp_amqpl_as_is_in_nested_map_in_list_dropped,
     amqp_amqpl_bare_atom_map_key_dropped,
     amqp_amqpl_bare_atom_map_key_in_list_dropped,
     amqp_amqpl_as_is_in_list_in_list_dropped,
     amqp_amqpl_array_nested_in_list_converted,
     amqp_amqpl_char_uuid_top_level_dropped,
     amqp_amqpl_char_uuid_described_nested_in_map_dropped,
     amqp_amqpl_char_uuid_described_nested_in_list_dropped,
     amqp_amqpl_uuid_map_key_dropped,
     amqp_amqpl_binary_map_key_dropped,
     amqp_amqpl_ulong_in_list_converted,
     amqp_amqpl_x_cc_unconvertible_value_dropped,
     amqp_null_and_described_annotations,
     amqp_init_from_stream_duplicate_annotations,
     amqp_init_from_stream_x_cc,
     amqpl_amqp_decimal,
     mc_amqpl_is_convertible,
     mc_amqpl_is_representable,
     mc_amqpl_is_representable_nested,
     amqp_amqpl_malformed_x_opt_deaths_dropped,
     amqp_to_amqpl_data_body,
     amqp_to_amqpl_data_body_footer_not_parsed,
     amqp_amqpl_amqp_bodies,
     amqpl_amqp_type_body_shapes,
     amqpl_amqp_type_invalid_payload,
     amqpl_invalid_expiration,
     amqpl_to_amqp_invalid_expiration,
     amqp_x_headers,
     amqpl_x_headers
    ].

init_per_suite(Config) ->
    ok = meck:new(rabbit_feature_flags, [no_link]),
    Config.

end_per_suite(_Config) ->
    ok = meck:unload(rabbit_feature_flags).

init_per_testcase(_TestCase, Config) ->
    ok = meck:expect(rabbit_feature_flags, is_enabled,
                     fun('rabbitmq_5.0.0', non_blocking) -> true end),
    Config.

%%%===================================================================
%%% Test cases
%%%===================================================================

amqpl_stream_filter_value(_Config) ->
    StreamMessage = fun(Headers) ->
                            Content = #content{properties = #'P_basic'{headers = Headers},
                                               payload_fragments_rev = [<<"data">>]},
                            rabbit_stream_queue:stream_message(
                              mc:init(mc_amqpl, Content, annotations()))
                    end,
    ?assertMatch({<<"apple">>, _},
                 StreamMessage([{<<"x-stream-filter-value">>, longstr, <<"apple">>}])),
    ?assertNotMatch({_, _},
                    StreamMessage([{<<"x-stream-filter-value">>, long, 42}])),
    ?assertNotMatch({_, _},
                    StreamMessage([{<<"x-stream-filter-value">>, bool, true}])),
    ok.

amqpl_defaults(_Config) ->
    Props = #'P_basic'{},
    Payload = [<<"data">>],
    Content = #content{properties = Props,
                       payload_fragments_rev = Payload},
    Msg = mc:init(mc_amqpl, Content, annotations()),

    ?assertEqual(undefined, mc:priority(Msg)),
    ?assertEqual(false, mc:is_persistent(Msg)),
    ?assertEqual(undefined, mc:timestamp(Msg)),
    ?assertEqual(undefined, mc:correlation_id(Msg)),
    ?assertEqual(undefined, mc:message_id(Msg)),
    ?assertEqual(undefined, mc:ttl(Msg)),
    ?assertEqual(undefined, mc:x_header("x-fruit", Msg)),

    ok.

amqpl_compat(_Config) ->
    Props = #'P_basic'{content_type = <<"text/plain">>,
                       content_encoding = <<"gzip">>,
                       headers = [{<<"a-stream-offset">>, long, 99},
                                  {<<"a-string">>, longstr, <<"a string">>},
                                  {<<"a-bool">>, bool, false},
                                  {<<"a-unsignedbyte">>, unsignedbyte, 1},
                                  {<<"a-unsignedshort">>, unsignedshort, 1},
                                  {<<"a-unsignedint">>, unsignedint, 1},
                                  {<<"a-signedint">>, signedint, 1},
                                  {<<"a-timestamp">>, timestamp, 1},
                                  {<<"a-double">>, double, 1.0},
                                  {<<"a-float">>, float, 1.0},
                                  {<<"a-void">>, void, undefined},
                                  {<<"a-binary">>, binary, <<"data">>},
                                  {<<"x-stream-filter">>, longstr, <<"apple">>}
                                 ],
                       delivery_mode = 1,
                       priority = 98,
                       correlation_id = <<"corr">> ,
                       reply_to = <<"reply-to">>,
                       expiration = <<"1">>,
                       message_id = <<"msg-id">>,
                       timestamp = 99,
                       type = <<"45">>,
                       user_id = <<"banana">>,
                       app_id = <<"rmq">>
                      },
    Payload = [<<"data">>],
    Content = #content{properties = Props,
                       payload_fragments_rev = Payload},

    XName = <<"exch">>,
    RoutingKey = <<"apple">>,
    {ok, Msg00} = rabbit_basic:message_no_id(XName, RoutingKey, Content),

    %% Quorum queues set the AMQP 1.0 specific annotation delivery_count.
    %% This should be a no-op for mc_compat.
    Msg0 = mc:set_annotation(delivery_count, 1, Msg00),
    %% However, annotation x-delivery-count has a meaning for mc_compat messages.
    Msg = mc:set_annotation(<<"x-delivery-count">>, 2, Msg0),
    ?assertEqual({long, 2}, mc:x_header(<<"x-delivery-count">>, Msg)),

    ?assertEqual(98, mc:priority(Msg)),
    ?assertEqual(false, mc:is_persistent(Msg)),
    ?assertEqual(99000, mc:timestamp(Msg)),
    ?assertEqual({utf8, <<"corr">>}, mc:correlation_id(Msg)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(Msg)),
    ?assertEqual(1, mc:ttl(Msg)),
    ?assertEqual({utf8, <<"apple">>}, mc:x_header(<<"x-stream-filter">>, Msg)),

    RoutingHeaders = mc:routing_headers(Msg, []),
    ?assertMatch(#{<<"a-binary">> := <<"data">>,
                   <<"a-bool">> := false,
                   <<"a-double">> := 1.0,
                   <<"a-float">> := 1.0,
                   <<"a-signedint">> := 1,
                   <<"a-stream-offset">> := 99,
                   <<"a-string">> := <<"a string">>,
                   <<"a-timestamp">> := 1000,
                   <<"a-unsignedbyte">> := 1,
                   <<"a-unsignedint">> := 1,
                   <<"a-unsignedshort">> := 1,
                   <<"a-void">> := undefined}, RoutingHeaders),
    RoutingHeadersX = mc:routing_headers(Msg, [x_headers]),
    ?assertMatch(#{<<"a-binary">> := <<"data">>,
                   <<"a-bool">> := false,
                   <<"a-double">> := 1.0,
                   <<"a-float">> := 1.0,
                   <<"a-signedint">> := 1,
                   <<"a-stream-offset">> := 99,
                   <<"a-string">> := <<"a string">>,
                   <<"a-timestamp">> := 1000,
                   <<"a-unsignedbyte">> := 1,
                   <<"a-unsignedint">> := 1,
                   <<"a-unsignedshort">> := 1,
                   <<"a-void">> := undefined,
                   <<"x-stream-filter">> := <<"apple">>}, RoutingHeadersX),
    ok.

amqpl_table_x_header(_Config) ->
    Tbl = [{<<"type">>, longstr, <<"apple">>},
           {<<"count">>, long, 99}],

    Props = #'P_basic'{headers = [
                                  {<<"x-fruit">>, table, Tbl},
                                  {<<"fruit">>, table, Tbl}
                                 ]},
    Payload = [<<"data">>],
    Content = #content{properties = Props,
                       payload_fragments_rev = Payload},
    Msg = mc:init(mc_amqpl, Content, annotations()),

    %% x-header values come back AMQP 1.0 ish formatted
    ?assertMatch({map,
                  [{{symbol, <<"type">>}, {utf8, <<"apple">>}},
                   {{symbol, <<"count">>}, {long, 99}}]},
                 mc:x_header(<<"x-fruit">>, Msg)),
    %% non x-headers should not show up
    % ?assertEqual(undefined, mc:x_header(<<"fruit">>, Msg)),

    ?assertMatch(#{<<"fruit">> := _,
                   <<"x-fruit">> := _},
                 mc:routing_headers(Msg, [x_headers])),

    ok.

amqpl_table_x_header_array_of_tbls(_Config) ->
    Tbl1 = [{<<"type">>, longstr, <<"apple">>},
            {<<"count">>, long, 99}],
    Tbl2 = [{<<"type">>, longstr, <<"orange">>},
            {<<"count">>, long, 45}],
    Props = #'P_basic'{headers = [
                                  {<<"x-fruit">>, array, [{table, Tbl1},
                                                          {table, Tbl2}]}
                                 ]},
    Payload = [<<"data">>],
    Content = #content{properties = Props,
                       payload_fragments_rev = Payload},
    Msg = mc:init(mc_amqpl, Content, annotations()),
    ?assertMatch({list,
                  [{map,
                    [{{symbol, <<"type">>}, {utf8, <<"apple">>}},
                     {{symbol, <<"count">>}, {long, 99}}]},
                   {map,
                    [{{symbol, <<"type">>}, {utf8, <<"orange">>}},
                     {{symbol, <<"count">>}, {long, 45}}]}
                  ]},
                 mc:x_header(<<"x-fruit">>, Msg)).

amqpl_death_records(_Config) ->
    Content = #content{class_id = 60,
                       properties = #'P_basic'{headers = []},
                       properties_bin = none,
                       payload_fragments_rev = [<<"data">>]},
    Msg0 = mc:prepare(store, mc:init(mc_amqpl, Content, annotations())),

    Msg1 = mc:record_death(rejected, <<"q">>, Msg0),
    ?assertEqual([<<"q">>], mc:death_queue_names(Msg1)),
    ?assertEqual(false, mc:is_death_cycle(<<"q">>, Msg1)),

    #content{properties = #'P_basic'{headers = H1}} = mc:protocol_state(Msg1),
    ?assertMatch({_, array, [_]}, header(<<"x-death">>, H1)),
    ?assertMatch({_, longstr, <<"q">>}, header(<<"x-first-death-queue">>, H1)),
    ?assertMatch({_, longstr, <<"exch">>}, header(<<"x-first-death-exchange">>, H1)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"x-first-death-reason">>, H1)),
    ?assertMatch({_, longstr, <<"q">>}, header(<<"x-last-death-queue">>, H1)),
    ?assertMatch({_, longstr, <<"exch">>}, header(<<"x-last-death-exchange">>, H1)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"x-last-death-reason">>, H1)),
    {_, array, [{table, T1}]} = header(<<"x-death">>, H1),
    ?assertMatch({_, long, 1}, header(<<"count">>, T1)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"reason">>, T1)),
    ?assertMatch({_, longstr, <<"q">>}, header(<<"queue">>, T1)),
    ?assertMatch({_, longstr, <<"exch">>}, header(<<"exchange">>, T1)),
    ?assertMatch({_, timestamp, _}, header(<<"time">>, T1)),
    ?assertMatch({_, array, [{longstr, <<"apple">>}]}, header(<<"routing-keys">>, T1)),

    %% 2nd dead letter, e.g. an expired reason
    Msg2 = mc:record_death(expired, <<"dead letter queue">>, Msg1),
    #content{properties = #'P_basic'{headers = H2}} = mc:protocol_state(Msg2),
    %% We expect deaths to be ordered by recency
    {_, array, [{table, T2a}, {table, T2b}]} = header(<<"x-death">>, H2),
    ?assertMatch({_, longstr, <<"dead letter queue">>}, header(<<"queue">>, T2a)),
    ?assertMatch({_, longstr, <<"q">>}, header(<<"queue">>, T2b)),
    ok.

is_death_cycle(_Config) ->
    Content = #content{class_id = 60,
                       properties = #'P_basic'{headers = []},
                       properties_bin = none,
                       payload_fragments_rev = [<<"data">>]},
    Msg0 = mc:prepare(store, mc:init(mc_amqpl, Content, annotations())),

    %% Test the followig topology:
    %% Q1 --rejected--> Q2 --expired--> Q3 --expired-->
    %% Q1 --rejected--> Q2 --expired--> Q3

    Msg1 = mc:record_death(rejected, <<"q1">>, Msg0),
    ?assertNot(mc:is_death_cycle(<<"q1">>, Msg1),
               "A queue that dead letters to itself due to rejected is not considered a cycle."),
    ?assertNot(mc:is_death_cycle(<<"q2">>, Msg1)),
    ?assertNot(mc:is_death_cycle(<<"q3">>, Msg1)),

    Msg2 = mc:record_death(expired, <<"q2">>, Msg1),
    ?assertNot(mc:is_death_cycle(<<"q1">>, Msg2)),
    ?assert(mc:is_death_cycle(<<"q2">>, Msg2),
            "A queue that dead letters to itself due to expired is considered a cycle."),
    ?assertNot(mc:is_death_cycle(<<"q3">>, Msg2)),

    Msg3 = mc:record_death(expired, <<"q3">>, Msg2),
    ?assertNot(mc:is_death_cycle(<<"q1">>, Msg3)),
    ?assert(mc:is_death_cycle(<<"q2">>, Msg3)),
    ?assert(mc:is_death_cycle(<<"q3">>, Msg3)),

    Msg4 = mc:record_death(rejected, <<"q1">>, Msg3),
    ?assertNot(mc:is_death_cycle(<<"q1">>, Msg4)),
    ?assertNot(mc:is_death_cycle(<<"q2">>, Msg4)),
    ?assertNot(mc:is_death_cycle(<<"q3">>, Msg4)),

    Msg5 = mc:record_death(expired, <<"q2">>, Msg4),
    ?assertNot(mc:is_death_cycle(<<"q1">>, Msg5)),
    ?assert(mc:is_death_cycle(<<"q2">>, Msg5)),
    ?assertNot(mc:is_death_cycle(<<"q3">>, Msg5)),

    DeathQsOrderedByRecency = [<<"q2">>, <<"q1">>, <<"q3">>],
    ?assertEqual(DeathQsOrderedByRecency, mc:death_queue_names(Msg5)),

    #content{properties = #'P_basic'{headers = H}} = mc:protocol_state(Msg5),
    ?assertMatch({_, longstr, <<"q1">>}, header(<<"x-first-death-queue">>, H)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"x-first-death-reason">>, H)),
    ?assertMatch({_, longstr, <<"q2">>}, header(<<"x-last-death-queue">>, H)),
    ?assertMatch({_, longstr, <<"expired">>}, header(<<"x-last-death-reason">>, H)),

    %% We expect the array to be ordered by recency.
    {_, array, [{table, T1}, {table, T2}, {table, T3}]} = header(<<"x-death">>, H),

    ?assertMatch({_, longstr, <<"q2">>}, header(<<"queue">>, T1)),
    ?assertMatch({_, longstr, <<"expired">>}, header(<<"reason">>, T1)),
    ?assertMatch({_, long, 2}, header(<<"count">>, T1)),

    ?assertMatch({_, longstr, <<"q1">>}, header(<<"queue">>, T2)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"reason">>, T2)),
    ?assertMatch({_, long, 2}, header(<<"count">>, T2)),

    ?assertMatch({_, longstr, <<"q3">>}, header(<<"queue">>, T3)),
    ?assertMatch({_, longstr, <<"expired">>}, header(<<"reason">>, T3)),
    ?assertMatch({_, long, 1}, header(<<"count">>, T3)).

header(K, H) ->
    rabbit_basic:header(K, H).

amqpl_amqp_bin_amqpl(_Config) ->
    %% incoming amqpl converted to amqp, serialized / deserialized then converted
    %% back to amqpl.
    %% simulates a legacy message published then consumed to a stream
    String5k = binary:copy(<<"x">>, 5000),
    Props = #'P_basic'{
               content_type = <<"text/plain">>,
               content_encoding = <<"gzip">>,
               headers = [{<<"a-stream-offset">>, long, 99},
                          {<<"a-string">>, longstr, <<"a string">>},
                          {<<"a-very-long-string">>, longstr, String5k},
                          {<<"a-bool">>, bool, false},
                          {<<"a-unsignedbyte">>, unsignedbyte, 1},
                          {<<"a-unsignedshort">>, unsignedshort, 1},
                          {<<"a-unsignedint">>, unsignedint, 1},
                          {<<"a-signedint">>, signedint, 1},
                          {<<"a-timestamp">>, timestamp, 1},
                          {<<"a-double">>, double, 1.0},
                          {<<"a-float">>, float, 1.0},
                          {<<"a-void">>, void, undefined},
                          {<<"a-binary">>, binary, <<"data">>},
                          {<<"a-array">>, array, [{long, 1}, {long, 2}]},
                          {<<"x-stream-filter">>, longstr, <<"apple">>}
                         ],
               delivery_mode = 2,
               priority = 98,
               correlation_id = <<"corr">> ,
               reply_to = <<"reply/to">>,
               expiration = <<"1">>,
               message_id = <<"msg-id">>,
               timestamp = 99,
               type = <<"45">>,
               user_id = <<"banana">>,
               app_id = <<"rmq">>
              },
    Content = #content{properties = Props,
                       payload_fragments_rev = [<<"data">>]},
    Msg0 = mc:init(mc_amqpl, Content, annotations()),

    ok = persistent_term:put(
           message_interceptors,
           [{rabbit_msg_interceptor_timestamp, #{incoming => true,
                                                 overwrite => false}}]),
    Msg = rabbit_msg_interceptor:intercept_incoming(Msg0, #{}),

    ?assertEqual(<<"exch">>, mc:exchange(Msg)),
    ?assertEqual([<<"apple">>], mc:routing_keys(Msg)),
    ?assertEqual(98, mc:priority(Msg)),
    ?assertEqual(true, mc:is_persistent(Msg)),
    ?assertEqual(99000, mc:timestamp(Msg)),
    ?assertEqual({utf8, <<"corr">>}, mc:correlation_id(Msg)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(Msg)),
    ?assertEqual(1, mc:ttl(Msg)),
    ?assertEqual({utf8, <<"apple">>}, mc:x_header(<<"x-stream-filter">>, Msg)),
    ReceivedTs = mc:get_annotation(rts, Msg),
    ?assert(is_integer(ReceivedTs)),

    %% array type non x-headers cannot be converted into amqp
    RoutingHeaders = maps:remove(<<"a-array">>, mc:routing_headers(Msg, [])),

    %% roundtrip to binary
    Msg10Pre = mc:convert(mc_amqp, Msg),
    Payload = iolist_to_binary(mc:protocol_state(Msg10Pre)),
    Msg10 = mc_amqp:init_from_stream(Payload, #{}),

    %% mc annotations should be recovered when reading from a stream.
    ?assertEqual(<<"exch">>, mc:exchange(Msg10)),
    ?assertEqual([<<"apple">>], mc:routing_keys(Msg10)),
    ?assertEqual(ReceivedTs, mc:get_annotation(rts, Msg10)),

    ?assertMatch(#{<<"x-exchange">> := {utf8, <<"exch">>},
                   <<"x-routing-key">> := {utf8, <<"apple">>},
                   <<"x-opt-rabbitmq-received-time">> := {timestamp, ReceivedTs}},
                 mc:x_headers(Msg10)),
    ?assertEqual(98, mc:priority(Msg10)),
    ?assertEqual(true, mc:is_persistent(Msg10)),
    ?assertEqual(99000, mc:timestamp(Msg10)),
    ?assertEqual({utf8, <<"corr">>}, mc:correlation_id(Msg10)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(Msg10)),
    ?assertEqual(1, mc:ttl(Msg10)),
    ?assertEqual({utf8, <<"apple">>}, mc:x_header(<<"x-stream-filter">>, Msg10)),
    %% at this point the type is now present as a message annotation
    ?assertEqual({utf8, <<"45">>}, mc:x_header(<<"x-basic-type">>, Msg10)),
    ?assertEqual(RoutingHeaders, mc:routing_headers(Msg10, [])),

    Sections = amqp10_framing:decode_bin(Payload),
    [
     #'v1_0.header'{} = Hdr10,
     #'v1_0.message_annotations'{},
     #'v1_0.properties'{} = Props10,
     #'v1_0.application_properties'{content = AP10}
     | _] = Sections,

    ?assertMatch(#'v1_0.header'{durable = true,
                                ttl = {uint, 1},
                                priority = {ubyte, 98}},
                 Hdr10),
    ?assertMatch(#'v1_0.properties'{content_encoding = {symbol, <<"gzip">>},
                                    content_type = {symbol, <<"text/plain">>},
                                    reply_to = {utf8, <<"/queues/reply%2Fto">>},
                                    creation_time = {timestamp, 99000},
                                    user_id = {binary, <<"banana">>},
                                    group_id = {utf8, <<"rmq">>}
                                   },
                 Props10),

    Get = fun(K, AP) -> amqp_map_get(utf8(K), AP) end,


    ?assertEqual({long, 99}, Get(<<"a-stream-offset">>, AP10)),
    ?assertEqual({utf8, <<"a string">>}, Get(<<"a-string">>, AP10)),
    %% We expect that a very long string is not scanned for valid UTF-8
    %% and instead directly turned into a binary.
    ?assertEqual({binary, String5k}, Get(<<"a-very-long-string">>, AP10)),
    ?assertEqual(false, Get(<<"a-bool">>, AP10)),
    ?assertEqual({ubyte, 1}, Get(<<"a-unsignedbyte">>, AP10)),
    ?assertEqual({ushort, 1}, Get(<<"a-unsignedshort">>, AP10)),
    ?assertEqual({uint, 1}, Get(<<"a-unsignedint">>, AP10)),
    ?assertEqual({int, 1}, Get(<<"a-signedint">>, AP10)),
    ?assertEqual({timestamp, 1000}, Get(<<"a-timestamp">>, AP10)),
    ?assertEqual({double, 1.0}, Get(<<"a-double">>, AP10)),
    ?assertEqual({float, 1.0}, Get(<<"a-float">>, AP10)),
    ?assertEqual(undefined, Get(<<"a-void">>, AP10)),
    ?assertEqual({binary, <<"data">>}, Get(<<"a-binary">>, AP10)),
    %% x-headers do not go into app props
    ?assertEqual(undefined, Get(<<"x-stream-filter">>, AP10)),
    %% arrays are not converted
    ?assertEqual(undefined, Get(<<"a-array">>, AP10)),
    %% assert properties

    MsgL2 = mc:convert(mc_amqpl, Msg10),

    ?assertEqual(98, mc:priority(MsgL2)),
    ?assertEqual(true, mc:is_persistent(MsgL2)),
    ?assertEqual(99000, mc:timestamp(MsgL2)),
    ?assertEqual({utf8, <<"corr">>}, mc:correlation_id(MsgL2)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(MsgL2)),
    ?assertEqual(1, mc:ttl(MsgL2)),
    ?assertEqual({utf8, <<"apple">>}, mc:x_header(<<"x-stream-filter">>, MsgL2)),
    ?assertEqual(ReceivedTs, mc:get_annotation(rts, MsgL2)),
    RoutingHeaders2 = mc:routing_headers(MsgL2, []),
    ?assertEqual(RoutingHeaders,
                 maps:remove(<<"timestamp_in_ms">>, RoutingHeaders2)),

    #content{properties = #'P_basic'{reply_to = ReplyTo}} = mc:protocol_state(MsgL2),
    ?assertEqual(<<"reply/to">>, ReplyTo),

    ok = persistent_term:put(message_interceptors, []).

amqpl_cc_amqp_bin_amqpl(_Config) ->
    Headers = [{<<"CC">>, array, [{longstr, <<"q1">>},
                                  {longstr, <<"q2">>}]}],
    Props = #'P_basic'{headers = Headers},
    Content = #content{properties = Props,
                       payload_fragments_rev = [<<"data">>]},
    X = rabbit_misc:r(<<"/">>, exchange, <<"exch">>),
    {ok, Msg} = mc_amqpl:message(X, <<"apple">>, Content, #{}),

    RoutingKeys =  [<<"apple">>, <<"q1">>, <<"q2">>],
    ?assertEqual(RoutingKeys, mc:routing_keys(Msg)),

    Msg10Pre = mc:convert(mc_amqp, Msg),
    Sections = iolist_to_binary(mc:protocol_state(Msg10Pre)),
    Msg10 = mc:init(mc_amqp, Sections, #{}),
    ?assertMatch(#{<<"x-exchange">> := {utf8, <<"exch">>},
                   <<"x-routing-key">> := {utf8, <<"apple">>},
                   <<"x-cc">> := {list, [{utf8, <<"q1">>},
                                         {utf8, <<"q2">>}]}},
                 mc:x_headers(Msg10)),

    %% Here, we simulate what rabbit_stream_queue does:
    Msg10b = mc:set_annotation(?ANN_EXCHANGE, <<"exch">>, Msg10),
    Msg10c = mc:set_annotation(?ANN_ROUTING_KEYS, [<<"apple">>, <<"q1">>, <<"q2">>], Msg10b),

    MsgL2 = mc:convert(mc_amqpl, Msg10c),
    ?assertEqual(RoutingKeys, mc:routing_keys(MsgL2)),
    ?assertMatch(#content{properties = #'P_basic'{headers = Headers}},
                 mc:protocol_state(MsgL2)).

thead2(T, Value) ->
    {symbol(atom_to_binary(T)), {T, Value}}.

thead2(K, T, Value) ->
    {symbol(atom_to_binary(K)), {T, Value}}.

thead(T, Value) ->
    {utf8(atom_to_binary(T)), {T, Value}}.

mc_util_uuid_to_urn_roundtrip(_Config) ->
    %% roundtrip uuid test
    UUID = <<88,184,103,176,129,81,31,86,27,212,115,34,152,7,253,96>>,
    S = mc_util:uuid_to_urn_string(UUID),
    ?assertEqual(<<"urn:uuid:58b867b0-8151-1f56-1bd4-73229807fd60">>, S),
    ?assertEqual({ok, UUID}, mc_util:urn_string_to_uuid(S)),
    %% RFC 4122 requires readers to accept upper case hex
    ?assertEqual({ok, UUID},
                 mc_util:urn_string_to_uuid(
                   <<"urn:uuid:58B867B0-8151-1F56-1BD4-73229807FD60">>)),
    ok.

%% Only the `urn:uuid:` prefix and the 36-byte body length were checked, so
%% a non-hex body reached `binary:decode_hex/1`, which raises badarg.
mc_util_urn_string_to_uuid_rejects_non_hex_body(_Config) ->
    NotHexBody = <<"zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz">>,
    ?assertEqual(36, byte_size(NotHexBody)),
    ?assertEqual({error, not_urn_string},
                 mc_util:urn_string_to_uuid(<<"urn:uuid:", NotHexBody/binary>>)),
    %% dashes in the wrong places, leaving segments `binary:decode_hex/1` rejects
    OddSegmentBody = <<"abcdefg-1234-5678-9abc-def0123456789">>,
    ?assertEqual(36, byte_size(OddSegmentBody)),
    ?assertEqual({error, not_urn_string},
                 mc_util:urn_string_to_uuid(<<"urn:uuid:", OddSegmentBody/binary>>)),
    ok.

%% `binary:decode_hex/1` doesn't care where the dashes are, so a 36-byte body
%% with misplaced dashes used to decode to a wrong-sized binary and reach the
%% AMQP 1.0 encoder, which requires a uuid to be exactly 16 bytes.
mc_util_urn_string_to_uuid_rejects_wrong_dash_placement(_Config) ->
    %% no dashes at all: decodes to 18 bytes
    NoDashes = binary:copy(<<"a">>, 36),
    ?assertEqual({error, not_urn_string},
                 mc_util:urn_string_to_uuid(<<"urn:uuid:", NoDashes/binary>>)),
    AllDashes = binary:copy(<<"-">>, 36),
    ?assertEqual({error, not_urn_string},
                 mc_util:urn_string_to_uuid(<<"urn:uuid:", AllDashes/binary>>)),
    %% 32 hex characters and 4 dashes, but grouped 16-4-16
    HexHalf = binary:copy(<<"a">>, 16),
    ClusteredDashes = <<HexHalf/binary, "----", HexHalf/binary>>,
    ?assertEqual(36, byte_size(ClusteredDashes)),
    ?assertEqual({error, not_urn_string},
                 mc_util:urn_string_to_uuid(<<"urn:uuid:", ClusteredDashes/binary>>)),
    ok.

do_n(0, _) ->
    ok;
do_n(N, Fun) ->
    Fun(),
    do_n(N -1, Fun).

amqp_amqpl_unsupported_values_not_converted(_Config) ->
    LongKey = binary:copy(<<"a">>, 256),
    UTF8Key = <<"I am a 🐰"/utf8>>,
    APC = [
           {{utf8, <<"area">>}, {utf8, <<"East Sussex">>}},
           {{utf8, LongKey}, {utf8, <<"apple">>}},
           {{utf8, UTF8Key}, {utf8, <<"dog">>}}
          ],
    AP =  #'v1_0.application_properties'{content = APC},

    %% invalid utf8
    UserId = <<0, "banana"/utf8>>,
    ?assertEqual(false, mc_util:is_valid_shortstr(UserId)),

    P = #'v1_0.properties'{user_id = {binary, UserId}},
    D =  #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{user_id = undefined,
                                     headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, longstr, <<"East Sussex">>}, header(<<"area">>, HL)),
    ?assertMatch(undefined, header(LongKey, HL)),
    %% RabbitMQ does not validate that keys are ascii as per spec
    %% that's ok after all who really cares?
    ok.

amqp_amqpl_long_key_in_nested_map_dropped(_Config) ->
    LongKey = binary:copy(<<"b">>, 256),
    NestedMap = {map, [{{utf8, <<"short">>}, {utf8, <<"ok">>}},
                        {{utf8, LongKey}, {utf8, <<"nope">>}}]},
    APC = [
           {{utf8, <<"area">>}, {utf8, <<"East Sussex">>}},
           {{utf8, <<"nested">>}, NestedMap}
          ],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, longstr, <<"East Sussex">>}, header(<<"area">>, HL)),
    {_, table, Nested} = header(<<"nested">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertMatch(undefined, header(LongKey, Nested)),
    ok.

amqp_amqpl_long_key_in_nested_map_in_list_dropped(_Config) ->
    LongKey = binary:copy(<<"b">>, 256),
    NestedMap = {map, [{{utf8, <<"short">>}, {utf8, <<"ok">>}},
                        {{utf8, LongKey}, {utf8, <<"nope">>}}]},
    APC = [{{utf8, <<"list">>}, {list, [NestedMap]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, array, [{table, Nested}]} = header(<<"list">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertMatch(undefined, header(LongKey, Nested)),
    ok.

amqp_amqpl_as_is_in_nested_map_in_list_dropped(_Config) ->
    %% amqp10_framing cannot encode a decimal32, so the map { "k" =>
    %% decimal32(0) } nested inside a list is built by hand, following the
    %% AMQP 1.0 primitive and compound encodings directly.
    Decimal32 = <<16#74, 0, 0, 0, 0>>,
    KeyBin = <<16#a1, 1, "k">>,
    MapContents = <<KeyBin/binary, Decimal32/binary>>,
    MapBin = <<16#c1, (byte_size(MapContents) + 1), 2, MapContents/binary>>,
    ListBin = <<16#c0, (byte_size(MapBin) + 1), 1, MapBin/binary>>,
    APKey = <<16#a1, 4, "list">>,
    APContents = <<APKey/binary, ListBin/binary>>,
    APMap = <<16#c1, (byte_size(APContents) + 1), 2, APContents/binary>>,
    AP = <<0, 16#53, 16#74, APMap/binary>>,
    D = #'v1_0.data'{content = <<"data">>},
    Payload = <<AP/binary, (serialize_sections([D]))/binary>>,

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, array, [{table, []}]}, header(<<"list">>, HL)),
    ok.

amqp_amqpl_bare_atom_map_key_dropped(_Config) ->
    APC = [{{utf8, <<"m">>}, {map, [{true, {utf8, <<"v">>}},
                                     {{utf8, <<"short">>}, {utf8, <<"ok">>}}]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, table, Nested} = header(<<"m">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertEqual(1, length(Nested)),
    ok.

amqp_amqpl_bare_atom_map_key_in_list_dropped(_Config) ->
    NestedMap = {map, [{true, {utf8, <<"v">>}},
                        {{utf8, <<"short">>}, {utf8, <<"ok">>}}]},
    APC = [{{utf8, <<"list">>}, {list, [NestedMap]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, array, [{table, Nested}]} = header(<<"list">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertEqual(1, length(Nested)),
    ok.

amqp_amqpl_as_is_in_list_in_list_dropped(_Config) ->
    %% amqp10_framing cannot encode a decimal32, so { list => [ list =>
    %% [decimal32(0)] ] } is built by hand.
    Decimal32 = <<16#74, 0, 0, 0, 0>>,
    InnerListBin = <<16#c0, (byte_size(Decimal32) + 1), 1, Decimal32/binary>>,
    OuterListBin = <<16#c0, (byte_size(InnerListBin) + 1), 1, InnerListBin/binary>>,
    APKey = <<16#a1, 4, "list">>,
    APContents = <<APKey/binary, OuterListBin/binary>>,
    APMap = <<16#c1, (byte_size(APContents) + 1), 2, APContents/binary>>,
    AP = <<0, 16#53, 16#74, APMap/binary>>,
    D = #'v1_0.data'{content = <<"data">>},
    Payload = <<AP/binary, (serialize_sections([D]))/binary>>,

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, array, [{array, []}]}, header(<<"list">>, HL)),
    ok.

amqp_amqpl_array_nested_in_list_converted(_Config) ->
    APC = [{{utf8, <<"list">>},
            {list, [{array, utf8, [{utf8, <<"x">>}, {utf8, <<"y">>}]}]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, array, [{array, [{longstr, <<"x">>}, {longstr, <<"y">>}]}]},
                 header(<<"list">>, HL)),
    ok.

%% A described value isn't exercised at this level: an unrecognised
%% descriptor is rejected earlier, by amqp10_framing:decode/1 itself,
%% before mc_amqpl ever sees it (see the nested cases below instead).
amqp_amqpl_char_uuid_top_level_dropped(_Config) ->
    APC = [{{utf8, <<"area">>}, {utf8, <<"East Sussex">>}},
           {{utf8, <<"char">>}, {char, 65}},
           {{utf8, <<"uuid">>}, {uuid, <<0:128>>}}
          ],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, longstr, <<"East Sussex">>}, header(<<"area">>, HL)),
    ?assertMatch(undefined, header(<<"char">>, HL)),
    ?assertMatch(undefined, header(<<"uuid">>, HL)),
    ok.

amqp_amqpl_char_uuid_described_nested_in_map_dropped(_Config) ->
    NestedMap = {map, [{{utf8, <<"char">>}, {char, 65}},
                        {{utf8, <<"uuid">>}, {uuid, <<0:128>>}},
                        {{utf8, <<"described">>},
                         {described, {symbol, <<"my-type">>}, {utf8, <<"v">>}}},
                        {{utf8, <<"short">>}, {utf8, <<"ok">>}}]},
    APC = [{{utf8, <<"nested">>}, NestedMap}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, table, Nested} = header(<<"nested">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertEqual(1, length(Nested)),
    ok.

amqp_amqpl_char_uuid_described_nested_in_list_dropped(_Config) ->
    APC = [{{utf8, <<"list">>},
            {list, [{char, 65},
                    {uuid, <<0:128>>},
                    {described, {symbol, <<"my-type">>}, {utf8, <<"v">>}},
                    {utf8, <<"ok">>}]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, array, [{longstr, <<"ok">>}]}, header(<<"list">>, HL)),
    ok.

amqp_amqpl_uuid_map_key_dropped(_Config) ->
    NestedMap = {map, [{{uuid, <<0:128>>}, {utf8, <<"v">>}},
                        {{utf8, <<"short">>}, {utf8, <<"ok">>}}]},
    APC = [{{utf8, <<"m">>}, NestedMap}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, table, Nested} = header(<<"m">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertEqual(1, length(Nested)),
    ok.

amqp_amqpl_binary_map_key_dropped(_Config) ->
    NestedMap = {map, [{{binary, <<0, 1, 2>>}, {utf8, <<"v">>}},
                        {{utf8, <<"short">>}, {utf8, <<"ok">>}}]},
    APC = [{{utf8, <<"m">>}, NestedMap}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    {_, table, Nested} = header(<<"m">>, HL),
    ?assertMatch({_, longstr, <<"ok">>}, header(<<"short">>, Nested)),
    ?assertEqual(1, length(Nested)),
    ok.

amqp_amqpl_ulong_in_list_converted(_Config) ->
    APC = [{{utf8, <<"list">>}, {list, [{ulong, 42}, {utf8, <<"ok">>}]}}],
    AP = #'v1_0.application_properties'{content = APC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([AP, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, array, [{long, 42}, {longstr, <<"ok">>}]},
                 header(<<"list">>, HL)),
    ok.

amqp_amqpl_x_cc_unconvertible_value_dropped(_Config) ->
    MAC = [{{symbol, <<"x-cc">>}, {char, 65}},
           {{symbol, <<"x-other">>}, {utf8, <<"still-here">>}}],
    M = #'v1_0.message_annotations'{content = MAC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([M, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertEqual(undefined, header(<<"CC">>, HL)),
    ?assertMatch({_, longstr, <<"still-here">>}, header(<<"x-other">>, HL)),
    ok.

amqp_null_and_described_annotations(_Config) ->
    Described = {described, {ulong, 16#77}, {utf8, <<"v">>}},
    MAC = [{{symbol, <<"x-null">>}, null},
           {{symbol, <<"x-described">>}, Described},
           {{symbol, <<"x-other">>}, {utf8, <<"still-here">>}}],
    M = #'v1_0.message_annotations'{content = MAC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([M, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    Sections = amqp10_framing:decode_bin(
                 iolist_to_binary(mc:protocol_state(Msg))),
    [#'v1_0.message_annotations'{content = MAC1}] =
        [S || #'v1_0.message_annotations'{} = S <- Sections],
    ?assertEqual(null, amqp_map_get({symbol, <<"x-null">>}, MAC1)),
    ?assertEqual(Described, amqp_map_get({symbol, <<"x-described">>}, MAC1)),
    ?assertEqual({utf8, <<"still-here">>},
                 amqp_map_get({symbol, <<"x-other">>}, MAC1)),

    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    ?assertMatch({_, void, undefined}, header(<<"x-null">>, HL)),
    ?assertEqual(undefined, header(<<"x-described">>, HL)),
    ?assertMatch({_, longstr, <<"still-here">>}, header(<<"x-other">>, HL)),
    ok.

amqp_init_from_stream_duplicate_annotations(_Config) ->
    MAC = [{{symbol, <<"x-cc">>}, {list, [{utf8, <<"q1">>}]}},
           {{symbol, <<"x-routing-key">>}, {utf8, <<"rk1">>}},
           {{symbol, <<"x-exchange">>}, {utf8, <<"exch1">>}},
           {{symbol, <<"x-opt-rabbitmq-received-time">>}, {timestamp, 1}},
           {{symbol, <<"x-cc">>}, {list, [{utf8, <<"q2">>}]}},
           {{symbol, <<"x-routing-key">>}, {utf8, <<"rk2">>}},
           {{symbol, <<"x-exchange">>}, {utf8, <<"exch2">>}},
           {{symbol, <<"x-opt-rabbitmq-received-time">>}, {timestamp, 2}}],
    M = #'v1_0.message_annotations'{content = MAC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([M, D]),

    Msg = mc_amqp:init_from_stream(Payload, #{}),
    ?assertEqual({list, [{utf8, <<"q1">>}]}, mc:x_header(<<"x-cc">>, Msg)),
    ?assertEqual([<<"rk1">>, <<"q1">>], mc:routing_keys(Msg)),
    ?assertEqual(<<"exch1">>, mc:exchange(Msg)),
    ?assertEqual(1, mc:get_annotation(?ANN_RECEIVED_AT_TIMESTAMP, Msg)),
    ok.

amqp_init_from_stream_x_cc(_Config) ->
    Init = fun(CC) ->
                   M = #'v1_0.message_annotations'{content = [{{symbol, <<"x-cc">>}, CC}]},
                   D = #'v1_0.data'{content = <<"data">>},
                   mc_amqp:init_from_stream(serialize_sections([M, D]),
                                            #{?ANN_ROUTING_KEYS => [<<"stream">>]})
           end,
    ?assertEqual([<<"stream">>], mc:routing_keys(Init({list, []}))),
    ?assertEqual([<<"q1">>, <<"q2">>],
                 mc:routing_keys(Init({list, [{int, 1},
                                              {utf8, <<"q1">>},
                                              {list, []},
                                              {binary, <<"q2">>}]}))),
    ok.

amqpl_amqp_decimal(_Config) ->
    Headers = [{<<"d1">>, decimal, {2, 12345}},
               {<<"x-d">>, decimal, {2, 1}},
               {<<"x-table">>, table, [{<<"d">>, decimal, {1, 10}},
                                       {<<"s">>, longstr, <<"ok">>}]},
               {<<"x-array">>, array, [{decimal, {1, 1}}, {longstr, <<"ok">>}]},
               {<<"a-string">>, longstr, <<"ok">>}],
    Props = #'P_basic'{headers = Headers},
    Content = #content{properties = Props,
                       payload_fragments_rev = [<<"data">>]},
    Msg = mc:init(mc_amqpl, Content, annotations()),
    ?assertEqual(undefined, mc:x_header(<<"x-d">>, Msg)),
    ?assertNot(maps:is_key(<<"x-d">>, mc:x_headers(Msg))),

    Msg10 = mc:convert(mc_amqp, Msg),
    Sections = amqp10_framing:decode_bin(
                 iolist_to_binary(mc:protocol_state(Msg10))),
    [#'v1_0.application_properties'{content = AP}] =
        [S || #'v1_0.application_properties'{} = S <- Sections],
    [#'v1_0.message_annotations'{content = MA}] =
        [S || #'v1_0.message_annotations'{} = S <- Sections],
    ?assertEqual(undefined, amqp_map_get(utf8(<<"d1">>), AP)),
    ?assertEqual({utf8, <<"ok">>}, amqp_map_get(utf8(<<"a-string">>), AP)),
    ?assertEqual(undefined, amqp_map_get({symbol, <<"x-d">>}, MA)),
    ?assertEqual({map, [{{symbol, <<"s">>}, {utf8, <<"ok">>}}]},
                 amqp_map_get({symbol, <<"x-table">>}, MA)),
    ?assertEqual({list, [{utf8, <<"ok">>}]},
                 amqp_map_get({symbol, <<"x-array">>}, MA)),
    ok.

mc_amqpl_is_convertible(_Config) ->
    ?assertNot(mc_amqpl:is_convertible({as_is, 16#74, <<0,0,0,0>>})),
    ?assertNot(mc_amqpl:is_convertible({char, 65})),
    ?assertNot(mc_amqpl:is_convertible({uuid, <<0:128>>})),
    ?assertNot(mc_amqpl:is_convertible({described, {symbol, <<"t">>}, {utf8, <<"v">>}})),
    ?assert(mc_amqpl:is_convertible({utf8, <<"v">>})),
    ?assert(mc_amqpl:is_convertible({long, 42})),
    ?assert(mc_amqpl:is_convertible({ulong, 42})),
    ?assert(mc_amqpl:is_convertible(true)),
    ?assert(mc_amqpl:is_convertible(undefined)),
    ?assert(mc_amqpl:is_convertible({map, []})),
    ?assert(mc_amqpl:is_convertible({list, []})),
    ok.

mc_amqpl_is_representable(_Config) ->
    ShortKey = <<"k">>,
    MaxKey = binary:copy(<<"k">>, 255),
    LongKey = binary:copy(<<"k">>, 256),
    ?assert(mc_amqpl:is_representable(ShortKey, {utf8, <<"v">>})),
    ?assert(mc_amqpl:is_representable(MaxKey, {utf8, <<"v">>})),
    ?assertNot(mc_amqpl:is_representable(LongKey, {utf8, <<"v">>})),
    ?assertNot(mc_amqpl:is_representable(ShortKey, {uuid, <<0:128>>})),
    ?assertNot(mc_amqpl:is_representable(LongKey, {uuid, <<0:128>>})),
    ok.

mc_amqpl_is_representable_nested(_Config) ->
    ?assert(mc_amqpl:is_representable(
              <<"k">>, {map, [{{utf8, <<"a">>}, {utf8, <<"v">>}}]})),
    ?assertNot(mc_amqpl:is_representable(
                 <<"k">>, {map, [{{utf8, <<"a">>}, {uuid, <<0:128>>}}]})),
    ?assertNot(mc_amqpl:is_representable(
                 <<"k">>, {map, [{{binary, <<0>>}, {utf8, <<"v">>}}]})),
    ?assert(mc_amqpl:is_representable(
              <<"k">>, {list, [{utf8, <<"v">>}]})),
    ?assertNot(mc_amqpl:is_representable(
                 <<"k">>, {list, [{uuid, <<0:128>>}]})),
    ?assertNot(mc_amqpl:is_representable(
                 <<"k">>, {list, [{map, [{{utf8, <<"a">>}, {char, 65}}]}]})),
    ?assert(mc_amqpl:is_representable(
              <<"k">>, {array, utf8, [{utf8, <<"v">>}]})),
    ?assertNot(mc_amqpl:is_representable(
                 <<"k">>, {array, uuid, [{uuid, <<0:128>>}]})),
    ok.

%% Malformed client-supplied x-opt-deaths entries are dropped on conversion to AMQP 0-9-1.
amqp_amqpl_malformed_x_opt_deaths_dropped(_Config) ->
    Malformed = {map, [{{symbol, <<"queue">>}, {utf8, <<"q">>}}]},
    WellFormedKvs = [
                     {{symbol, <<"queue">>}, {utf8, <<"q2">>}},
                     {{symbol, <<"reason">>}, {symbol, <<"rejected">>}},
                     {{symbol, <<"count">>}, {ulong, 3}},
                     {{symbol, <<"first-time">>}, {timestamp, 1000}},
                     {{symbol, <<"last-time">>}, {timestamp, 2000}},
                     {{symbol, <<"exchange">>}, {utf8, <<"ex">>}},
                     {{symbol, <<"routing-keys">>},
                      {array, utf8, [{utf8, <<"rk1">>}]}}
                    ],
    WellFormed = {map, WellFormedKvs},
    WrongType = {map, lists:keyreplace({symbol, <<"count">>}, 1, WellFormedKvs,
                                       {{symbol, <<"count">>}, {uint, 3}})},
    MAC = [
           {{symbol, <<"x-opt-deaths">>},
            {array, map, [Malformed, WrongType, WellFormed]}},
           {{symbol, <<"x-other">>}, {utf8, <<"still-here">>}}
          ],
    M = #'v1_0.message_annotations'{content = MAC},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([M, D]),

    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{headers = HL}} = mc:protocol_state(MsgL),
    %% The malformed and wrong-type entries are dropped; the well-formed one
    %% and the other x- annotations still convert.
    {_, array, [{table, T}]} = header(<<"x-death">>, HL),
    ?assertMatch({_, longstr, <<"q2">>}, header(<<"queue">>, T)),
    ?assertMatch({_, longstr, <<"rejected">>}, header(<<"reason">>, T)),
    ?assertMatch({_, long, 3}, header(<<"count">>, T)),
    ?assertMatch({_, longstr, <<"still-here">>}, header(<<"x-other">>, HL)),

    %% A message whose only death entry is malformed converts to an empty
    %% x-death array.
    MAC1 = [{{symbol, <<"x-opt-deaths">>}, {array, map, [Malformed]}}],
    Payload1 = serialize_sections([#'v1_0.message_annotations'{content = MAC1}, D]),
    Msg1 = mc:init(mc_amqp, Payload1, annotations()),
    MsgL1 = mc:convert(mc_amqpl, Msg1),
    #content{properties = #'P_basic'{headers = HL1}} = mc:protocol_state(MsgL1),
    ?assertMatch({_, array, []}, header(<<"x-death">>, HL1)),

    %% An x-opt-deaths value that is not an array of maps is ignored.
    MAC2 = [{{symbol, <<"x-opt-deaths">>}, {utf8, <<"junk">>}}],
    Payload2 = serialize_sections([#'v1_0.message_annotations'{content = MAC2}, D]),
    Msg2 = mc:init(mc_amqp, Payload2, annotations()),
    MsgL2 = mc:convert(mc_amqpl, Msg2),
    #content{properties = #'P_basic'{headers = HL2}} = mc:protocol_state(MsgL2),
    ?assertEqual(undefined, header(<<"x-death">>, HL2)),
    ok.

amqp_amqpl_amqp_uuid_correlation_id(_Config) ->
    %% ensure uuid correlation ids are correctly roundtripped via urn formatting
    UUID = crypto:strong_rand_bytes(16),

    P = #'v1_0.properties'{correlation_id = {uuid, UUID},
                           message_id = {uuid, UUID}},
    D =  #'v1_0.data'{content = <<"data">>},
    BareMsgIn = serialize_sections([P, D]),

    Msg = mc:init(mc_amqp, BareMsgIn, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    MsgOut = mc:convert(mc_amqp, MsgL),

    [_HeaderSect, _MessageAnnotationsSect | BareMsgIoList] = mc:protocol_state(MsgOut),
    BareMsgOut = iolist_to_binary(BareMsgIoList),
    ?assertEqual(BareMsgIn, BareMsgOut).

amqp_amqpl(_Config) ->
    H = #'v1_0.header'{priority = {ubyte, 3},
                       ttl = {uint, 20000},
                       durable = true},
    MAC = [
           {{symbol, <<"x-stream-filter">>}, {utf8, <<"apple">>}},
           thead2('x-list', list, [utf8(<<"l">>)]),
           thead2('x-map', map, [{utf8(<<"k">>), utf8(<<"v">>)}]),
           {{symbol, <<"x-array">>}, {array, utf8, [{utf8, <<"a">>}]}}
          ],
    M =  #'v1_0.message_annotations'{content = MAC},
    P = #'v1_0.properties'{content_type = {symbol, <<"ctype">>},
                           content_encoding = {symbol, <<"cenc">>},
                           message_id = {utf8, <<"msg-id">>},
                           correlation_id = {utf8, <<"corr-id">>},
                           user_id = {binary, <<"user-id">>},
                           reply_to = {utf8, <<"reply-to">>},
                           group_id = {utf8, <<"group-id">>},
                           creation_time = {timestamp, 10000}
                          },
    AC = [
          thead(long, 5),
          thead(ulong, 5),
          thead(utf8, <<"a-string">>),
          thead(binary, <<"data">>),
          thead(symbol, <<"symbol">>),
          thead(ubyte, 255),
          thead(short, 2),
          thead(ushort, 3),
          thead(uint, 4),
          thead(int, 4),
          thead(double, 5.0),
          thead(float, 6.0),
          thead(timestamp, 7000),
          thead(byte, -128),
          thead(boolean, true),
          {{utf8, <<"boolean2">>}, false},
          {utf8(<<"null">>), null}
         ],
    A =  #'v1_0.application_properties'{content = AC},
    D =  #'v1_0.data'{content = <<"data">>},

    Payload = serialize_sections([H, M, P, A, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    %% validate source data is serialisable
    _ = mc:protocol_state(Msg),

    ?assertEqual(3, mc:priority(Msg)),
    ?assertEqual(true, mc:is_persistent(Msg)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(Msg)),
    ?assertEqual({utf8, <<"corr-id">>}, mc:correlation_id(Msg)),

    MsgL = mc:convert(mc_amqpl, Msg),

    ?assertEqual(3, mc:priority(MsgL)),
    ?assertEqual(true, mc:is_persistent(MsgL)),
    ?assertEqual({utf8, <<"msg-id">>}, mc:message_id(MsgL)),
    #content{properties = #'P_basic'{headers = HL} = Props} = Content =
        mc:protocol_state(MsgL),

    %% the user id is valid utf8 shortstr
    ?assertMatch(#'P_basic'{user_id = <<"user-id">>}, Props),
    ?assertMatch(#'P_basic'{reply_to = <<"reply-to">>}, Props),
    ?assertMatch(#'P_basic'{content_type = <<"ctype">>}, Props),
    ?assertMatch(#'P_basic'{content_encoding = <<"cenc">>}, Props),
    ?assertMatch(#'P_basic'{app_id = <<"group-id">>}, Props),
    ?assertMatch(#'P_basic'{timestamp = 10}, Props),
    ?assertMatch(#'P_basic'{delivery_mode = 2}, Props),
    ?assertMatch(#'P_basic'{priority = 3}, Props),
    ?assertMatch(#'P_basic'{expiration = <<"20000">>}, Props),

    ?assertMatch({_, longstr, <<"apple">>}, header(<<"x-stream-filter">>, HL)),
    ?assertMatch({_ ,array, [{longstr,<<"l">>}]}, header(<<"x-list">>, HL)),
    ?assertMatch({_, table, [{<<"k">>,longstr,<<"v">>}]}, header(<<"x-map">>, HL)),
    ?assertMatch({_, array, [{longstr, <<"a">>}]}, header(<<"x-array">>, HL)),

    ?assertMatch({_, long, 5}, header(<<"long">>, HL)),
    ?assertMatch({_, long, 5}, header(<<"ulong">>, HL)),
    ?assertMatch({_, longstr, <<"a-string">>}, header(<<"utf8">>, HL)),
    ?assertMatch({_, longstr, <<"data">>}, header(<<"binary">>, HL)),
    ?assertMatch({_, longstr, <<"symbol">>}, header(<<"symbol">>, HL)),
    ?assertMatch({_, unsignedbyte, 255}, header(<<"ubyte">>, HL)),
    ?assertMatch({_, short, 2}, header(<<"short">>, HL)),
    ?assertMatch({_, unsignedshort, 3}, header(<<"ushort">>, HL)),
    ?assertMatch({_, unsignedint, 4}, header(<<"uint">>, HL)),
    ?assertMatch({_, signedint, 4}, header(<<"int">>, HL)),
    ?assertMatch({_, double, 5.0}, header(<<"double">>, HL)),
    ?assertMatch({_, float, 6.0}, header(<<"float">>, HL)),
    ?assertMatch({_, timestamp, 7}, header(<<"timestamp">>, HL)),
    ?assertMatch({_, byte, -128}, header(<<"byte">>, HL)),
    ?assertMatch({_, bool, true}, header(<<"boolean">>, HL)),
    ?assertMatch({_, bool, false}, header(<<"boolean2">>, HL)),
    ?assertMatch({_, void, undefined}, header(<<"null">>, HL)),

    %% validate content is serialisable
    _ = rabbit_binary_generator:build_simple_content_frames(1, Content,
                                                            1000000),

    ok.

amqp_amqpl_message_id_ulong(_Config) ->
    Num = 9876789,
    ULong = erlang:integer_to_binary(Num),
    P = #'v1_0.properties'{message_id = {ulong, Num},
                           correlation_id = {ulong, Num}},
    D =  #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    ?assertEqual({utf8, ULong}, mc:message_id(MsgL)),
    ?assertEqual({utf8, ULong}, mc:correlation_id(MsgL)),
    #content{properties = #'P_basic'{} = Props} = mc:protocol_state(MsgL),
    ?assertMatch(#'P_basic'{message_id = ULong,
                            correlation_id = ULong}, Props),
    %% NB we can't practically roundtrip ulong correlation ids
    ok.

amqp_amqpl_amqp_message_id_uuid(_Config) ->
    %% uuid message-ids are roundtripped using a urn uuid format
    UUId = crypto:strong_rand_bytes(16),
    Urn = mc_util:uuid_to_urn_string(UUId),
    P = #'v1_0.properties'{message_id = {uuid, UUId},
                           correlation_id = {uuid, UUId}},
    D =  #'v1_0.data'{content = <<"data">>},
    BareMsgIn = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, BareMsgIn, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    ?assertEqual({utf8, Urn}, mc:message_id(MsgL)),
    ?assertEqual({utf8, Urn}, mc:correlation_id(MsgL)),
    #content{properties = #'P_basic'{} = Props} = mc:protocol_state(MsgL),
    ?assertMatch(#'P_basic'{message_id = Urn,
                            correlation_id = Urn}, Props),
    %% check roundtrip back
    Msg2 = mc:convert(mc_amqp, MsgL),
    [_HeaderSect, _MessageAnnotationsSect | BareMsgIoList] = mc:protocol_state(Msg2),
    BareMsgOut = iolist_to_binary(BareMsgIoList),
    ?assertEqual(BareMsgIn, BareMsgOut).

amqp_amqpl_message_id_large(_Config) ->
    Orig = binary:copy(<<"hi">>, 256),
    P = #'v1_0.properties'{message_id = {utf8, Orig},
                           correlation_id = {utf8, Orig}},
    D =  #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    ?assertEqual(undefined, mc:message_id(MsgL)),
    ?assertEqual(undefined, mc:correlation_id(MsgL)),
    #content{properties = #'P_basic'{headers = Hdrs}} = mc:protocol_state(MsgL),
    ?assertMatch({_, longstr, Orig}, header(<<"x-message-id">>, Hdrs)),
    ?assertMatch({_, longstr, Orig}, header(<<"x-correlation-id">>, Hdrs)),
    ok.

amqp_amqpl_message_id_binary(_Config) ->
    Orig = crypto:strong_rand_bytes(128),
    P = #'v1_0.properties'{message_id = {binary, Orig},
                           correlation_id = {binary, Orig}},
    D =  #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    ?assertEqual(undefined, mc:message_id(MsgL)),
    ?assertEqual(undefined, mc:correlation_id(MsgL)),
    #content{properties = #'P_basic'{headers = Hdrs}} = mc:protocol_state(MsgL),
    ?assertMatch({_, binary, Orig}, header(<<"x-message-id">>, Hdrs)),
    ?assertMatch({_, binary, Orig}, header(<<"x-correlation-id">>, Hdrs)),
    ok.

%% amqp10_composite:properties/2 decodes the properties section
%% positionally, with no per-field type validation.
amqp_amqpl_message_id_out_of_spec_type_dropped(_Config) ->
    P = #'v1_0.properties'{message_id = true,
                           correlation_id = {as_is, 16#74, <<0, 0, 0, 0>>}},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    ?assertEqual(undefined, mc:message_id(MsgL)),
    ?assertEqual(undefined, mc:correlation_id(MsgL)),
    #content{properties = #'P_basic'{headers = Hdrs}} = mc:protocol_state(MsgL),
    ?assertEqual(undefined, header(<<"x-message-id">>, Hdrs)),
    ?assertEqual(undefined, header(<<"x-correlation-id">>, Hdrs)),
    ok.

amqp_amqpl_properties_out_of_spec_type_dropped(_Config) ->
    P = #'v1_0.properties'{content_type = true,
                           content_encoding = {as_is, 16#74, <<0, 0, 0, 0>>},
                           creation_time = {described, {symbol, <<"t">>}, {utf8, <<"v">>}}},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{content_type = ContentType,
                                     content_encoding = ContentEncoding,
                                     timestamp = Timestamp}} = mc:protocol_state(MsgL),
    ?assertEqual(undefined, ContentType),
    ?assertEqual(undefined, ContentEncoding),
    ?assertEqual(undefined, Timestamp),
    ok.

%% Same as amqp_amqpl_properties_out_of_spec_type_dropped, but with a
%% 2-tuple of the wrong type (e.g. {utf8, _} for creation-time) rather
%% than a bare atom or 3-tuple.
amqp_amqpl_properties_wrong_2_tuple_type_dropped(_Config) ->
    P = #'v1_0.properties'{content_type = {list, [{utf8, <<"a">>}]},
                           content_encoding = {long, 5},
                           creation_time = {utf8, <<"not-a-timestamp">>}},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([P, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{content_type = ContentType,
                                     content_encoding = ContentEncoding,
                                     timestamp = Timestamp}} = mc:protocol_state(MsgL),
    ?assertEqual(undefined, ContentType),
    ?assertEqual(undefined, ContentEncoding),
    ?assertEqual(undefined, Timestamp),
    ok.

%% amqp10_composite:header/2 decodes the header section positionally,
%% with no per-field type check, same as the properties section.
amqp_amqpl_header_out_of_spec_type_dropped(_Config) ->
    H = #'v1_0.header'{priority = {utf8, <<"bad">>},
                       ttl = {utf8, <<"bad">>}},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([H, D]),
    Msg = mc:init(mc_amqp, Payload, annotations()),
    MsgL = mc:convert(mc_amqpl, Msg),
    #content{properties = #'P_basic'{priority = Priority,
                                     expiration = Expiration}} = mc:protocol_state(MsgL),
    ?assertEqual(undefined, Priority),
    ?assertEqual(undefined, Expiration),
    ok.

amqp_to_amqpl_data_body(_Config) ->
    Cases = [#'v1_0.data'{content = <<"helloworld">>},
             #'v1_0.data'{content = [<<"hello">>, <<"world">>]}],
    lists:foreach(
      fun(Section) ->
              Sections = case is_list(Section) of
                             true -> Section;
                             false -> [Section]
                         end,
              Payload = serialize_sections(Sections),
              Mc0 = mc:init(mc_amqp, Payload, #{}),
              Mc = mc:convert(mc_amqpl, Mc0),
              #content{payload_fragments_rev = PayFragRev} = mc:protocol_state(Mc),
              PayFrag = lists:reverse(PayFragRev),
              ?assertEqual(<<"helloworld">>,
                           iolist_to_binary(PayFrag))
      end, Cases).

amqp_to_amqpl_data_body_footer_not_parsed(_Config) ->
    Bare = serialize_sections(
             [#'v1_0.properties'{message_id = {utf8, <<"id">>}},
              #'v1_0.application_properties'{content = [{{utf8, <<"k">>}, {utf8, <<"v">>}}]},
              #'v1_0.data'{content = <<"hello">>},
              #'v1_0.data'{content = <<"world">>}]),
    %% A map32 holding 0xff, which is not an AMQP type code.
    Unparsable = <<16#d1, 5:32, 1:32, 16#ff>>,
    Footers = [<<>> |
               [<<0, Descriptor/binary, Unparsable/binary>>
                || Descriptor <- [<<16#53, 16#78>>,
                                  <<16#80, 16#78:64>>,
                                  <<16#a3, 15, "amqp:footer:map">>,
                                  <<16#b3, 15:32, "amqp:footer:map">>]]],
    lists:foreach(
      fun(Footer) ->
              Fresh = mc:init(mc_amqp, <<Bare/binary, Footer/binary>>, #{}),
              assert_amqpl_bare_message(Fresh),
              assert_amqpl_bare_message(mc:prepare(store, Fresh))
      end, Footers).

assert_amqpl_bare_message(Msg) ->
    #content{properties = #'P_basic'{message_id = MsgId,
                                     headers = Headers},
             payload_fragments_rev = PFR} = mc:protocol_state(mc:convert(mc_amqpl, Msg)),
    ?assertEqual(<<"id">>, MsgId),
    ?assertEqual({<<"k">>, longstr, <<"v">>}, lists:keyfind(<<"k">>, 1, Headers)),
    ?assertEqual(<<"helloworld">>, iolist_to_binary(lists:reverse(PFR))).

amqp_amqpl_amqp_bodies(_Config) ->
    Props = #'P_basic'{type = <<"amqp-1.0">>},
    Bodies = [
              #'v1_0.data'{content = <<"helo world">>},
              [#'v1_0.data'{content = <<"hello">>},
               #'v1_0.data'{content = <<"brave">>},
               #'v1_0.data'{content = <<"new">>},
               #'v1_0.data'{content = <<"world">>}
              ],
              #'v1_0.amqp_value'{content = {utf8, <<"hello world">>}},
              [#'v1_0.amqp_sequence'{content = [{utf8, <<"one">>},
                                                {utf8, <<"blah">>}]},
               #'v1_0.amqp_sequence'{content = [{utf8, <<"two">>}]}
              ]
             ],
    [begin
         EncodedBody = amqp10_encode_bin(Body),
         Ex = #resource{virtual_host = <<"/">>,
                        kind = exchange,
                        name = <<"ex">>},
         {ok, LegacyMsg} = mc_amqpl:message(Ex,
                                            <<"rkey">>,
                                            #content{payload_fragments_rev =
                                                     lists:reverse(EncodedBody),
                                                     properties = Props},
                                            #{}),
         AmqpMsg = mc:convert(mc_amqp, LegacyMsg),
         %% drop any non body sections
         [_HeaderSect, _MessageAnnotationsSect | BodySectionsIoList] = mc:protocol_state(AmqpMsg),
         BodySectionsBin = iolist_to_binary(BodySectionsIoList),
         BodySections = amqp10_framing:decode_bin(BodySectionsBin),
         ExpectedBodySections = case is_list(Body) of
                                    true -> Body;
                                    false -> [Body]
                                end,
         ?assertEqual(ExpectedBodySections, BodySections)
     end || Body <- Bodies],
    ok.

amqpl_amqp_type_body_shapes(_Config) ->
    Data = #'v1_0.data'{content = <<"hello">>},
    Seq = #'v1_0.amqp_sequence'{content = [{utf8, <<"one">>}]},
    Value = #'v1_0.amqp_value'{content = {utf8, <<"hello">>}},
    Footer = #'v1_0.footer'{content = [{{symbol, <<"x-crc">>}, {uint, 1}}]},
    Bodies = [[Value],
              [Value, Footer],
              [Seq, Seq],
              [Seq, Footer],
              [Data, Data],
              [Data, Footer]],
    [?assertEqual(Body, amqp_type_body_sections(serialize_sections(Body)))
     || Body <- Bodies].

%% `type' is an ordinary AMQP 0.9.1 property that any publisher can set, so a
%% payload claiming to be AMQP 1.0 encoded may be neither well formed nor a
%% message body. Such a payload is delivered as an opaque data section.
amqpl_amqp_type_invalid_payload(_Config) ->
    Payloads = [
                <<>>,
                <<"hello world">>,
                <<0, 0>>,
                %% a data section descriptor without its value
                <<0, 16#53, 16#75>>,
                serialize_sections([#'v1_0.header'{durable = true}]),
                serialize_sections([#'v1_0.properties'{subject = {utf8, <<"s">>}}]),
                serialize_sections([#'v1_0.application_properties'{content = []}]),
                serialize_sections(
                  [#'v1_0.message_annotations'{
                      content = [{{symbol, <<"x-a">>}, {utf8, <<"v">>}}]}]),
                serialize_sections([#'v1_0.footer'{content = []}]),
                serialize_sections([#'v1_0.amqp_value'{content = {utf8, <<"a">>}},
                                    #'v1_0.footer'{content = []},
                                    #'v1_0.amqp_value'{content = {utf8, <<"b">>}}])
               ],
    [?assertEqual([#'v1_0.data'{content = Payload}],
                  amqp_type_body_sections(Payload))
     || Payload <- Payloads].

%% The AMQP 0.9.1 channel rejects an invalid expiration at publish time, but
%% other protocols build a #content{} and initialise it directly.
amqpl_invalid_expiration(_Config) ->
    Ex = #resource{virtual_host = <<"/">>,
                   kind = exchange,
                   name = <<"ex">>},
    Init = fun(Expiration) ->
                   Content = #content{class_id = 60,
                                      properties = #'P_basic'{expiration = Expiration},
                                      properties_bin = none,
                                      payload_fragments_rev = [<<"data">>]},
                   {ok, Msg} = mc_amqpl:message(Ex, <<"rkey">>, Content, #{}),
                   mc:ttl(Msg)
           end,
    ?assertEqual(60_000, Init(<<"60000">>)),
    [?assertEqual(undefined, Init(Expiration))
     || Expiration <- [<<"abc">>, <<"10x">>, <<"-1">>, <<>>,
                       <<"99999999999999999999999">>]],
    ok.

%% mc_amqpl:convert_to/3 must not assume that expiration was already
%% validated either, for the same reason as amqpl_invalid_expiration.
amqpl_to_amqp_invalid_expiration(_Config) ->
    Ttl = fun(Expiration) ->
                  Content = #content{class_id = 60,
                                     properties = #'P_basic'{expiration = Expiration},
                                     properties_bin = none,
                                     payload_fragments_rev = [<<"data">>]},
                  Msg = mc:init(mc_amqpl, Content, annotations()),
                  [HeaderBin | _] = mc:protocol_state(mc:convert(mc_amqp, Msg)),
                  [#'v1_0.header'{ttl = Wrapped}] =
                      amqp10_framing:decode_bin(iolist_to_binary(HeaderBin)),
                  Wrapped
          end,
    ?assertEqual({uint, 60_000}, Ttl(<<"60000">>)),
    [?assertEqual(undefined, Ttl(Expiration))
     || Expiration <- [<<"abc">>, <<"10x">>, <<"-1">>, <<>>,
                       <<"99999999999999999999999">>]],
    ok.

amqp_x_headers(_Config) ->
    MAC = [
           {{symbol, <<"x-stream-filter">>}, {utf8, <<"apple">>}},
           thead2('x-list', list, [utf8(<<"l">>)]),
           thead2('x-map', map, [{utf8(<<"k">>), utf8(<<"v">>)}])
          ],
    M =  #'v1_0.message_annotations'{content = MAC},
    AC = [thead(long, 5)],
    A =  #'v1_0.application_properties'{content = AC},
    D =  #'v1_0.data'{content = <<"data">>},

    Payload = serialize_sections([M, A, D]),
    Msg0 = mc:init(mc_amqp, Payload, annotations()),
    Msg1 = mc:set_annotation(<<"x-1">>, {byte, -2}, Msg0),
    Msg2 = mc:set_annotation(<<"x-2">>, 1.5, Msg1),
    Msg = mc:set_annotation(<<"x-3">>, null, Msg2),
    XHeaders = #{<<"x-1">> => {byte, -2},
                 <<"x-2">> => {double, 1.5},
                 <<"x-3">> => null,
                 <<"x-list">> => {list,[{utf8,<<"l">>}]},
                 <<"x-map">> => {map,[{{utf8,<<"k">>},{utf8,<<"v">>}}]},
                 <<"x-stream-filter">> => {utf8,<<"apple">>}},
    ?assertEqual(XHeaders, mc:x_headers(Msg)),
    ?assertEqual({double, 1.5}, mc:x_header(<<"x-2">>, Msg)),
    ?assertEqual(null, mc:x_header(<<"x-3">>, Msg)),

    Msg10 = mc_amqp:init_from_stream(iolist_to_binary(mc:protocol_state(Msg)), #{}),
    ?assertEqual(XHeaders#{<<"x-exchange">> => {utf8, <<"exch">>},
                           <<"x-routing-key">> => {utf8, <<"apple">>}},
                 mc:x_headers(Msg10)).

amqp_encoded_message_annotations(_Config) ->
    DescribedArray = {array, {described, {symbol, <<"d">>}, ubyte},
                      [{described, {symbol, <<"d">>}, {ubyte, N}} || N <- lists:seq(1, 200)]},
    MAC = [{{symbol, <<"x-routing-key">>}, {utf8, <<"from client">>}},
           {{symbol, <<"x-opt-string">>}, {utf8, <<"apple">>}},
           {{symbol, <<"x-opt-described">>}, nest_described({utf8, <<"v">>}, 20)},
           {{symbol, <<"x-opt-described-descriptor">>},
            {described, nest_described({ulong, 0}, 20), {utf8, <<"v">>}}},
           {{symbol, <<"x-opt-described-array">>}, DescribedArray},
           {{symbol, <<"x-opt-float-array">>},
            {array, float, [{float, 1.0}, {as_is, 16#72, <<16#7F, 16#C0, 0, 0>>}]}},
           {{symbol, <<"x-opt-map">>}, {map, [{{utf8, <<"k">>}, {list, [{long, 1}]}}]}},
           {{symbol, <<"x-exchange">>}, {utf8, <<"from client">>}},
           {{symbol, <<"x-opt-int">>}, {int, -1}}],
    M = #'v1_0.message_annotations'{content = MAC},
    A = #'v1_0.application_properties'{content = [thead(long, 5)]},
    D = #'v1_0.data'{content = <<"data">>},
    Payload = serialize_sections([M, A, D]),
    Anns = (annotations())#{?ANN_RECEIVED_AT_TIMESTAMP => 1},
    Msg = init_amqp(Payload, Anns, true),
    Encoded = mc:prepare(store, Msg),
    Decoded = mc:prepare(store, init_amqp(Payload, Anns, false)),
    ?assertEqual(Decoded, mc:prepare(store, init_amqp(Payload, Anns, state_changing))),
    ?assertEqual({byte_size(serialize_sections([M])), byte_size(serialize_sections([A, D]))},
                 mc:size(Encoded)),
    ?assert(erts_debug:flat_size(Encoded) * 10 < erts_debug:flat_size(Decoded)),

    Msgs = [mc:set_annotation(<<"x-opt-new">>, {utf8, <<"new">>},
                              mc:set_annotation(<<"x-opt-int">>, 2, M0))
            || M0 <- [Msg, Encoded, Decoded]],
    AssertAllEqual = fun([X | _] = L) -> ?assertEqual([X || _ <- L], L) end,
    [Sections | _] = AllSections = [amqp10_framing:decode_bin(iolist_to_binary(mc:protocol_state(M1)))
                                    || M1 <- Msgs],
    AssertAllEqual(AllSections),
    [#'v1_0.header'{},
     #'v1_0.message_annotations'{content = MAC1},
     #'v1_0.application_properties'{},
     #'v1_0.data'{}] = Sections,
    ?assertEqual(lists:sort([{{symbol, <<"x-routing-key">>}, {utf8, <<"apple">>}},
                             {{symbol, <<"x-exchange">>}, {utf8, <<"exch">>}},
                             {{symbol, <<"x-opt-int">>}, {long, 2}},
                             {{symbol, <<"x-opt-new">>}, {utf8, <<"new">>}}
                             | lists:sublist(MAC, 2, 6)]),
                 lists:sort(MAC1)),

    lists:foreach(
      fun(Key) ->
              AssertAllEqual([mc:x_header(Key, M1) || M1 <- [Msg, Encoded, Decoded]])
      end, [<<"x-opt-unknown">> | [K || {{symbol, K}, _} <- MAC]]),
    ?assertEqual(DescribedArray, mc:x_header(<<"x-opt-described-array">>, Encoded)),
    AssertAllEqual([mc:x_headers(M1) || M1 <- Msgs]),
    AssertAllEqual([mc:routing_headers(M1, [x_headers]) || M1 <- Msgs]),
    AssertAllEqual([mc:protocol_state(mc:convert(mc_amqpl, M1)) || M1 <- Msgs]).

amqp_encoded_message_annotations_encodings(_Config) ->
    Sym = <<"amqp:message-annotations:map">>,
    Descriptors = [<<16#53, 16#72>>,
                   <<16#80, 16#72:64>>,
                   <<16#a3, 28, Sym/binary>>,
                   <<16#b3, 28:32, Sym/binary>>],
    Entries = <<16#a3, 7, "x-opt-a", 16#a1, 1, "a",
                16#a3, 13, "x-routing-key", 16#a1, 6, "client",
                16#b3, 7:32, "x-opt-b", 16#a1, 1, "b">>,
    Maps = [<<16#c1, (byte_size(Entries) + 1), 6, Entries/binary>>,
            <<16#d1, (byte_size(Entries) + 4):32, 6:32, Entries/binary>>],
    Data = serialize_sections([#'v1_0.data'{content = <<"data">>}]),
    Expected = lists:sort([{{symbol, <<"x-opt-a">>}, {utf8, <<"a">>}},
                           {{symbol, <<"x-opt-b">>}, {utf8, <<"b">>}},
                           {{symbol, <<"x-exchange">>}, {utf8, <<"exch">>}},
                           {{symbol, <<"x-routing-key">>}, {utf8, <<"apple">>}}]),
    lists:foreach(
      fun(Section) ->
              Msg = mc:prepare(store, init_amqp(<<Section/binary, Data/binary>>, annotations(), true)),
              ?assertMatch({S, _} when S =:= byte_size(Section), mc:size(Msg)),
              ?assertEqual({utf8, <<"a">>}, mc:x_header(<<"x-opt-a">>, Msg)),
              ?assertEqual({utf8, <<"b">>}, mc:x_header(<<"x-opt-b">>, Msg)),
              ?assertEqual(undefined, mc:x_header(<<"x-opt-c">>, Msg)),
              [#'v1_0.header'{},
               #'v1_0.message_annotations'{content = MA},
               #'v1_0.data'{}] = amqp10_framing:decode_bin(
                                   iolist_to_binary(mc:protocol_state(Msg))),
              ?assertEqual(Expected, lists:sort(MA))
      end, [<<0, Descriptor/binary, Map/binary>> || Descriptor <- Descriptors, Map <- Maps]).

amqp_encoded_message_annotations_map_size(_Config) ->
    Key = <<"x-opt-a">>,
    Kept = {{symbol, <<"x-opt-b">>}, {utf8, <<"b">>}},
    D = #'v1_0.data'{content = <<"data">>},
    Encode = fun(From, To) ->
                     M = #'v1_0.message_annotations'{content = [{{symbol, Key}, {utf8, From}}, Kept]},
                     Payload = serialize_sections([M, D]),
                     Msg0 = mc:prepare(store, mc:init(mc_amqp, Payload, #{})),
                     Msg = mc:set_annotation(Key, To, Msg0),
                     [_, MA, _] = mc:protocol_state(Msg),
                     iolist_to_binary(MA)
             end,
    Small = binary:copy(<<"a">>, 231),
    Large = <<Small/binary, "a">>,
    ?assertMatch(<<0, 16#53, 16#72, 16#c1, 255, 4, _/binary>>, Encode(Large, Small)),
    ?assertMatch(<<0, 16#53, 16#72, 16#d1, 259:32, 4:32, _/binary>>, Encode(Small, Large)).

amqp_encoded_message_annotations_omitted(_Config) ->
    D = #'v1_0.data'{content = <<"data">>},
    Empty = mc:prepare(store, init_amqp(serialize_sections([#'v1_0.message_annotations'{content = []}, D]),
                                        annotations(), true)),
    ?assertEqual({0, byte_size(serialize_sections([D]))}, mc:size(Empty)),

    M = #'v1_0.message_annotations'{content = [{{symbol, <<"x-opt-a">>}, {utf8, <<"a">>}}]},
    Msg0 = mc:prepare(store, init_amqp(serialize_sections([M, D]), #{}, true)),
    Msg = mc:set_annotation(<<"x-opt-a">>, undefined, Msg0),
    ?assertMatch([#'v1_0.header'{}, D],
                 amqp10_framing:decode_bin(iolist_to_binary(mc:protocol_state(Msg)))).

amqpl_x_headers(_Config) ->
    Props = #'P_basic'{headers = [{<<"a-string">>, longstr, <<"a string">>},
                                  {<<"x-1">>, binary, <<"v1">>},
                                  {<<"x-stream-filter">>, longstr, <<"apple">>}]},
    Payload = [<<"data">>],
    Content = #content{properties = Props,
                       payload_fragments_rev = Payload},

    Msg0 = mc:init(mc_amqpl, Content, annotations()),
    Msg1 = mc:set_annotation(delivery_count, 1, Msg0),
    Msg = mc:set_annotation(<<"x-delivery-count">>, 2, Msg1),
    ?assertEqual(#{<<"x-1">> => {binary, <<"v1">>},
                   <<"x-stream-filter">> => {utf8,<<"apple">>},
                   <<"x-delivery-count">> => {long, 2}},
                 mc:x_headers(Msg)),

    XName = <<"exch">>,
    RoutingKey = <<"apple">>,
    {ok, BasicMsg0} = rabbit_basic:message_no_id(XName, RoutingKey, Content),
    BasicMsg1 = mc:set_annotation(delivery_count, 1, BasicMsg0),
    BasicMsg = mc:set_annotation(<<"x-delivery-count">>, 2, BasicMsg1),
    ?assertEqual(#{<<"x-1">> => {binary, <<"v1">>},
                   <<"x-stream-filter">> => {utf8,<<"apple">>},
                   <<"x-delivery-count">> => {long, 2}},
                 mc:x_headers(BasicMsg)).

%% Utility

init_amqp(Payload, Anns, FeatureFlagState) ->
    ok = meck:expect(rabbit_feature_flags, is_enabled,
                     fun('rabbitmq_5.0.0', non_blocking) ->
                             FeatureFlagState
                     end),
    mc:init(mc_amqp, Payload, Anns).

nest_described(Value, 0) ->
    Value;
nest_described(Value, N) ->
    nest_described({described, {ulong, N}, Value}, N - 1).

%% Converts an AMQP 0.9.1 message whose `type' is <<"amqp-1.0">> and returns the
%% body sections the conversion produced.
amqp_type_body_sections(Payload) ->
    Content = #content{class_id = 60,
                       properties = #'P_basic'{type = <<"amqp-1.0">>},
                       properties_bin = none,
                       payload_fragments_rev = [Payload]},
    Msg = mc:init(mc_amqpl, Content, annotations()),
    [_Header, _MessageAnnotations | BodySections] =
        mc:protocol_state(mc:convert(mc_amqp, Msg)),
    amqp10_framing:decode_bin(iolist_to_binary(BodySections)).

amqp10_encode_bin(L) when is_list(L) ->
    [iolist_to_binary(amqp10_framing:encode_bin(X)) || X <- L];
amqp10_encode_bin(X) ->
    amqp10_encode_bin([X]).

serialize_sections(Sections) ->
    iolist_to_binary([amqp10_framing:encode_bin(S) || S <- Sections]).

utf8(V) ->
    {utf8, V}.

symbol(V) ->
    {symbol, V}.

amqp_map_get(_K, []) ->
    undefined;
amqp_map_get(K, Tuples) ->
    case lists:keyfind(K, 1, Tuples) of
        false ->
            undefined;
        {_, V}  ->
            V
    end.

annotations() ->
    #{?ANN_EXCHANGE => <<"exch">>,
      ?ANN_ROUTING_KEYS => [<<"apple">>]}.
