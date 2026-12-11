%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(util_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include("rabbit_stomp_routing_prefixes.hrl").
-include("rabbit_stomp_frame.hrl").
-include("rabbit_stomp_headers.hrl").
-compile(export_all).

all() -> [
    longstr_field,
    message_properties,
    message_properties_strips_reserved_headers,
    message_properties_priority_is_within_bounds,
    message_headers,
    minimal_message_headers_with_no_custom,
    headers_reserved_names_cannot_be_overridden,
    headers_post_process,
    headers_post_process_noop_replyto,
    headers_post_process_noop2,
    negotiate_version_both_empty,
    negotiate_version_no_common,
    negotiate_version_simple_common,
    negotiate_version_two_choice_common,
    negotiate_version_two_choice_common_out_of_order,
    negotiate_version_two_choice_big_common,
    negotiate_version_choice_mismatched_length,
    negotiate_version_choice_duplicates,
    trim_headers,
    trim_headers_non_utf8,
    ack_mode_auto,
    ack_mode_auto_default,
    ack_mode_client,
    ack_mode_client_individual,
    consumer_tag_id,
    consumer_tag_destination,
    consumer_tag_invalid,
    parse_valid_message_id,
    parse_invalid_message_id
    ].


%%--------------------------------------------------------------------
%% Header Processing Tests
%%--------------------------------------------------------------------

longstr_field(_) ->
    {<<"ABC">>, longstr, <<"DEF">>} =
        rabbit_stomp_util:longstr_field("ABC", "DEF").

message_properties(_) ->
    Headers = [
                {"content-type", "text/plain"},
                {"content-encoding", "UTF-8"},
                {"persistent", "true"},
                {"priority", "1"},
                {"correlation-id", "123"},
                {"reply-to", "something"},
                {"expiration", "my-expiration"},
                {"amqp-message-id", "M123"},
                {"timestamp", "123456"},
                {"type", "freshly-squeezed"},
                {"user-id", "joe"},
                {"app-id", "joe's app"},
                {"str", "foo"},
                {"int", "123"}
              ],

    #'P_basic'{
                content_type     = <<"text/plain">>,
                content_encoding = <<"UTF-8">>,
                delivery_mode    = 2,
                priority         = 1,
                correlation_id   = <<"123">>,
                reply_to         = <<"something">>,
                expiration       = <<"my-expiration">>,
                message_id       = <<"M123">>,
                timestamp        = 123456,
                type             = <<"freshly-squeezed">>,
                user_id          = <<"joe">>,
                app_id           = <<"joe's app">>,
                headers          = [{<<"str">>, longstr, <<"foo">>},
                                    {<<"int">>, longstr, <<"123">>}]
              } =
        rabbit_stomp_util:message_properties(#stomp_frame{headers = Headers}).

message_properties_strips_reserved_headers(_) ->
    Headers = [
               {"message-id", "publisher-message-id"},
               {"ack", "publisher-ack"},
               {"subscription", "publisher-subscription"},
               {"redelivered", "publisher-redelivered"},
               {"destination", "publisher-destination"},
               {"str", "foo"}
              ],

    #'P_basic'{headers = [{<<"str">>, longstr, <<"foo">>}]} =
        rabbit_stomp_util:message_properties(#stomp_frame{headers = Headers}).

message_properties_priority_is_within_bounds(_) ->
    Priority = fun(V) ->
                       #'P_basic'{priority = P} =
                           rabbit_stomp_util:message_properties(
                             #stomp_frame{headers = [{"priority", V}]}),
                       P
               end,
    ?assertEqual(0, Priority("-1")),
    ?assertEqual(0, Priority("0")),
    ?assertEqual(7, Priority("7")),
    ?assertEqual(255, Priority("255")),
    ?assertEqual(255, Priority("256")).

message_headers(_) ->
    Properties = #'P_basic'{
      headers          = [{<<"str">>, longstr, <<"foo">>},
                          {<<"int">>, signedint, 123}],
      content_type     = <<"text/plain">>,
      content_encoding = <<"UTF-8">>,
      delivery_mode    = 2,
      priority         = 1,
      correlation_id   = 123,
      reply_to         = <<"something">>,
      message_id       = <<"M123">>,
      timestamp        = 123456,
      type             = <<"freshly-squeezed">>,
      user_id          = <<"joe">>,
      app_id           = <<"joe's app">>},

    Headers = rabbit_stomp_util:message_headers(Properties),

    Expected = [
                {"content-type", "text/plain"},
                {"content-encoding", "UTF-8"},
                {"persistent", "true"},
                {"priority", "1"},
                {"correlation-id", "123"},
                {"reply-to", "something"},
                {"expiration", "my-expiration"},
                {"amqp-message-id", "M123"},
                {"timestamp", "123456"},
                {"type", "freshly-squeezed"},
                {"user-id", "joe"},
                {"app-id", "joe's app"},
                {"str", "foo"},
                {"int", "123"}
               ],

    [] = lists:subtract(Headers, Expected).

minimal_message_headers_with_no_custom(_) ->
    Properties = #'P_basic'{},

    Headers = rabbit_stomp_util:message_headers(Properties),
    Expected = [
                {"content-type", "text/plain"},
                {"content-encoding", "UTF-8"},
                {"amqp-message-id", "M123"}
               ],

    [] = lists:subtract(Headers, Expected).

%% A publisher (STOMP or AMQP 0-9-1) controls `#'P_basic'.headers`, so the
%% server-generated `message-id`, `ack`, `subscription`, `redelivered` and
%% `destination` headers take precedence over the publisher's values of the
%% same name.
headers_reserved_names_cannot_be_overridden(_) ->
    Properties = #'P_basic'{
      headers = [{<<"message-id">>, longstr, <<"publisher-message-id">>},
                 {<<"ack">>, longstr, <<"publisher-ack">>},
                 {<<"subscription">>, longstr, <<"publisher-subscription">>},
                 {<<"redelivered">>, longstr, <<"publisher-redelivered">>},
                 {<<"destination">>, longstr, <<"publisher-destination">>}]},
    Delivery = #'basic.deliver'{consumer_tag = <<"T_orders">>,
                                delivery_tag = 42,
                                exchange     = <<>>,
                                routing_key  = <<"routing-key">>,
                                redelivered  = true},

    Headers = rabbit_stomp_util:headers(
                "session123", Delivery, Properties, client, "1.2"),

    ExpectedMessageId = <<"T_orders@@session123@@42">>,
    ExpectedMessageId =
        iolist_to_binary(proplists:get_value(?HEADER_MESSAGE_ID, Headers)),
    ExpectedMessageId =
        iolist_to_binary(proplists:get_value(?HEADER_ACK, Headers)),
    "orders" = proplists:get_value(?HEADER_SUBSCRIPTION, Headers),
    true = proplists:get_value(?HEADER_REDELIVERED, Headers),
    "/queue/routing-key" = proplists:get_value(?HEADER_DESTINATION, Headers),

    %% Every header name must be unique.
    Names = [Name || {Name, _} <- Headers],
    ?assertEqual(lists:usort(Names), lists:sort(Names)),
    ?assertEqual([], [V || {_, V} <- Headers, is_list(V),
                           lists:prefix("publisher-", V)]).

headers_post_process(_) ->
    Headers  = [{"header1", "1"},
                {"header2", "12"},
                {"reply-to", "something"}],
    Expected = [{"header1", "1"},
                {"header2", "12"},
                {"reply-to", "/reply-queue/something"}],
    [] = lists:subtract(
           rabbit_stomp_util:headers_post_process(Headers), Expected).

headers_post_process_noop_replyto(_) ->
    [begin
         Headers = [{"reply-to", Prefix ++ "/something"}],
         Headers = rabbit_stomp_util:headers_post_process(Headers)
     end || Prefix <- rabbit_stomp_routing_util:dest_prefixes()].

headers_post_process_noop2(_) ->
    Headers  = [{"header1", "1"},
                {"header2", "12"}],
    Expected = [{"header1", "1"},
                {"header2", "12"}],
    [] = lists:subtract(
           rabbit_stomp_util:headers_post_process(Headers), Expected).

negotiate_version_both_empty(_) ->
    {error, no_common_version} = rabbit_stomp_util:negotiate_version([],[]).

negotiate_version_no_common(_) ->
    {error, no_common_version} =
        rabbit_stomp_util:negotiate_version(["1.2"],["1.3"]).

negotiate_version_simple_common(_) ->
    {ok, "1.2"} =
        rabbit_stomp_util:negotiate_version(["1.2"],["1.2"]).

negotiate_version_two_choice_common(_) ->
    {ok, "1.3"} =
        rabbit_stomp_util:negotiate_version(["1.2", "1.3"],["1.2", "1.3"]).

negotiate_version_two_choice_common_out_of_order(_) ->
    {ok, "1.3"} =
        rabbit_stomp_util:negotiate_version(["1.3", "1.2"],["1.2", "1.3"]).

negotiate_version_two_choice_big_common(_) ->
    {ok, "1.20.23"} =
        rabbit_stomp_util:negotiate_version(["1.20.23", "1.30.456"],
                                            ["1.20.23", "1.30.457"]).
negotiate_version_choice_mismatched_length(_) ->
    {ok, "1.2.3"} =
        rabbit_stomp_util:negotiate_version(["1.2", "1.2.3"],
                                            ["1.2.3", "1.2"]).
negotiate_version_choice_duplicates(_) ->
    {ok, "1.2"} =
        rabbit_stomp_util:negotiate_version(["1.2", "1.2"],
                                            ["1.2", "1.2"]).
trim_headers(_) ->
    #stomp_frame{headers = [{"one", "foo"}, {"two", "baz "}]} =
        rabbit_stomp_util:trim_headers(
<<<<<<< HEAD
          #stomp_frame{headers = [{"one", "  foo"}, {"two", " baz "}]}).
=======
          #stomp_frame{headers = #{<<"one">> => <<"  foo">>, <<"two">> => <<" baz ">>}}).
trim_headers_non_utf8(_) ->
    #stomp_frame{headers = #{<<"passcode">> := <<255, "x">>, <<"two">> := <<"b">>}} =
        rabbit_stomp_util:trim_headers(
          #stomp_frame{headers = #{<<"passcode">> => <<255, "x">>,
                                   <<"two">> => <<"\t\r\n\v\f b">>}}).
>>>>>>> 3b2dcfc (STOMP, Web STOMP: handle certain edge cases)

%%--------------------------------------------------------------------
%% Frame Parsing Tests
%%--------------------------------------------------------------------

ack_mode_auto(_) ->
    Frame = #stomp_frame{headers = [{"ack", "auto"}]},
    {auto, _} = rabbit_stomp_util:ack_mode(Frame).

ack_mode_auto_default(_) ->
    Frame = #stomp_frame{headers = []},
    {auto, _} = rabbit_stomp_util:ack_mode(Frame).

ack_mode_client(_) ->
    Frame = #stomp_frame{headers = [{"ack", "client"}]},
    {client, true} = rabbit_stomp_util:ack_mode(Frame).

ack_mode_client_individual(_) ->
    Frame = #stomp_frame{headers = [{"ack", "client-individual"}]},
    {client, false} = rabbit_stomp_util:ack_mode(Frame).

consumer_tag_id(_) ->
    Frame = #stomp_frame{headers = [{"id", "foo"}]},
    {ok, <<"T_foo">>, _} = rabbit_stomp_util:consumer_tag(Frame).

consumer_tag_destination(_) ->
    Frame = #stomp_frame{headers = [{"destination", "foo"}]},
    {ok, <<"Q_foo">>, _} = rabbit_stomp_util:consumer_tag(Frame).

consumer_tag_invalid(_) ->
    Frame = #stomp_frame{headers = []},
    {error, missing_destination_header} = rabbit_stomp_util:consumer_tag(Frame).

%%--------------------------------------------------------------------
%% Message ID Parsing Tests
%%--------------------------------------------------------------------

parse_valid_message_id(_) ->
    {ok, {<<"bar">>, "abc", 123}} =
        rabbit_stomp_util:parse_message_id("bar@@abc@@123").

parse_invalid_message_id(_) ->
    {error, invalid_message_id} =
        rabbit_stomp_util:parse_message_id("blah").
