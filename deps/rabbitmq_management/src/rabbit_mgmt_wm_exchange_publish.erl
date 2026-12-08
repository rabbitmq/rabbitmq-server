%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_wm_exchange_publish).

-export([init/2, resource_exists/2, allow_missing_post/2, is_authorized/2,
         allowed_methods/2,  content_types_provided/2, accept_content/2,
         content_types_accepted/2]).
-export([variances/2]).

-include_lib("rabbitmq_management_agent/include/rabbit_mgmt_records.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").

%% Kept below the Cowboy request idle timeout so that a response is
%% returned before the socket is closed.
-define(DEFAULT_PUBLISH_TIMEOUT, 30_000).

<<<<<<< HEAD
=======
-define(MAX_ROUTING_KEY_BYTES, 255).
-define(MAX_CC_BCC_BYTES, 16_384).

-define(IS_AMQP_LONG(V), (is_integer(V) andalso
                          V >= -9223372036854775808 andalso
                          V =< 9223372036854775807)).

>>>>>>> c00d3df (HTTP API: further improve validation)
%%--------------------------------------------------------------------

init(Req, _State) ->
    {cowboy_rest, rabbit_mgmt_headers:set_common_permission_headers(Req, ?MODULE), #context{}}.

variances(Req, Context) ->
    {[<<"accept-encoding">>, <<"origin">>], Req, Context}.

allowed_methods(ReqData, Context) ->
    {[<<"POST">>, <<"OPTIONS">>], ReqData, Context}.

content_types_provided(ReqData, Context) ->
   {rabbit_mgmt_util:responder_map(to_json), ReqData, Context}.

resource_exists(ReqData0, Context) ->
    case rabbit_mgmt_wm_exchange:exchange(ReqData0) of
        not_found ->
            ReqData1 = rabbit_mgmt_util:set_resp_not_found(<<"exchange_not_found">>, ReqData0),
            {false, ReqData1, Context};
        _ ->
            {true, ReqData0, Context}
    end.

allow_missing_post(ReqData, Context) ->
    {false, ReqData, Context}.

content_types_accepted(ReqData, Context) ->
   {[{{<<"application">>, <<"json">>, '*'}, accept_content}], ReqData, Context}.

accept_content(ReqData, Context) ->
    case rabbit_alarm:get_alarms() of
        [] ->
            rabbit_mgmt_util:post_respond(do_it(ReqData, Context));
        Alarms ->
            Resources = lists:usort([R || {{resource_limit, R, _}, _} <- Alarms]),
            Reason = rabbit_misc:format(
                       "Publishing is blocked by a resource alarm: ~ts",
                       [lists:join(", ", [atom_to_list(R) || R <- Resources])]),
            rabbit_mgmt_util:service_unavailable(Reason, ReqData, Context)
    end.

do_it(ReqData0, Context) ->
    VHost = rabbit_mgmt_util:vhost(ReqData0),
    X = rabbit_mgmt_util:id(exchange, ReqData0),
    rabbit_mgmt_util:with_decode(
      [routing_key, properties, payload, payload_encoding], ReqData0, Context,
      fun ([RoutingKey, Props0, Payload0, Enc], _, ReqData)
            when is_binary(Payload0), is_binary(RoutingKey) ->
<<<<<<< HEAD
=======
              byte_size(RoutingKey) > ?MAX_ROUTING_KEY_BYTES andalso
                  throw({error, routing_key_too_long}),
              ok = check_cc_bcc(Props),
              case maps:get(<<"protocol">>, Json, <<"amqp091">>) of
                  <<"amqp091">> ->
                      publish_amqp091(VHost, X, RoutingKey, Props, Payload0, Enc,
                                      ReqData, Context);
                  <<"amqp">> ->
                      publish_amqp(VHost, X, RoutingKey, Props, Payload0, Enc,
                                   Json, ReqData, Context);
                  Protocol ->
                      throw({error, {unsupported_protocol, Protocol}})
              end;
          ([_RoutingKey, _Props, Payload, _Enc], _, _ReqData) when is_binary(Payload) ->
              throw({error, routing_key_not_string});
          ([_RoutingKey, _Props, _Payload, _Enc], _, _ReqData) ->
              throw({error, payload_not_string})
      end).

check_cc_bcc(Props) when is_map(Props) ->
    Headers = case maps:get(<<"headers">>, Props, #{}) of
                  H when is_map(H) -> H;
                  _ -> #{}
              end,
    Size = lists:sum([keys_size(maps:get(K, Headers, [])) ||
                         K <- [<<"CC">>, <<"BCC">>]]),
    case Size > ?MAX_CC_BCC_BYTES of
        true -> throw({error, cc_bcc_too_long});
        false -> ok
    end;
check_cc_bcc(_) ->
    ok.

keys_size(Keys) when is_list(Keys) ->
    lists:sum([byte_size(K) || K <- Keys, is_binary(K)]);
keys_size(Key) when is_binary(Key) ->
    byte_size(Key);
keys_size(_) ->
    0.

publish_amqp091(VHost, X, RoutingKey, Props0, Payload0, Enc, ReqData, Context) ->
>>>>>>> c00d3df (HTTP API: further improve validation)
              rabbit_mgmt_util:with_channel(
                VHost, ReqData, Context,
                fun (Ch) ->
                        MRef = erlang:monitor(process, Ch),
                        amqp_channel:register_confirm_handler(Ch, self()),
                        amqp_channel:register_return_handler(Ch, self()),
                        amqp_channel:call(Ch, #'confirm.select'{}),
                        Props = rabbit_mgmt_format:to_basic_properties(
                                  rabbit_mgmt_format:copy_binaries(Props0)),
                        Payload = decode(binary:copy(Payload0), Enc),
                        amqp_channel:cast(Ch, #'basic.publish'{
                                            exchange    = X,
                                            routing_key = binary:copy(RoutingKey),
                                            mandatory   = true},
                                          #amqp_msg{props   = Props,
                                                    payload = Payload}),
                        Timeout = publish_timeout(),
                        receive
                            {#'basic.return'{}, _} ->
                                receive
                                    #'basic.ack'{} ->
                                        good(MRef, false, ReqData, Context);
                                    #'basic.nack'{} ->
                                        bad(rejected, MRef, ReqData, Context)
                                after Timeout ->
                                        bad(confirm_timeout, MRef, ReqData, Context)
                                end;
                            #'basic.ack'{} ->
                                good(MRef, true, ReqData, Context);
                            #'basic.nack'{} ->
                                bad(rejected, MRef, ReqData, Context);
                            {'DOWN', _, _, _, Err} ->
                                bad(Err, ReqData, Context)
                        after Timeout ->
                                bad(confirm_timeout, MRef, ReqData, Context)
                        end
                end);
          ([_RoutingKey, _Props, Payload, _Enc], _, _ReqData) when is_binary(Payload) ->
              throw({error, routing_key_not_string});
          ([_RoutingKey, _Props, _Payload, _Enc], _, _ReqData) ->
              throw({error, payload_not_string})
      end).

good(MRef, Routed, ReqData, Context) ->
    erlang:demonitor(MRef),
    rabbit_mgmt_util:reply([{routed, Routed}], ReqData, Context).

bad(Reason, MRef, ReqData, Context) ->
    erlang:demonitor(MRef),
    bad(Reason, ReqData, Context).

bad({shutdown, {connection_closing,
                {server_initiated_close, Code, Reason}}}, ReqData, Context) ->
    rabbit_mgmt_util:bad_request_exception(Code, Reason, ReqData, Context);

bad({shutdown, {server_initiated_close, Code, Reason}}, ReqData, Context) ->
    rabbit_mgmt_util:bad_request_exception(Code, Reason, ReqData, Context);
bad(rejected, ReqData, Context) ->
    Msg = "Unable to publish message. Check queue limits.",
    rabbit_mgmt_util:bad_request_exception(rejected, Msg, ReqData, Context);
bad({{coordinator_unavailable, _}, _}, ReqData, Context) ->
    Msg = "Unable to publish message. Coordinator unavailable.",
    rabbit_mgmt_util:bad_request_exception(rejected, Msg, ReqData, Context);
bad(confirm_timeout, ReqData, Context) ->
    Msg = "Timed out waiting for a publisher confirm. The message may still "
          "have been enqueued. Check the health of the queues bound to this exchange.",
    rabbit_mgmt_util:bad_request_exception(confirm_timeout, Msg, ReqData, Context).

publish_timeout() ->
    application:get_env(rabbitmq_management, publish_timeout,
                        ?DEFAULT_PUBLISH_TIMEOUT).

is_authorized(ReqData, Context) ->
    rabbit_mgmt_util:is_authorized_vhost(ReqData, Context).

%%--------------------------------------------------------------------

decode(Payload, <<"string">>) -> Payload;
decode(Payload, <<"base64">>) -> rabbit_mgmt_util:b64decode_or_throw(Payload);
decode(_Payload, Enc)         -> throw({error, {unsupported_encoding, Enc}}).
