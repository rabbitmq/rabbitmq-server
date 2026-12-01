%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_wm_vhost).

-export([init/2, resource_exists/2, to_json/2,
         content_types_provided/2, content_types_accepted/2,
         is_authorized/2, allowed_methods/2, accept_content/2,
         delete_resource/2, id/1]).
-export([variances/2]).

-import(rabbit_misc, [pget/2]).

-include_lib("rabbitmq_management_agent/include/rabbit_mgmt_records.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-define(MAX_VHOST_TAGS, 32).

-dialyzer({nowarn_function, accept_content/2}).

%%--------------------------------------------------------------------

init(Req, _State) ->
    {cowboy_rest, rabbit_mgmt_headers:set_common_permission_headers(Req, ?MODULE), #context{}}.

variances(Req, Context) ->
    {[<<"accept-encoding">>, <<"origin">>], Req, Context}.

content_types_provided(ReqData, Context) ->
   {rabbit_mgmt_util:responder_map(to_json), ReqData, Context}.

content_types_accepted(ReqData, Context) ->
   {[{'*', accept_content}], ReqData, Context}.

allowed_methods(ReqData, Context) ->
    {[<<"HEAD">>, <<"GET">>, <<"PUT">>, <<"DELETE">>, <<"OPTIONS">>], ReqData, Context}.

resource_exists(ReqData, Context) ->
    {rabbit_vhost:exists(id(ReqData)), ReqData, Context}.

to_json(ReqData, Context) ->
    try
        Id = id(ReqData),
        case rabbit_mgmt_util:disable_stats(ReqData) of
            false ->
                rabbit_mgmt_util:reply(
                  hd(rabbit_mgmt_db:augment_vhosts(
                       [rabbit_vhost:info(Id)], rabbit_mgmt_util:range(ReqData))),
                  ReqData, Context);
            true ->
                rabbit_mgmt_util:reply(rabbit_vhost:info(Id), ReqData, Context)
        end
    catch
        {error, invalid_range_parameters, Reason} ->
            rabbit_mgmt_util:bad_request(iolist_to_binary(Reason), ReqData, Context)
    end.

accept_content(ReqData0, Context = #context{user = #user{username = Username}}) ->
    Name = id(ReqData0),
    rabbit_mgmt_util:with_decode(
      [], ReqData0, Context,
      fun(_, BodyMap, ReqData) ->
              Trace = rabbit_mgmt_util:parse_bool(maps:get(tracing, BodyMap, undefined)),
              Description = rabbit_mgmt_format:copy_binaries(
                              maps:get(description, BodyMap, <<"">>)),
              Tags = rabbit_mgmt_format:copy_binaries(maps:get(tags, BodyMap, <<"">>)),
              %% defaultqueuetype was an unfortunate name picked originally for 3.11.0,
              %% so fall back to it. See rabbitmq/rabbitmq-server#7734.
              FallbackQT = maps:get(defaultqueuetype, BodyMap, undefined),
              DefaultQT = maps:get(default_queue_type, BodyMap, FallbackQT),
              case validate_request(Tags, DefaultQT) of
                  ok ->
                      case rabbit_vhost:put_vhost(Name, Description, Tags, DefaultQT, Trace, Username) of
                          ok ->
                              {true, ReqData, Context};
                          {error, timeout} ->
                              rabbit_mgmt_util:internal_server_error(
                                timeout,
                                "Timed out waiting for the vhost to initialise",
                                ReqData0, Context);
                          {error, invalid_queue_type, DQT} ->
                              BackstopMsg = case rabbit_queue_type:validate_default_queue_type(DQT) of
                                                {error, M} -> M;
                                                ok -> <<"invalid default_queue_type">>
                                            end,
                              rabbit_mgmt_util:bad_request(BackstopMsg, ReqData, Context);
                          {error, E} ->
                              Reason = iolist_to_binary(
                                         io_lib:format(
                                           "Error occurred while adding vhost: ~tp",
                                           [E])),
                              rabbit_mgmt_util:internal_server_error(
                                Reason, ReqData0, Context);
                          {'EXIT', {vhost_limit_exceeded,
                              Explanation}} ->
                              rabbit_mgmt_util:bad_request(list_to_binary(Explanation), ReqData, Context)
                      end;
                  {error, Msg} ->
                      rabbit_mgmt_util:bad_request(Msg, ReqData, Context)
              end
      end).

validate_request(Tags, DefaultQT) ->
    case validate_tag_count(Tags) of
        ok ->
            rabbit_queue_type:validate_default_queue_type(DefaultQT);
        {error, _} = Err ->
            Err
    end.

%% Tags are converted to atoms, so the count is checked before that happens.
validate_tag_count(Tags) ->
    N = case Tags of
            Bin when is_binary(Bin) -> length(binary:split(Bin, <<",">>, [global]));
            List when is_list(List) -> length(List);
            _                       -> 0
        end,
    case N =< ?MAX_VHOST_TAGS of
        true ->
            ok;
        false ->
            Msg = rabbit_misc:format("A virtual host can have at most ~b tags (received ~b)",
                                     [?MAX_VHOST_TAGS, N]),
            {error, iolist_to_binary(Msg)}
    end.

delete_resource(ReqData, Context = #context{user = #user{username = Username}}) ->
    VHost = id(ReqData),
    case rabbit_vhost:delete(VHost, Username) of
        ok ->
            {true, ReqData, Context};
        {error, protected_from_deletion} ->
            Msg = "Refusing to delete virtual host '~ts' because it is protected from deletion",
            Reason = iolist_to_binary(io_lib:format(Msg, [VHost])),
            ?LOG_ERROR(Msg, [VHost]),
            rabbit_mgmt_util:precondition_failed(Reason, ReqData, Context);
        {error, timeout} ->
            rabbit_mgmt_util:internal_server_error(
              timeout,
              "Timed out waiting for the virtual host to be deleted",
              ReqData, Context);
        {error, E} ->
            Reason = iolist_to_binary(
                       io_lib:format(
                         "Error occurred while deleting virtual host '~tp'",
                         [E])),
            rabbit_mgmt_util:internal_server_error(
              Reason, ReqData, Context)
    end.

is_authorized(ReqData, Context) ->
    rabbit_mgmt_util:is_authorized_admin(ReqData, Context).

%%--------------------------------------------------------------------

id(ReqData) ->
    case rabbit_mgmt_util:id(vhost, ReqData) of
      [Value] -> Value;
      Value   -> Value
    end.
