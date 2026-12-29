%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_util).

%% TODO sort all this out; maybe there's scope for rabbit_mgmt_request?

-export([is_authorized/2, is_authorized/4, is_authorized_admin/2, is_authorized_admin/4,
         is_authorized_admin/3, vhost/1, vhost_from_headers/1]).
-export([is_authorized_vhost/2, is_authorized_user/3,
         is_authorized_user/4, is_authorized_user/5,
         is_authorized_monitor/2, is_authorized_policies/2,
         is_authorized_vhost_visible/2,
         is_authorized_vhost_visible_for_monitoring/2,
         is_authorized_global_parameters/2]).
-export([user/1, close_reason/1, get_node/1]).
-export([bad_request/3, bad_request/4, service_unavailable/3, bad_request_exception/4,
         internal_server_error/3, internal_server_error/4, precondition_failed/3,
         id/2, parse_bool/1, parse_int/1, redirect_to_home/3, timeout/2]).
-export([decode_json/1, with_decode/4, with_ids/4, not_found/3, not_authorised/3]).
-export([with_channel/4, with_channel/5]).
-export([props_to_method/2, props_to_method/4]).
-export([all_or_one_vhost/2, all_or_one_vhost/3, reply/3, responder_map/1,
         filter_vhost/3]).
-export([filter_conn_ch_list/3, filter_user/2, list_login_vhosts/2,
         list_login_vhosts_names/2]).
-export([filter_tracked_conn_list/3]).
-export([with_decode/5, decode/1, decode/2,
         args/1, read_complete_body/1, read_complete_body_with_limit/2,
         read_urlencoded_body/1]).
-export([reply_list/3, reply_list/5, reply_list/4,
         sort_list/2, destination_type/1, reply_list_or_paginate/3
         ]).
-export([post_respond/1, columns/1, is_monitor/1]).
-export([list_visible_vhosts/1, list_visible_vhosts_names/1,
         b64decode_or_throw/1, no_range/0, range/1,
         range_ceil/1, list_range/1, list_range_ceil/1, floor/2, ceil/1, ceil/2]).
-export([pagination_params/1,
         maybe_filter_by_keyword/4,
         get_value_param/2,
         augment_resources/6
        ]).
-export([direct_request/6]).
-export([qs_val/2]).
-export([get_path_prefix/0]).
-export([prefixed_path/1]).
-export([catch_no_such_user_or_vhost/2]).
-export([method_not_allowed/3]).

-export([disable_stats/0, disable_stats/1, enable_queue_totals/1]).

-export([set_resp_not_found/2]).

-export([is_protected_user/1]).

-import(rabbit_misc, [pget/2]).

-include("rabbit_mgmt.hrl").
-include_lib("rabbitmq_management_agent/include/rabbit_mgmt_records.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("kernel/include/logger.hrl").

-define(FRAMING, rabbit_framing_amqp_0_9_1).
-define(DEFAULT_PAGE_SIZE, 100).
-define(MAX_PAGE_SIZE, 500).

-define(MAX_RANGE, 500).
-define(MAX_LIST_RANGE, 60).
-define(MAX_FILTER_LENGTH, 1024).
-define(MAX_FILTERED_VALUE_LENGTH, 1024).

%% Erlang's own ceiling for a receive/gen_server/gen_event/rpc timeout value.
-define(MAX_HTTP_TIMEOUT, 4294967295).

-record(pagination, {page = undefined, page_size = undefined,
                     name = undefined, use_regex = undefined,
                     filter_field = [<<"name">>] :: [binary()]}).

-record(aug_ctx, {req_data :: cowboy_req:req(),
                  pagination :: #pagination{},
                  sort = [] :: [atom()],
                  columns = [] :: [atom()],
                  data :: term()}).

%%--------------------------------------------------------------------

is_authorized(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized(ReqData,
                                           Context,
                                           auth_config()).

is_authorized_admin(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_admin(ReqData,
                                                 Context,
                                                 auth_config()).

is_authorized(ReqData, Context, ErrorMsg, Fun) ->
    rabbit_web_dispatch_access_control:is_authorized(ReqData,
                                            Context, ErrorMsg, Fun, auth_config()).

is_authorized_admin(ReqData, Context, Token) ->
    AuthConfig = auth_config(),
    rabbit_web_dispatch_access_control:is_authorized(
      ReqData, Context,
      <<"">>, Token, <<"Not administrator user">>,
      fun(#user{tags = Tags}) ->
              rabbit_web_dispatch_access_control:is_admin(Tags)
      end, AuthConfig).

is_authorized_admin(ReqData, Context, Username, Password) ->
    rabbit_web_dispatch_access_control:is_authorized_admin(ReqData,
                                                 Context,
                                                 Username,
                                                 Password,
                                                 auth_config()).

is_authorized_monitor(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_monitor(ReqData,
                                                   Context,
                                                   auth_config()).

is_authorized_vhost(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_vhost(ReqData,
                                                 Context,
                                                 auth_config()).

is_authorized_vhost_visible(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_vhost_visible(ReqData,
                                                         Context,
                                                         auth_config()).

is_authorized_vhost_visible_for_monitoring(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_vhost_visible_for_monitoring(ReqData,
                                                                        Context,
                                                                        auth_config()).

auth_config() ->
    BasicAuthEnabled = not get_bool_env(rabbitmq_management, disable_basic_auth, false),
    BearerTokenParser =
        case application:get_env(rabbitmq_management, credential_encryption_secret, undefined) of
            undefined -> undefined;
            Secret ->
                Key = rabbit_mgmt_basic_credentials_token:derive_key(Secret),
                fun(Token) ->
                    case rabbit_mgmt_basic_credentials_token:verify(Token, Key) of
                        {ok, U, P, ExpiresAt} ->
                            Now = erlang:system_time(second),
                            if
                                Now >= ExpiresAt ->
                                    {error, <<"Invalid token: expired">>};
                                true ->
                                    {basic, U, P}
                            end;
                        {error, not_an_encrypted_token} -> {bearer, Token};
                        {error, _Reason}                -> {error, <<"Invalid token">>}
                    end
                end
        end,
    #auth_settings{auth_realm          = ?AUTH_REALM,
                   basic_auth_enabled  = BasicAuthEnabled,
                   bearer_token_parser = BearerTokenParser,
                   cross_site_origin_allowed = fun rabbit_mgmt_cors:is_origin_allowed/1}.

disable_stats() ->
    not rabbit_mgmt_agent_config:is_metrics_collector_enabled() orelse
    not rabbit_mgmt_features:are_stats_enabled().

disable_stats(ReqData) ->
    MgmtOnly = case qs_val(<<"disable_stats">>, ReqData) of
                   <<"true">> -> true;
                   _ -> false
               end,
    MgmtOnly orelse disable_stats().

enable_queue_totals(ReqData) ->
    EnableTotals = case qs_val(<<"enable_queue_totals">>, ReqData) of
                       <<"true">> -> true;
                       _ -> false
                   end,
    EnableTotals orelse get_bool_env(rabbitmq_management, enable_queue_totals, false).

get_bool_env(Application, Par, Default) ->
    case application:get_env(Application, Par, Default) of
        true -> true;
        false -> false;
        Other ->
            ?LOG_WARNING("Invalid configuration for application ~tp: ~tp set to ~tp",
                               [Application, Par, Other]),
            Default
    end.

get_authz_data(ReqData) ->
    {PeerAddress, _PeerPort} = cowboy_req:peer(ReqData),
    {ip, PeerAddress}.

%% Used for connections / channels. A normal user can only see / delete
%% their own stuff. Monitors can see other users' and delete their
%% own. Admins can do it all.
is_authorized_user(ReqData, Context, ItemOrFun) ->
    rabbit_web_dispatch_access_control:is_authorized_user(ReqData,
                                                Context,
                                                ItemOrFun,
                                                auth_config()).

%% For policies / parameters. Like is_authorized_vhost but you have to
%% be a policymaker.
is_authorized_policies(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_policies(ReqData,
                                                    Context,
                                                    auth_config()).

%% For global parameters. Must be policymaker.
is_authorized_global_parameters(ReqData, Context) ->
    rabbit_web_dispatch_access_control:is_authorized_global_parameters(ReqData,
                                                             Context,
                                                             auth_config()).

%% is_basic_auth_disabled() ->
%%     get_bool_env(rabbitmq_management, disable_basic_auth, false).

%% is_oauth2_enabled() ->
%%     get_bool_env(rabbitmq_management, oauth_enabled, false).

is_authorized_user(ReqData, Context, Username, Password) ->

    rabbit_web_dispatch_access_control:is_authorized_user(ReqData,
                                                Context,
                                                Username,
                                                Password,
                                                auth_config()).

is_authorized_user(ReqData, Context, Username, Password, ReplyWhenFailed) ->
    rabbit_web_dispatch_access_control:is_authorized_user(ReqData,
                                                Context,
                                                Username,
                                                Password,
                                                ReplyWhenFailed,
                                                auth_config()).

is_protected_user(Username) ->
    case rabbit_auth_backend_internal:lookup_user(Username) of
        {ok, User} ->
            Tags = internal_user:get_tags(User),
            rabbit_web_dispatch_access_control:is_protected_user(Tags);
        {error, _} -> false
    end.

vhost_from_headers(ReqData) ->
    rabbit_web_dispatch_access_control:vhost_from_headers(ReqData).

vhost(ReqData) ->
    rabbit_web_dispatch_access_control:vhost(ReqData).

user(ReqData) ->
  case id(user, ReqData) of
    none     -> not_found;
    Username ->
      case rabbit_auth_backend_internal:exists(Username) of
        true  -> Username;
        false -> not_found
      end
  end.

destination_type(ReqData) ->
    case id(dtype, ReqData) of
        <<"e">> -> exchange;
        <<"q">> -> queue
    end.

%% Provides a map of content type-to-responder that are supported by
%% reply/3. The map can be used in the content_types_provided/2 callback
%% used by cowboy_rest. Responder functions must be
%% exported from the caller module and must use reply/3
%% under the hood.
responder_map(FunctionName) ->
    [
      {<<"application/json">>, FunctionName},
      {<<"application/bert">>, FunctionName}
    ].

reply({stop, _, _} = Reply, _ReqData, _Context) ->
    Reply;
reply(Facts, ReqData, Context) ->
    reply0(extract_columns(Facts, ReqData), ReqData, Context).

reply0(Facts, ReqData, Context) ->
    ReqData1 = cowboy_req:set_resp_header(<<"cache-control">>, "no-cache", ReqData),
    case maps:get(media_type, ReqData1, undefined) of
        {<<"application">>, <<"bert">>, _} ->
            {term_to_binary(Facts), ReqData1, Context};
        _ ->
            {rabbit_json:encode(rabbit_mgmt_format:prepare_for_encoding(Facts)),
             ReqData1, Context}
    end.

reply_list(Facts, ReqData, Context) ->
    reply_list(Facts, ["vhost", "name"], ReqData, Context, undefined).

reply_list(Facts, DefaultSorts, ReqData, Context) ->
    reply_list(Facts, DefaultSorts, ReqData, Context, undefined).

get_value_param(Name, ReqData) ->
    case qs_val(Name, ReqData) of
        undefined -> undefined;
        Bin       -> binary_to_list(Bin)
    end.

get_sorts_param(ReqData, Def) ->
    case get_value_param(<<"sort">>, ReqData) of
        undefined ->
            Def;
        [] ->
            Def;
        S ->
            [S]
    end.

reply_list(Facts, DefaultSorts, ReqData, Context, Pagination) ->
    SortList =
        sort_list_and_paginate(
              Facts,
              DefaultSorts,
              get_sorts_param(ReqData, undefined),
              get_sort_reverse(ReqData), Pagination),

    reply(SortList, ReqData, Context).

-spec get_sort_reverse(cowboy_req:req()) -> boolean().
get_sort_reverse(ReqData) ->
    case get_value_param(<<"sort_reverse">>, ReqData) of
        "true" -> true;
        _      -> false
    end.

with_valid_pagination(ReqData, Context, Fun) ->
    try
        Pagination = pagination_params(ReqData),
        Fun(Pagination)
    catch error:badarg ->
        Reason = iolist_to_binary(
               io_lib:format("Pagination parameters are invalid", [])),
        invalid_pagination(bad_request, Reason, ReqData, Context);
      {error, ErrorType, S} ->
            Reason = iolist_to_binary(S),
            invalid_pagination(ErrorType, Reason, ReqData, Context)
    end.

reply_list_or_paginate(Facts, ReqData, Context) ->
    with_valid_pagination(
      ReqData, Context,
      fun(Pagination) ->
              reply_list(Facts, ["vhost", "name"], ReqData, Context, Pagination)
      end).

merge_sorts(DefaultSorts, Extra) ->
    case Extra of
        undefined -> DefaultSorts;
        Extra ->
            %% it is possible that the extra sorts have an overlap with default
            lists:uniq(Extra ++ DefaultSorts)
    end.

%% Resource augmentation. Works out the most optimal configuration of the operations:
%% sort, page, augment and executes it returning the result.

column_strategy(all, _) -> extended;
column_strategy(Cols, BasicColumns) ->
    case Cols -- BasicColumns of
        [] -> basic;
        _ -> extended
    end.

filter_columns(#pagination{name = Name, filter_field = [Key | _]})
  when is_list(Name), Name =/= "" ->
    [binary_to_list(Key)];
filter_columns(_) ->
    [].

% columns are [[binary()]] - this takes the first item
columns_as_strings(all) -> all;
columns_as_strings(Columns0) ->
    [rabbit_data_coercion:to_list(C) || [C | _] <- Columns0].

augment_resources(Resources, DefaultSort, BasicColumns, ReqData, Context,
                  AugmentFun) ->
    with_valid_pagination(ReqData, Context,
                          fun (Pagination) ->
                                  augment_resources0(Resources, DefaultSort,
                                                     BasicColumns, Pagination,
                                                     ReqData, AugmentFun)
                          end).

augment_resources0(Resources, DefaultSort, BasicColumns, Pagination, ReqData,
                   AugmentFun) ->
    SortFun = fun (AugCtx) -> sort(DefaultSort, AugCtx) end,
    AugFun = fun (AugCtx) -> augment(AugmentFun, AugCtx) end,
    PageFun = fun page/1,
    %% Sort needs to be a list of, erm, strings which are lists
    Sort = get_sorts_param(ReqData, DefaultSort),
    Columns = columns(ReqData),
    ColumnsAsStrings = columns_as_strings(Columns),
    SortAndFilter = Sort ++ filter_columns(Pagination),
    Pipeline =
        case {Pagination =/= undefined,
              column_strategy(SortAndFilter, BasicColumns),
              column_strategy(ColumnsAsStrings, BasicColumns)} of
            {false, basic, basic} -> % no pagination, no extended fields
                [SortFun];
            {false, _, _} ->
                % no pagination, extended columns means we need to augment all - SLOW
                [AugFun, SortFun];
            {true, basic, basic} ->
                [SortFun, PageFun];
            {true, extended, _} ->
                Path = cowboy_req:path(ReqData),
                ?LOG_DEBUG("HTTP API: ~s slow query mode requested - extended sort or filter on ~0p",
                                 [Path, SortAndFilter]),
                % pagination with extended sort or filter columns - SLOW!
                [AugFun, SortFun, PageFun];
            {true, basic, extended} ->
                % pagination with extended columns and sorting on basic
                % here we can reduce the augmentation set before
                % augmenting
                [SortFun, PageFun, AugFun]
        end,
    #aug_ctx{data = {_, Reply}} = run_augmentation(
                                    #aug_ctx{req_data = ReqData,
                                             pagination = Pagination,
                                             sort = Sort,
                                             columns = Columns,
                                             data = {loaded, Resources}},
                                    Pipeline),
    rabbit_mgmt_format:strip_pids(Reply).

run_augmentation(C, []) -> C;
run_augmentation(C, [Next | Rem]) ->
    C2 = Next(C),
    run_augmentation(C2, Rem).

sort(DefaultSort, Ctx = #aug_ctx{data = Data0,
                                 req_data = ReqData,
                                 sort = Sort}) ->
    Data1 = get_data(Data0),
    Data = sort_list(Data1, DefaultSort, Sort,
                     get_sort_reverse(ReqData)),
    Ctx#aug_ctx{data = update_data(Data0, {sorted, Data})}.

page(Ctx = #aug_ctx{data = Data0,
                    pagination = Pagination}) ->
    Data = filter_and_paginate(get_data(Data0), Pagination),
    Ctx#aug_ctx{data = update_data(Data0, {paged, Data})}.

update_data({paged, Old}, New) ->
    {paged, rabbit_misc:pset(items, get_data(New), Old)};
update_data(_, New) ->
    New.

augment(AugmentFun, Ctx = #aug_ctx{data = Data0, req_data = ReqData}) ->
    Data1 = get_data(Data0),
    Data = AugmentFun(Data1, ReqData),
    Ctx#aug_ctx{data = update_data(Data0, {augmented, Data})}.

get_data({paged, Data}) ->
    rabbit_misc:pget(items, Data);
get_data({_, Data}) ->
    Data.

get_path_prefix() ->
    EnvPrefix = rabbit_misc:get_env(rabbitmq_management, path_prefix, ""),
    fixup_prefix(EnvPrefix).

fixup_prefix("") ->
    "";
fixup_prefix([Char|_Rest]=EnvPrefix) when is_list(EnvPrefix), Char =:= $/ ->
    EnvPrefix;
fixup_prefix(EnvPrefix) when is_list(EnvPrefix) ->
    "/" ++ EnvPrefix;
fixup_prefix(EnvPrefix) when is_binary(EnvPrefix) ->
    fixup_prefix(rabbit_data_coercion:to_list(EnvPrefix)).

%% Prepends the configured path prefix to Path, returning a binary.
%% Used wherever a cookie or redirect path must reflect the management
%% plugin's configured path_prefix.
prefixed_path(Path) ->
    iolist_to_binary([get_path_prefix(), Path]).

%% XXX sort_list_and_paginate/2 is a more proper name for this function, keeping it
%% with this name for backwards compatibility
-spec sort_list([Fact], [string()]) -> [Fact] when
      Fact :: [{atom(), term()}].
sort_list(Facts, Sorts) -> sort_list_and_paginate(Facts, Sorts, undefined, false,
  undefined).

-spec sort_list([Fact], [SortColumn], [SortColumn] | undefined, boolean()) -> [Fact] when
      Fact :: [{atom(), term()}],
      SortColumn :: string().
sort_list(Facts, _, [], _) ->
    %% Do not sort when we are explicitly requested to sort with an
    %% empty sort columns list. Note that this clause won't match when
    %% 'sort' parameter is not provided in a HTTP request at all.
    Facts;
sort_list(Facts, DefaultSorts, Sort, Reverse) ->
    SortList = merge_sorts(DefaultSorts, Sort),
    %% lists:sort/2 is much more expensive than lists:sort/1
    Sorted = [V || {_K, V} <- lists:sort(
                                [{sort_key(F, SortList), F} || F <- Facts])],
    maybe_reverse(Sorted, Reverse).

sort_list_and_paginate(Facts, DefaultSorts, Sort, Reverse, Pagination) ->
    filter_and_paginate(sort_list(Facts, DefaultSorts, Sort, Reverse), Pagination).

filter_and_paginate(Sorted, Pagination) ->
    ContextList = maybe_filter_context(Sorted, Pagination),
    range_filter(ContextList, Pagination, Sorted).

%%
%% Filtering functions
%%
maybe_filter_context(List, #pagination{name = Name, use_regex = UseRegex,
                                       filter_field = FilterField}) when
      is_list(Name), length(Name) > 0 ->
    Match = matcher(Name, UseRegex),
    lists:filter(fun(Item) -> Match(filter_value(FilterField, Item)) end, List);
%% Here it is backward with the other API(s), that don't filter the data
maybe_filter_context(List, _) ->
    List.

matcher(ValueTag, "true") ->
    case rabbit_re:compile(ValueTag, [caseless]) of
        {ok, MP} ->
            fun(undefined) ->
                    false;
               (Value) when byte_size(Value) > ?MAX_FILTERED_VALUE_LENGTH ->
                    false;
               (Value) ->
                    rabbit_re:run(Value, MP, [{capture, none}]) =:= match
            end;
        {error, _} ->
            fun(_) -> false end
    end;
matcher(ValueTag, _) ->
    Pattern = lowercase_bytes(list_to_binary(ValueTag)),
    fun(undefined) ->
            false;
       (Value) ->
            Prefix = binary:part(Value, 0, min(byte_size(Value), ?MAX_FILTERED_VALUE_LENGTH)),
            binary:match(lowercase_bytes(Prefix), Pattern) =/= nomatch
    end.

lowercase_bytes(Bin) ->
    list_to_binary(string:lowercase(binary_to_list(Bin))).

maybe_filter_by_keyword(Field, ValueTag, Item, UseRegex) when
      is_list(ValueTag), length(ValueTag) > 0 ->
    (matcher(ValueTag, UseRegex))(filter_value(Field, Item));
maybe_filter_by_keyword(_, _, _, _) ->
    true.

%% Returns the value at a field path, such as [<<"client_properties">>,
%% <<"product">>], as the text the filter is matched against.
filter_value(Field, Item) when is_atom(Field) ->
    filter_value([a2b(Field)], Item);
filter_value(Path, Item) ->
    filter_text(lists:foldl(fun (Key, Acc) -> pget_bin(Key, Acc, undefined) end,
                            Item, Path)).

%% Returns undefined for values that cannot be matched, such as
%% missing values, tables and arrays.
filter_text(V) when is_binary(V)  -> V;
filter_text(V) when is_integer(V) -> integer_to_binary(V);
filter_text(V) when is_float(V)   -> float_to_binary(V, [short]);
filter_text(undefined)            -> undefined;
%% Encoded as JSON null.
filter_text('')                   -> undefined;
%% Omitted from the reply by rabbit_mgmt_format:strip_pids/1.
filter_text(unknown)              -> undefined;
filter_text(V) when is_atom(V)    -> atom_to_binary(V, utf8);
filter_text(_)                    -> undefined.

validate_name_filter(Name) when length(Name) > ?MAX_FILTER_LENGTH ->
    throw({error, invalid_pagination_parameters,
           "name filter is too long"});
validate_name_filter(Name) ->
    Name.

validate_filter_field(undefined) ->
    [<<"name">>];
validate_filter_field("") ->
    [<<"name">>];
validate_filter_field(Field) when length(Field) > ?MAX_FILTER_LENGTH ->
    throw({error, invalid_pagination_parameters,
           "filter field is too long"});
validate_filter_field(Field) ->
    case [list_to_binary(K) || K <- string:lexemes(Field, ".")] of
        [] ->
            throw({error, invalid_pagination_parameters,
                   "filter field is invalid"});
        Path ->
            Path
    end.

filter_field_param(ReqData) ->
    validate_filter_field(get_value_param(<<"filter_field">>, ReqData)).

check_request_param(V, ReqData) ->
    case qs_val(V, ReqData) of
	undefined -> undefined;
	Str       -> list_to_integer(binary_to_list(Str))
    end.

%% Validates and returns pagination parameters:
%% Page is assumed to be > 0, PageSize > 0 PageSize <= ?MAX_PAGE_SIZE
pagination_params(ReqData) ->
    PageNum  = check_request_param(<<"page">>, ReqData),
    PageSize = check_request_param(<<"page_size">>, ReqData),
    Name = get_value_param(<<"name">>, ReqData),
    UseRegex = get_value_param(<<"use_regex">>, ReqData),
    case {PageNum, PageSize} of
        {undefined, _} ->
            undefined;
    {PageNum, undefined} when is_integer(PageNum) andalso PageNum > 0 ->
            #pagination{page = PageNum, page_size = ?DEFAULT_PAGE_SIZE,
                name = validate_name_filter(Name), use_regex = UseRegex,
                filter_field = filter_field_param(ReqData)};
        {PageNum, PageSize}  when is_integer(PageNum)
                                  andalso is_integer(PageSize)
                                  andalso (PageNum > 0)
                                  andalso (PageSize > 0)
                                  andalso (PageSize =< ?MAX_PAGE_SIZE) ->
            #pagination{page = PageNum, page_size = PageSize,
                name = validate_name_filter(Name), use_regex = UseRegex,
                filter_field = filter_field_param(ReqData)};
        _ -> throw({error, invalid_pagination_parameters,
                    io_lib:format("Invalid pagination parameters: page number ~tp, page size ~tp",
                                  [PageNum, PageSize])})
    end.

-spec maybe_reverse([any()], string() | boolean()) -> [any()].
maybe_reverse([], _) ->
    [];
maybe_reverse(RangeList, true) when is_list(RangeList) ->
    lists:reverse(RangeList);
maybe_reverse(RangeList, false) ->
    RangeList.

%% for backwards compatibility, does not filter the list
range_filter(List, undefined, _)
      -> List;

range_filter(List, RP = #pagination{page = PageNum, page_size = PageSize},
	     TotalElements) ->
    Offset = (PageNum - 1) * PageSize + 1,
    try
        range_response(sublist(List, Offset, PageSize), RP, List,
		       TotalElements)
    catch
        error:function_clause ->
            Reason = io_lib:format(
               "Page out of range, page: ~tp page size: ~tp, len: ~tp",
               [PageNum, PageSize, length(List)]),
            throw({error, page_out_of_range, Reason})
    end.

%% Injects pagination information into
range_response([], #pagination{page = PageNum, page_size = PageSize},
    TotalFiltered, TotalElements) ->
    TotalPages = trunc((length(TotalFiltered) + PageSize - 1) / PageSize),
    [{total_count, length(TotalElements)},
     {item_count, 0},
     {filtered_count, length(TotalFiltered)},
     {page, PageNum},
     {page_size, PageSize},
     {page_count, TotalPages},
     {items, []}
    ];
range_response(List, #pagination{page = PageNum, page_size = PageSize},
    TotalFiltered, TotalElements) ->
    TotalPages = trunc((length(TotalFiltered) + PageSize - 1) / PageSize),
    [{total_count, length(TotalElements)},
     {item_count, length(List)},
     {filtered_count, length(TotalFiltered)},
     {page, PageNum},
     {page_size, PageSize},
     {page_count, TotalPages},
     {items, List}
    ].

sort_key(_Item, []) ->
    [];
sort_key(Item, [Sort | Sorts]) ->
    [get_dotted_value(Sort, Item) | sort_key(Item, Sorts)].

get_dotted_value(Key, Item) ->
    Keys = string:lexemes(Key, "."),
    get_dotted_value0(Keys, Item).

get_dotted_value0([Key], Item) ->
    %% Put "nothing" before everything else, in number terms it usually
    %% means 0.
    pget_bin(list_to_binary(Key), Item, 0);
get_dotted_value0([Key | Keys], Item) ->
    get_dotted_value0(Keys, pget_bin(list_to_binary(Key), Item, [])).

pget_bin(Key, Map, Default) when is_map(Map) ->
    case Map of
        #{Key := V} ->
            V;
        _ ->
            try
                maps:get(binary_to_existing_atom(Key), Map, Default)
            catch
                error:badarg -> Default
            end
    end;
pget_bin(Key, List, Default) when is_list(List) ->
    case lists:search(fun ({K, _V}) -> a2b(K) =:= Key;
                          (_)       -> false
                      end, List) of
        {value, {_K, V}} -> V;
        false            -> Default
    end;
pget_bin(_Key, _Other, Default) ->
    Default.
maybe_pagination(Item, false, ReqData) ->
    extract_column_items(Item, columns(ReqData));
maybe_pagination([{items, Item} | T], true, ReqData) ->
    [{items, extract_column_items(Item, columns(ReqData))} |
     maybe_pagination(T, true, ReqData)];
maybe_pagination([H | T], true, ReqData) ->
    [H | maybe_pagination(T,true, ReqData)];
maybe_pagination(Item, true, ReqData) ->
    [maybe_pagination(X, true, ReqData) || X <- Item].

extract_columns(Item, ReqData) ->
    maybe_pagination(Item, is_range_response(Item), ReqData).

%% Endpoints that do not paginate ignore the pagination parameters,
%% so the shape of the reply decides how columns are extracted. The
%% keys may be in any order, see rabbit_mgmt_format:strip_pids/1.
is_range_response([{_, _} | _] = Reply) ->
    lists:keymember(total_count, 1, Reply) andalso lists:keymember(items, 1, Reply);
is_range_response(_) ->
    false.

columns(ReqData) ->
    case qs_val(<<"columns">>, ReqData) of
        undefined -> all;
        Bin       -> [[list_to_binary(T) || T <- string:lexemes(C, ".")]
                      || C <- string:lexemes(binary_to_list(Bin), ",")]
    end.

extract_column_items(Item, all) ->
    Item;
extract_column_items(Item = [T | _], Cols) when is_tuple(T) ->
    [{K, extract_column_items(V, descend_columns(a2b(K), Cols))} ||
        {K, V} <- Item, want_column(a2b(K), Cols)];
extract_column_items(L, Cols) when is_list(L) ->
    [extract_column_items(I, Cols) || I <- L];
extract_column_items(O, _Cols) ->
    O.

% want_column(_Col, all) -> true;
want_column(Col, Cols) -> lists:any(fun([C|_]) -> C == Col end, Cols).

descend_columns(_K, [])                   -> [];
descend_columns( K, [[K]        | _Rest]) -> all;
descend_columns( K, [[K   | K2] |  Rest]) -> [K2 | descend_columns(K, Rest)];
descend_columns( K, [[_K2 | _ ] |  Rest]) -> descend_columns(K, Rest).

a2b(A) when is_atom(A) -> list_to_binary(atom_to_list(A));
a2b(B)                 -> B.

bad_request(Reason, ReqData, Context) ->
    halt_response(400, bad_request, Reason, ReqData, Context).

%% Like bad_request/3 but merges ExtraFields into the JSON response body.
%% Reason must be a binary or string.
bad_request(Reason, ExtraFields, ReqData, Context) ->
    ReasonBin = rabbit_data_coercion:to_binary(Reason),
    Json = maps:merge(#{error => bad_request, reason => ReasonBin}, ExtraFields),
    ReqData1 = cowboy_req:reply(400,
        #{<<"content-type">> => <<"application/json">>},
        rabbit_json:encode(Json), ReqData),
    {stop, ReqData1, Context}.

service_unavailable(Reason, ReqData, Context) ->
    halt_response(503, service_unavailable, Reason, ReqData, Context).


not_authorised(Reason, ReqData, Context) ->
    rabbit_web_dispatch_access_control:not_authorised(Reason, ReqData, Context).

not_found(Reason, ReqData, Context) ->
    halt_response(404, not_found, Reason, ReqData, Context).

method_not_allowed(Reason, ReqData, Context) ->
    halt_response(405, method_not_allowed, Reason, ReqData, Context).

precondition_failed(Reason, ReqData, Context) ->
    halt_response(412, precondition_failed, Reason, ReqData, Context).

internal_server_error(Reason, ReqData, Context) ->
    internal_server_error(internal_server_error, Reason, ReqData, Context).

internal_server_error(Error, Reason, ReqData, Context) ->
    ?LOG_ERROR("~ts~n~ts", [Error, Reason]),
    halt_response(500, Error, Reason, ReqData, Context).

invalid_pagination(Type,Reason, ReqData, Context) ->
    halt_response(400, Type, Reason, ReqData, Context).

redirect_to_home(ReqData, Reason, Context) ->
    Home = cowboy_req:uri(ReqData, #{path => rabbit_mgmt_util:get_path_prefix() ++ "/", qs => Reason}),
    ?LOG_INFO("redirect_to_home ~ts ~ts", [Reason, iolist_to_binary(Home)]),
    ReqData1 = cowboy_req:reply(302,
        #{<<"Location">> => iolist_to_binary(Home) },
        <<>>, ReqData),
    {stop, ReqData1, Context}.

halt_response(Code, Type, Reason, ReqData, Context) ->
    rabbit_web_dispatch_access_control:halt_response(Code,
                                           Type,
                                           Reason,
                                           ReqData,
                                           Context).

id(Key, ReqData) ->
    rabbit_web_dispatch_access_control:id(Key, ReqData).

%% Resolve required path/binding IDs. If any Key is missing or empty, replies 400
%% with "Missing required <key>". Otherwise calls Fun(ResolvedValues, ReqData, Context).
%% id/2 returns none when the binding is not found; empty binding (<<>>, "") is also treated as missing.
with_ids(Keys, ReqData, Context, Fun) ->
    Results = [id(K, ReqData) || K <- Keys],
    Pairs = lists:zip(Keys, Results),
    MissingKeys = [K || {K, V} <- Pairs, V =:= none orelse V =:= <<>> orelse V =:= ""],
    case MissingKeys of
        [] ->
            Fun(Results, ReqData, Context);
        [FirstMissing | _] ->
            Msg = <<"Missing required ", (atom_to_binary(FirstMissing, utf8))/binary>>,
            bad_request(Msg, ReqData, Context)
    end.

%% IMPORTANT:
%% Prefer read_complete_body_with_limit/2 with an explicit limit to make it easier
%% to reason about what limit will be used.
read_complete_body(Req) ->
    read_complete_body(Req, <<"">>).
read_complete_body(Req, Acc) ->
    BodySizeLimit = application:get_env(rabbitmq_management, max_http_body_size, ?MANAGEMENT_DEFAULT_HTTP_MAX_BODY_SIZE),
    read_complete_body(Req, Acc, BodySizeLimit).
read_complete_body(Req0, Acc, BodySizeLimit) ->
    N = byte_size(Acc),
    case N > BodySizeLimit of
        true ->
            {error, http_body_limit_exceeded, BodySizeLimit, N};
        false ->
            case cowboy_req:read_body(Req0) of
                {ok, Data, Req} ->
                    Total = <<Acc/binary, Data/binary>>,
                    case byte_size(Total) > BodySizeLimit of
                        true ->
                            {error, http_body_limit_exceeded, BodySizeLimit, byte_size(Total)};
                        false ->
                            {ok, Total, Req}
                    end;
                {more, Data, Req} ->
                    Total = <<Acc/binary, Data/binary>>,
                    case byte_size(Total) > BodySizeLimit of
                        true ->
                            {error, http_body_limit_exceeded, BodySizeLimit, byte_size(Total)};
                        false ->
                            read_complete_body(Req, Total, BodySizeLimit)
                    end
            end
    end.

read_complete_body_with_limit(Req, BodySizeLimit) when is_integer(BodySizeLimit) ->
    case cowboy_req:body_length(Req) of
        N when is_integer(N) ->
            case N > BodySizeLimit of
                true ->
                    {error, http_body_limit_exceeded, BodySizeLimit, N};
                false ->
                    do_read_complete_body_with_limit(Req, <<"">>, BodySizeLimit)
            end;
        undefined ->
            do_read_complete_body_with_limit(Req, <<"">>, BodySizeLimit)
    end.

do_read_complete_body_with_limit(Req0, Acc, BodySizeLimit) ->
    N = byte_size(Acc),
    case N > BodySizeLimit of
        true ->
            {error, http_body_limit_exceeded, BodySizeLimit, N};
        false ->
            case cowboy_req:read_body(Req0, #{length => BodySizeLimit, period => 30000}) of
                {ok, Data, Req} ->
                    Total = <<Acc/binary, Data/binary>>,
                    case byte_size(Total) > BodySizeLimit of
                        true ->
                            {error, http_body_limit_exceeded, BodySizeLimit, byte_size(Total)};
                        false ->
                            {ok, Total, Req}
                    end;
                {more, Data, Req} ->
                    do_read_complete_body_with_limit(Req, <<Acc/binary, Data/binary>>, BodySizeLimit)
            end
    end.

%% Cowboy exits with the parser's stack trace when a form cannot be parsed. Its
%% arguments hold the whole body, credentials included, which must not be logged.
-spec read_urlencoded_body(cowboy_req:req()) ->
    {ok, [{binary(), binary() | true}], cowboy_req:req()} | {error, malformed_body}.
read_urlencoded_body(Req) ->
    try
        cowboy_req:read_urlencoded_body(Req)
    catch
        exit:{request_error, urlencoded_body, _} ->
            {error, malformed_body}
    end.

with_decode(Keys, ReqData, Context, Fun) ->
    case read_complete_body(ReqData) of
        {error, http_body_limit_exceeded, LimitApplied, BytesRead} ->
            ?LOG_WARNING("HTTP API: request exceeded maximum allowed payload size (limit: ~tp bytes, payload size: ~tp bytes)", [LimitApplied, BytesRead]),
            bad_request("Exceeded HTTP request body size limit", ReqData, Context);
        {ok, Body, ReqData1} ->
            with_decode(Keys, Body, ReqData1, Context, Fun)
    end.

with_decode(Keys, Body, ReqData, Context, Fun) ->
    case decode(Keys, Body) of
        {error, Reason}    -> bad_request(Reason, ReqData, Context);
        {ok, Values, JSON} -> try
                                  Fun(Values, JSON, ReqData)
                              catch {error, Error} ->
                                      bad_request(Error, ReqData, Context)
                              end
    end.

%% Only atomize keys that already exist in the atom table.
decode(Keys, Body) ->
    case decode(Body) of
        {ok, J0} ->
            J = maps:fold(fun(K, V, Acc) when is_atom(K) ->
                      Acc#{K => V};
                  (K, V, Acc) ->
                      try binary_to_existing_atom(K, utf8) of
                          Atom -> Acc#{Atom => V}
                      catch
                          error:badarg -> Acc
                      end
                end, J0, J0),
                Results = [get_or_missing(K, J) || K <- Keys],
                case [E || E = {key_missing, _} <- Results] of
                    []      -> {ok, Results, J};
                    Errors  -> {error, Errors}
                end;
        Else -> Else
    end.

-define(DECODE_MAX_HEAP_SIZE_WORDS, 8_000_000).
-define(DECODE_MAX_INTEGER_BYTES, 32).

decode_with_heap_limit(Body) ->
    Previous = erlang:process_flag(max_heap_size,
                                   #{size => ?DECODE_MAX_HEAP_SIZE_WORDS,
                                     kill => true}),
    try
        decode_json(Body)
    after
        erlang:process_flag(max_heap_size, Previous)
    end.

-spec decode_json(binary()) -> json:decode_value().
decode_json(Body) ->
    {Val, ok, Rest} = json:decode(Body, ok, #{integer => fun decode_integer/1}),
    ok = skip_whitespace(Rest),
    Val.

decode_integer(Bin) when byte_size(Bin) =< ?DECODE_MAX_INTEGER_BYTES ->
    binary_to_integer(Bin).

skip_whitespace(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t; C =:= $\r; C =:= $\n ->
    skip_whitespace(Rest);
skip_whitespace(<<>>) ->
    ok.

-type parsed_json() :: map() | atom() | binary().
-spec decode(binary()) -> {ok, parsed_json()} | {error, term()}.

decode(<<"">>) ->
    {ok, #{}};
%% some HTTP API clients include "null" for payload in certain scenarios
decode(<<"null">>) ->
    {ok, #{}};
decode(<<"undefined">>) ->
    {ok, #{}};
decode(Body) ->
    try
        case decode_with_heap_limit(Body) of
            Val when is_map(Val) ->
                {ok, Val};
            %% handle double encoded JSON, see rabbitmq/rabbitmq-management#839
            Bin when is_binary(Bin) ->
                {error, "invalid payload: the request body JSON-decoded to a string. "
                        "Is the input doubly-JSON-encoded?"};
            _                       ->
                {error, not_json}
        end
    catch error:_ -> {error, not_json}
    end.

get_or_missing(K, L) ->
    case maps:get(K, L, undefined) of
        undefined -> {key_missing, K};
        V         -> V
    end.

get_node(Props) ->
    case maps:get(<<"node">>, Props, undefined) of
        undefined -> {ok, node()};
        N         -> resolve_node(N)
    end.

-spec resolve_node(term()) -> {ok, node()} | {error, not_member | invalid_node}.
resolve_node(N) when not is_binary(N); byte_size(N) > 1020 ->
    {error, invalid_node};
resolve_node(N) ->
    case unicode:characters_to_list(N) of
        L when is_list(L), length(L) =< 255 ->
            rabbit_nodes:resolve_member(binary_to_list(N));
        _ ->
            {error, invalid_node}
    end.

-spec close_reason(cowboy_req:req()) -> string().
close_reason(ReqData) ->
    case cowboy_req:header(<<"x-reason">>, ReqData) of
        undefined -> "Closed via management plugin";
        V         -> binary_to_list(binary:part(V, 0, min(255, byte_size(V))))
    end.

direct_request(MethodName, Transformers, Extra, ErrorMsg, ReqData,
               Context = #context{user = User}) ->
    with_vhost_and_props(
      fun(VHost, Props, ReqData1) ->
              Method = props_to_method(MethodName, Props, Transformers, Extra),
              case get_node(Props) of
              {error, invalid_node} ->
                  bad_request(<<"Invalid node name">>, ReqData1, Context);
              {error, not_member} ->
                  N = maps:get(<<"node">>, Props, <<>>),
                  Msg = io_lib:format("Node ~ts is not a cluster member", [N]),
                  ?LOG_WARNING(ErrorMsg, [Msg]),
                  bad_request(list_to_binary(Msg), ReqData1, Context);
              {ok, Node} ->
              case rabbit_misc:rpc_call(Node, rabbit_channel, handle_method,
                                        [Method, none, #{}, none,
                                         VHost, User]) of
                  {badrpc, nodedown} ->
                      Msg = io_lib:format("Node ~tp could not be contacted", [Node]),
                      ?LOG_WARNING(ErrorMsg, [Msg]),
                      bad_request(list_to_binary(Msg), ReqData1, Context);
                  {badrpc, {'EXIT', #amqp_error{name = not_found, explanation = Explanation}}} ->
                      ?LOG_WARNING(ErrorMsg, [Explanation]),
                      not_found(Explanation, ReqData1, Context);
                  {badrpc, {'EXIT', #amqp_error{name = access_refused, explanation = Explanation}}} ->
                      ?LOG_WARNING(ErrorMsg, [Explanation]),
                      not_authorised(<<"Access refused.">>, ReqData1, Context);
                  {badrpc, {'EXIT', #amqp_error{name = not_allowed, explanation = Explanation}}} ->
                      ?LOG_WARNING(ErrorMsg, [Explanation]),
                      not_authorised(<<"Access refused.">>, ReqData1, Context);
                  {badrpc, {'EXIT', #amqp_error{explanation = Explanation}}} ->
                      ?LOG_WARNING(ErrorMsg, [Explanation]),
                      bad_request(list_to_binary(Explanation), ReqData1, Context);
                  {badrpc, Reason} ->
                      Msg = rabbit_misc:format_term(Reason),
                      ?LOG_WARNING(ErrorMsg, [Msg]),
                      bad_request(
                        unicode:characters_to_binary(
                          io_lib:format("Request to node ~ts failed with ~ts",
                                        [Node, Msg])),
                        ReqData1, Context);
                  _      -> {true, ReqData1, Context}
              end
              end
      end, ReqData, Context).

with_vhost_and_props(Fun, ReqData, Context) ->
    case vhost(ReqData) of
        not_found ->
            not_found(<<"Not Found">>, ReqData, Context);
        VHost ->
            case read_complete_body(ReqData) of
                {error, http_body_limit_exceeded, LimitApplied, BytesRead} ->
                    ?LOG_WARNING("HTTP API: request exceeded maximum allowed payload size (limit: ~tp bytes, payload size: ~tp bytes)", [LimitApplied, BytesRead]),
                    bad_request("Exceeded HTTP request body size limit", ReqData, Context);
                {ok, Body, ReqData1} ->
                    case decode(Body) of
                        {ok, Props} ->
                            try
                                Fun(VHost, Props, ReqData1)
                            catch {error, Error} ->
                                    bad_request(Error, ReqData1, Context)
                            end;
                        {error, Reason} ->
                            bad_request(Reason, ReqData1, Context)
                    end
            end
    end.

props_to_method(MethodName, Props, Transformers, Extra) when Props =:= null orelse
                                                             Props =:= undefined ->
    props_to_method(MethodName, #{}, Transformers, Extra);
%% Only atomize keys that already exist in the atom table.
props_to_method(MethodName, Props, Transformers, Extra) ->
    Props1 = lists:filtermap(
               fun({K, V}) when is_atom(K) ->
                       {true, {K, V}};
                  ({K, V}) ->
                       try binary_to_existing_atom(K, utf8) of
                           Atom -> {true, {Atom, V}}
                       catch
                           error:badarg -> false
                       end
               end, rabbit_data_coercion:to_list(Props)),
    ExtraKeys = [K || {K, _} <- Extra],
    Props2 = [P || {K, _} = P <- Props1, not lists:member(K, ExtraKeys)],
    props_to_method(
      MethodName, rabbit_mgmt_format:format(Props2 ++ Extra, {Transformers, true})).

props_to_method(MethodName, Props) ->
    Props1 = rabbit_mgmt_format:format(
               Props,
               {fun rabbit_mgmt_format:format_args/1, true}),
    FieldNames = ?FRAMING:method_fieldnames(MethodName),
    {Res, _Idx} = lists:foldl(
                    fun (K, {R, Idx}) ->
                            NewR = case pget(K, Props1) of
                                       undefined -> R;
                                       V         -> setelement(Idx, R, V)
                                   end,
                            {NewR, Idx + 1}
                    end, {?FRAMING:method_record(MethodName), 2},
                    FieldNames),
    Res.

parse_bool(V) -> rabbit_misc:parse_bool(V).

parse_int(V) -> rabbit_misc:parse_int(V).

with_channel(VHost, ReqData, Context, Fun) ->
    with_channel(VHost, ReqData, Context, node(), Fun).

with_channel(VHost, ReqData,
             Context = #context{user     = #user {username = Username},
                                password = Password},
             Node, Fun) ->
    Params = #amqp_params_direct{username     = Username,
                                 password     = Password,
                                 node         = Node,
                                 virtual_host = VHost},
    case amqp_connection:start(Params) of
        {ok, Conn} ->
            _ = erlang:link(Conn),
            {ok, Ch} = amqp_connection:open_channel(Conn),
            try
                Fun(Ch)
            catch
                exit:{{shutdown,
                       {server_initiated_close, ?NOT_FOUND, Reason}}, _} ->
                    not_found(Reason, ReqData, Context);
                exit:{{shutdown,
                      {server_initiated_close, ?ACCESS_REFUSED, Reason}}, _} ->
                    not_authorised(Reason, ReqData, Context);
                exit:{{shutdown, {ServerClose, Code, Reason}}, _}
                  when ServerClose =:= server_initiated_close;
                       ServerClose =:= server_initiated_hard_close ->
                    bad_request_exception(Code, Reason, ReqData, Context);
                exit:{{shutdown, {connection_closing,
                                  {ServerClose, Code, Reason}}}, _}
                  when ServerClose =:= server_initiated_close;
                       ServerClose =:= server_initiated_hard_close ->
                    bad_request_exception(Code, Reason, ReqData, Context)
            after
            erlang:unlink(Conn),
            _ = try amqp_channel:close(Ch) catch _:_ -> ok end,
            _ = try amqp_connection:close(Conn) catch _:_ -> ok end
            end;
        {error, {auth_failure, Msg}} ->
            not_authorised(Msg, ReqData, Context);
        {error, not_allowed} ->
            not_authorised(<<"Access refused.">>, ReqData, Context);
        {error, access_refused} ->
            not_authorised(<<"Access refused.">>, ReqData, Context);
        {error, {nodedown, N}} ->
            bad_request(
              list_to_binary(
                io_lib:format("Node ~ts could not be contacted", [N])),
              ReqData, Context)
    end.

bad_request_exception(Code, Reason, ReqData, Context) ->
    bad_request(list_to_binary(io_lib:format("~tp ~ts", [Code, Reason])),
                ReqData, Context).

all_or_one_vhost(ReqData, Fun) ->
    case vhost(ReqData) of
        none      -> lists:append([Fun(V) || V <- rabbit_vhost:list_names()]);
        not_found -> vhost_not_found;
        VHost     -> Fun(VHost)
    end.

all_or_one_vhost(ReqData, Context = #context{user = #user{tags = Tags}}, Fun) ->
    IsAdmin = rabbit_web_dispatch_access_control:is_admin(Tags),
    ListAccessible = fun (V) -> keep_if_accessible(IsAdmin, V, Fun(V), ReqData, Context) end,
    case vhost(ReqData) of
        none ->
            lists:append([ListAccessible(V) || V <- filtered_vhosts_names(IsAdmin, ReqData, Context)]);
        _ ->
            all_or_one_vhost(ReqData, ListAccessible)
    end.

keep_if_accessible(true, _VHost, Items, _ReqData, _Context) ->
    Items;
keep_if_accessible(false, _VHost, [], _ReqData, _Context) ->
    [];
keep_if_accessible(false, VHost, Items, ReqData, #context{user = User}) ->
    case can_access_vhost(User, VHost, get_authz_data(ReqData)) of
        true  -> Items;
        false -> []
    end.

filter_vhost(List, ReqData, Context = #context{user = #user{tags = Tags}}) ->
    IsAdmin = rabbit_web_dispatch_access_control:is_admin(Tags),
    filter_vhost({vhost, vhost(ReqData)}, IsAdmin, List, ReqData, Context).

filter_vhost({vhost, not_found}, IsAdmin, List, ReqData, Context) ->
    filter_none_or_not_found_vhost(IsAdmin, List, ReqData, Context);
filter_vhost({vhost, none}, IsAdmin, List, ReqData, Context) ->
    filter_none_or_not_found_vhost(IsAdmin, List, ReqData, Context);
filter_vhost({vhost, _VHost}, _IsAdmin=true, List, _ReqData, _Context) ->
    [I || I <- List, lists:member(pget(vhost, I), rabbit_vhost:list())];
filter_vhost({vhost, VHost}, _IsAdmin=false, List, ReqData, #context{user = User}) ->
    case can_access_vhost(User, VHost, get_authz_data(ReqData)) of
        true  -> [I || I <- List, pget(vhost, I) =:= VHost];
        false -> []
    end.

can_access_vhost(User, VHost, AuthzData) ->
    Res = try rabbit_access_control:check_vhost_access(User, VHost, AuthzData, #{})
          catch _:E -> {error, E}
          end,
    case Res of
        ok ->
            true;
        NotOK ->
            log_access_control_result(NotOK),
            false
    end.

filter_none_or_not_found_vhost(IsAdmin, List, ReqData, Context) ->
    VHosts = filtered_vhosts_names(IsAdmin, ReqData, Context),
    [I || I <- List, lists:member(pget(vhost, I), VHosts)].

filtered_vhosts_names(IsAdmin, ReqData, #context{user = User}) ->
    Fn   = case IsAdmin of
               true  -> fun list_visible_vhosts_names/2;
               false -> fun list_login_vhosts_names/2
           end,
    Fn(User, get_authz_data(ReqData)).

filter_user(List, _ReqData, #context{user = User}) ->
    filter_user(List, User).

filter_user(List, #user{username = Username, tags = Tags}) ->
    case is_monitor(Tags) of
        true  -> List;
        false -> [I || I <- List, pget(user, I) == Username]
    end.

filter_conn_ch_list(List, ReqData, Context) ->
    rabbit_mgmt_format:strip_pids(
      filter_user(
        case vhost(ReqData) of
            none  -> List;
            VHost -> [I || I <- List, pget(vhost, I) =:= VHost]
        end, ReqData, Context)).

filter_tracked_conn_list(List, ReqData, #context{user = #user{username = FilterUsername, tags = Tags}}) ->
    %% A bit of duplicated code, but we only go through the list once
    case {vhost(ReqData), is_monitor(Tags)} of
        {none, true} ->
            [[{name, Name},
              {vhost, VHost},
              {user, Username},
              {node, Node}] || #tracked_connection{name = Name, vhost = VHost, username = Username, node = Node} <- List];
        {FilterVHost, true} ->
            [[{name, Name},
              {vhost, VHost},
              {user, Username},
              {node, Node}] || #tracked_connection{name = Name, vhost = VHost, username = Username, node = Node} <- List, VHost == FilterVHost];
        {none, false} ->
            [[{name, Name},
              {vhost, VHost},
              {user, Username},
              {node, Node}] || #tracked_connection{name = Name, vhost = VHost, username = Username, node = Node} <- List, Username == FilterUsername];
        {FilterVHost, false} ->
            [[{name, Name},
              {vhost, VHost},
              {user, Username},
              {node, Node}] || #tracked_connection{name = Name, vhost = VHost, username = Username, node = Node} <- List, VHost == FilterVHost, Username == FilterUsername]
    end.

args([]) -> args(#{});
args(L)  -> rabbit_mgmt_format:to_amqp_table(L).

%% Make replying to a post look like anything else...
post_respond({true, ReqData, Context}) ->
    {true, ReqData, Context};
post_respond({stop, ReqData, Context}) ->
    {stop, ReqData, Context};
post_respond({JSON, ReqData, Context}) ->
    {true, cowboy_req:set_resp_body(JSON, ReqData), Context}.

is_monitor(T) -> rabbit_web_dispatch_access_control:is_monitor(T).

%% The distinction between list_visible_vhosts and list_login_vhosts
%% is there to ensure that monitors can always learn of the
%% existence of all vhosts, and can always see their contribution to
%% global stats.

list_visible_vhosts_names(User) ->
    list_visible_vhosts(User, undefined).

list_visible_vhosts_names(User, AuthzData) ->
    list_visible_vhosts(User, AuthzData).

list_visible_vhosts(User) ->
    list_visible_vhosts(User, undefined).

list_visible_vhosts(User = #user{tags = Tags}, AuthzData) ->
    case is_monitor(Tags) of
        true  -> rabbit_vhost:list_names();
        false -> list_login_vhosts_names(User, AuthzData)
    end.

list_login_vhosts_names(User, AuthzData) ->
    [V || V <- rabbit_vhost:list_names(), can_access_vhost(User, V, AuthzData)].

list_login_vhosts(User, AuthzData) ->
    [V || V <- rabbit_vhost:all(), can_access_vhost(User, vhost:get_name(V), AuthzData)].

% rabbitmq/rabbitmq-auth-backend-http#100
log_access_control_result({error, #amqp_error{name = Name, explanation = Msg}}) ->
    ?LOG_DEBUG("rabbit_access_control:check_vhost_access result: '~tp', ~ts", [Name, Msg]);
log_access_control_result(NotOK) ->
    ?LOG_DEBUG("rabbit_access_control:check_vhost_access result: ~tp", [NotOK]).

%% base64:decode throws lots of weird errors. Catch and convert to one
%% that will cause a bad_request.
b64decode_or_throw(B64) ->
    rabbit_misc:b64decode_or_throw(B64).

no_range() -> {no_range, no_range, no_range, no_range}.

%% Take floor on queries so we make sure we only return samples
%% for which we've finished receiving events. Fixes the "drop at
%% the end" problem.
range(ReqData) -> range(ReqData, ?MAX_RANGE).

%% List endpoints compute samples for every object in the list.
list_range(ReqData) -> range(ReqData, ?MAX_LIST_RANGE).

range(ReqData, Max) -> {range("lengths",    fun floor/2, Max, ReqData),
                        range("msg_rates",  fun floor/2, Max, ReqData),
                        range("data_rates", fun floor/2, Max, ReqData),
                        range("node_stats", fun floor/2, Max, ReqData)}.

%% ...but if we know only one event could have contributed towards
%% what we are interested in, then let's take the ceiling instead and
%% get slightly fresher data that will match up with any
%% non-historical data we have (e.g. queue length vs queue messages in
%% RAM, they should both come from the same snapshot or we might
%% report more messages in RAM than total).
%%
%% However, we only do this for queue lengths since a) it's the only
%% thing where this ends up being really glaring and b) for other
%% numbers we care more about the rate than the absolute value, and if
%% we use ceil() we stand a 50:50 chance of looking up the last sample
%% in the range before we get it, and thus deriving an instantaneous
%% rate of 0.0.
%%
%% Age is assumed to be > 0, Incr > 0 and (Age div Incr) <= ?MAX_RANGE.
%% The latter condition allows us to limit the number of samples that
%% will be sent to the client.
range_ceil(ReqData) -> range_ceil(ReqData, ?MAX_RANGE).

list_range_ceil(ReqData) -> range_ceil(ReqData, ?MAX_LIST_RANGE).

range_ceil(ReqData, Max) -> {range("lengths",    fun ceil/2,  Max, ReqData),
                             range("msg_rates",  fun floor/2, Max, ReqData),
                             range("data_rates", fun floor/2, Max, ReqData),
                             range("node_stats", fun floor/2, Max, ReqData)}.

range(Prefix, Round, Max, ReqData) ->
    Age0 = int(Prefix ++ "_age", ReqData),
    Incr0 = int(Prefix ++ "_incr", ReqData),
    if
        is_atom(Age0) orelse is_atom(Incr0) -> no_range;
        (Age0 > 0) andalso (Incr0 > 0) andalso ((Age0 div Incr0) =< Max) ->
            Age = Age0 * 1000,
            Incr = Incr0 * 1000,
            Now = os:system_time(milli_seconds),
            Last = Round(Now, Incr),
            #range{first = (Last - Age),
                   last  = Last,
                   incr  = Incr};
        true -> throw({error, invalid_range_parameters,
                    io_lib:format("Invalid range parameters: age ~tp, incr ~tp",
                                  [Age0, Incr0])})
    end.

floor(TS, Interval) -> (TS div Interval) * Interval.

ceil(TS, Interval) -> case floor(TS, Interval) of
                          TS    -> TS;
                          Floor -> Floor + Interval
                      end.

ceil(X) when X < 0 ->
    trunc(X);
ceil(X) ->
    T = trunc(X),
    case X - T == 0 of
        true -> T;
        false -> T + 1
    end.

int(Name, ReqData) ->
    case qs_val(list_to_binary(Name), ReqData) of
        undefined -> undefined;
        Bin       -> try list_to_integer(binary_to_list(Bin)) of
                         Integer -> Integer
                     catch
                         _:_ -> undefined
                     end
    end.

%% Parses the "timeout" request header, used by the various health check
%% endpoints. Throws {error, {not_integer, Val}} for a value that isn't a
%% valid receive/gen_server/gen_event/rpc timeout, same as parse_int/1 does
%% for a non-numeric one, so callers only need a single catch clause.
timeout(ReqData, Default) ->
    case cowboy_req:header(<<"timeout">>, ReqData) of
        undefined -> Default;
        Val ->
            case parse_int(Val) of
                Timeout when Timeout >= 0, Timeout =< ?MAX_HTTP_TIMEOUT ->
                    Timeout;
                _ ->
                    throw({error, {not_integer, Val}})
            end
    end.

-spec qs_val(binary(), cowboy_req:req()) -> any() | undefined.
qs_val(Name, ReqData) ->
    Qs = cowboy_req:parse_qs(ReqData),
    proplists:get_value(Name, Qs, undefined).

-spec catch_no_such_user_or_vhost(fun(() -> Result), Replacement) -> Result | Replacement.
catch_no_such_user_or_vhost(Fun, Replacement) ->
    try
        Fun()
    catch throw:{error, {E, _}} when E =:= no_such_user; E =:= no_such_vhost ->
        Replacement()
    end.

%% this retains the old, buggy, pre 23.1 behavour of lists:sublist/3 where an
%% error is thrown when the request is out of range
sublist(List, S, L) when is_integer(L), L >= 0 ->
    lists:sublist(lists:nthtail(S-1, List), L).

-spec set_resp_not_found(binary(), cowboy_req:req()) -> cowboy_req:req().
set_resp_not_found(NotFoundBin, ReqData) ->
    ErrorMessage = case rabbit_mgmt_util:vhost(ReqData) of
        not_found ->
            <<"Not Found">>;
        _ ->
            NotFoundBin
    end,
    ReqData1 = cowboy_req:set_resp_header(
        <<"content-type">>, <<"application/json">>, ReqData),
    cowboy_req:set_resp_body(rabbit_json:encode(#{
        <<"error">> => <<"not_found">>,
        <<"reason">> => ErrorMessage
    }), ReqData1).
