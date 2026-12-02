%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% A synchronous `httpc:request/5` that follows redirects itself and
%% refuses a redirect from `https` to any other scheme, where the `ssl`
%% options (peer verification) do not apply.
%%
%% `inets` is not a dependency of this application: callers declare it.
-module(rabbit_httpc).

-export([request/4, request/5]).

%% The same limit as `httpc` uses.
-define(MAX_REDIRECTS, 5).
-define(IS_REDIRECT(Code), (Code =:= 300 orelse Code =:= 301 orelse
                            Code =:= 302 orelse Code =:= 303 orelse
                            Code =:= 307 orelse Code =:= 308)).

-spec request(atom(), tuple(), list(), list()) ->
    {ok, term()} | {error, term()}.
request(Method, Request, HttpOptions, Options) ->
    request(Method, Request, HttpOptions, Options, default).

-spec request(atom(), tuple(), list(), list(), atom() | pid()) ->
    {ok, term()} | {error, term()}.
request(Method, Request, HttpOptions0, Options0, Profile) ->
    HttpOptions = [{autoredirect, false}
                   | proplists:delete(autoredirect, HttpOptions0)],
    FullResult = proplists:get_value(full_result, Options0, true),
    Options = proplists:delete(full_result, Options0),
    MaxRedirects = case proplists:get_value(autoredirect, HttpOptions0, true) of
                       true  -> ?MAX_REDIRECTS;
                       false -> 0
                   end,
    Result = follow(Method, Request, HttpOptions, Options, Profile,
                    MaxRedirects),
    case {FullResult, Result} of
        {false, {ok, {{_, Code, _}, _, Body}}} -> {ok, {Code, Body}};
        _                                      -> Result
    end.

follow(Method, Request, HttpOptions, Options, Profile, RedirectsLeft) ->
    case httpc:request(Method, Request, HttpOptions, Options, Profile) of
        {ok, {{_, Code, _}, RespHeaders, _}} = Response
          when ?IS_REDIRECT(Code), RedirectsLeft > 0 ->
            Url = element(1, Request),
            Location = proplists:get_value("location", RespHeaders),
            case {redirect_method(Code, Method), Location} of
                {none, _} ->
                    Response;
                {_, undefined} ->
                    Response;
                {NextMethod, _} ->
                    case redirect_target(Url, Location) of
                        {ok, Target} ->
                            follow(NextMethod,
                                   redirect_request(NextMethod, Request, Target),
                                   HttpOptions, Options, Profile,
                                   RedirectsLeft - 1);
                        {error, _} = Error ->
                            Error
                    end
            end;
        Response ->
            Response
    end.

%% The same rules as `httpc` applies with `{autoredirect, true}`.
redirect_method(300, Method) ->
    Method;
redirect_method(Code, post) when Code =:= 301; Code =:= 302; Code =:= 303 ->
    get;
redirect_method(_Code, post) ->
    post;
redirect_method(_Code, Method)
  when Method =:= get; Method =:= head; Method =:= options; Method =:= trace ->
    Method;
redirect_method(_Code, _Method) ->
    none.

redirect_target(Url, Location) ->
    case uri_string:resolve(Location, rabbit_data_coercion:to_list(Url)) of
        {error, Reason, _} ->
            {error, {invalid_redirect_location, Reason}};
        Target ->
            case is_https(Url) andalso not is_https(Target) of
                true  -> {error, {redirect_to_insecure_uri, Target}};
                false -> {ok, Target}
            end
    end.

redirect_request(get, {Url, Headers, _ContentType, _Body}, Target) ->
    {Target, redirect_headers(Url, Target, Headers)};
redirect_request(_Method, Request, Target) ->
    Url = element(1, Request),
    Headers = redirect_headers(Url, Target, element(2, Request)),
    setelement(2, setelement(1, Request, Target), Headers).

is_https(Url) ->
    case origin(Url) of
        {"https", _, _} -> true;
        _               -> false
    end.

%% Like `httpc`, do not pass credentials on to another origin.
redirect_headers(Url, Target, Headers) ->
    case origin(Url) =:= origin(Target) of
        true ->
            Headers;
        false ->
            [Header || {Name, _} = Header <- Headers,
                       not is_credentials_header(Name)]
    end.

is_credentials_header(Name) ->
    lists:member(string:lowercase(rabbit_data_coercion:to_list(Name)),
                 ["authorization", "proxy-authorization", "cookie",
                  "origin", "referer"]).

origin(Url) ->
    case uri_string:normalize(rabbit_data_coercion:to_list(Url), [return_map]) of
        #{scheme := Scheme, host := Host} = Map ->
            {Scheme, Host, maps:get(port, Map, undefined)};
        _ ->
            undefined
    end.
