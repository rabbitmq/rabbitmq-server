%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_auth_backend_cache).
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-behaviour(rabbit_authn_backend).
-behaviour(rabbit_authz_backend).

-export([user_login_authentication/2, user_login_authorization/2,
         check_vhost_access/3, check_resource_access/4, check_topic_access/4,
         update_state/2, expiry_timestamp/1,
         clear_cache_cluster_wide/0, clear_cache/0, clear_cache/1,
         init_key_salt/0, cache_key/2]).

-define(AUTHN_IMPL(Impl), {?MODULE, authn, Impl}).

%% API

-spec user_login_authentication(rabbit_types:username(), [term()] | map()) ->
    {'ok', rabbit_types:auth_user()} |
    {'refused', string(), [any()]} |
    {'error', any()}.
user_login_authentication(Username, AuthProps) ->
    Result = with_cache(authn, {user_login_authentication, [Username, AuthProps]},
        fun({ok, _})          -> success;
           ({refused, _, _})  -> refusal;
           ({error, _} = Err) -> Err;
           (_)                -> unknown
        end),
    tag_authn_impl(Result).

-spec user_login_authorization(rabbit_types:username(), [term()] | map()) ->
    {'ok', any()} |
    {'ok', any(), any()} |
    {'refused', string(), [any()]} |
    {'error', any()}.
user_login_authorization(Username, AuthProps) ->
    with_cache(authz, {user_login_authorization, [Username, AuthProps]},
        fun({ok, _})      -> success;
           ({ok, _, _})   -> success;
           ({refused, _, _})  -> refusal;
           ({error, _} = Err) -> Err;
           (_)                -> unknown
        end).

-spec check_vhost_access(rabbit_types:auth_user(), rabbit_types:vhost(),
                         rabbit_types:authz_data()) ->
    boolean() | {'error', any()}.
check_vhost_access(#auth_user{} = AuthUser, VHostPath, AuthzData) ->
    with_cache(authz,
               {check_vhost_access, [AuthUser, VHostPath, AuthzData]},
               fun convert_backend_result/1).

-spec check_resource_access(rabbit_types:auth_user(), rabbit_types:r(atom()),
                            rabbit_types:permission_atom(),
                            rabbit_types:authz_context()) ->
    boolean() | {'error', any()}.
check_resource_access(#auth_user{} = AuthUser,
                      #resource{} = Resource, Permission, AuthzContext) ->
    with_cache(authz,
               {check_resource_access, [AuthUser, Resource, Permission, AuthzContext]},
               fun convert_backend_result/1).

-spec check_topic_access(rabbit_types:auth_user(), rabbit_types:r(atom()),
                         rabbit_types:permission_atom(),
                         rabbit_types:topic_access_context()) ->
    boolean() | {'error', any()}.
check_topic_access(#auth_user{} = AuthUser,
                   #resource{} = Resource, Permission, Context) ->
    with_cache(authz,
               {check_topic_access, [AuthUser, Resource, Permission, Context]},
               fun convert_backend_result/1).

-spec expiry_timestamp(rabbit_types:auth_user()) -> integer() | never.
expiry_timestamp(#auth_user{impl = ?AUTHN_IMPL(Impl)} = AuthUser) ->
    Backend = get_cached_backend(authn),
    case erlang:function_exported(Backend, expiry_timestamp, 1) of
        true  -> Backend:expiry_timestamp(AuthUser#auth_user{impl = Impl});
        false -> never
    end;
expiry_timestamp(AuthUser) ->
    Backend = get_cached_backend(authz),
    Backend:expiry_timestamp(AuthUser).

-spec update_state(rabbit_types:auth_user(), term()) ->
    {'ok', rabbit_types:auth_user()} |
    {'refused', string(), [any()]} |
    {'error', any()}.
update_state(#auth_user{impl = ?AUTHN_IMPL(Impl)} = AuthUser, NewState) ->
    Backend = get_cached_backend(authn),
    tag_authn_impl(
      Backend:update_state(AuthUser#auth_user{impl = Impl}, NewState));
update_state(AuthUser, NewState) ->
    Backend = get_cached_backend(authz),
    Backend:update_state(AuthUser, NewState).

%%
%% Implementation
%%

%% When different backends are cached for authn and authz, mark the state
%% returned by the former so that `expiry_timestamp/1' and `update_state/2'
%% hand it back to the backend it belongs to.
tag_authn_impl({ok, #auth_user{impl = Impl} = AuthUser} = Result) ->
    case get_cached_backend(authn) =:= get_cached_backend(authz) of
        true  -> Result;
        false -> {ok, AuthUser#auth_user{impl = ?AUTHN_IMPL(Impl)}}
    end;
tag_authn_impl(Result) ->
    Result.

convert_backend_result(true) -> success;
convert_backend_result(false) -> refusal;
convert_backend_result({false, _}) -> refusal;
convert_backend_result({error, _} = Err) -> Err;
convert_backend_result(_) -> unknown.

clear_cache_cluster_wide() ->
    Nodes = rabbit_nodes:list_running(),
    ?LOG_WARNING("Clearing auth_backend_cache in all nodes : ~p", [Nodes]),
    rabbit_misc:append_rpc_all_nodes(Nodes, ?MODULE, clear_cache, []).

clear_cache() ->
    clear_cache("manual request").

-spec clear_cache(string()) -> ok.
clear_cache(Reason) ->
    {ok, AuthCache} = application:get_env(rabbitmq_auth_backend_cache,
                                          cache_module),
    ?LOG_DEBUG("Clearing permission cache due to ~ts", [Reason]),
    AuthCache:clear().

with_cache(BackendType, {F, A}, Fun) ->
    {ok, AuthCache} = application:get_env(rabbitmq_auth_backend_cache,
                                          cache_module),
    Key = cache_key(F, A),
    case AuthCache:get(Key) of
        {ok, Result} ->
            Result;
        {error, not_found} ->
            Backend = get_cached_backend(BackendType),
            {ok, TTL} = application:get_env(rabbitmq_auth_backend_cache,
                                            cache_ttl),
            BackendResult = case code:ensure_loaded(Backend) of
                                {module, Backend} ->
                                    apply(Backend, F, A);
                                {error, _} ->
                                    {error, {cached_backend_not_available, Backend}}
                            end,
            case should_cache(BackendResult, Fun) of
                true  ->
                    case entry_ttl(Backend, A, BackendResult, TTL) of
                        EntryTTL when EntryTTL > 0 ->
                            ok = AuthCache:put(Key, BackendResult, EntryTTL);
                        _ ->
                            ok
                    end;
                false -> ok
            end,
            BackendResult
    end.

%% Entries expire no later than the credentials they were computed for.
entry_ttl(Backend, A, BackendResult, TTL) ->
    case credentials_expiry_timestamp(Backend, auth_user(A, BackendResult)) of
        never ->
            TTL;
        Ts when is_integer(Ts) ->
            %% Backends reject credentials once `Ts =< now` (in seconds) while
            %% `rabbit_auth_cache:expired/1` keeps an entry until `now > Exp`
            %% (in milliseconds), hence the extra millisecond.
            min(TTL, Ts * 1000 - os:system_time(millisecond) - 1)
    end.

credentials_expiry_timestamp(_Backend, undefined) ->
    never;
credentials_expiry_timestamp(Backend, #auth_user{} = AuthUser) ->
    %% An authentication-only backend may not implement this
    %% `rabbit_authz_backend` callback.
    case erlang:function_exported(Backend, expiry_timestamp, 1) of
        true  -> Backend:expiry_timestamp(AuthUser);
        false -> never
    end.

auth_user([#auth_user{} = AuthUser | _], _BackendResult) ->
    AuthUser;
auth_user([_Username, _AuthProps], {ok, #auth_user{} = AuthUser}) ->
    AuthUser;
auth_user([Username, _AuthProps], {ok, Impl}) ->
    #auth_user{username = Username, tags = [], impl = Impl};
auth_user([Username, _AuthProps], {ok, Impl, Tags}) ->
    #auth_user{username = Username, tags = Tags, impl = Impl};
auth_user(_A, _BackendResult) ->
    undefined.

%% Keep plaintext credentials out of the cache key. The full args are still
%% passed to the underlying backend; only the lookup key is redacted.
-spec cache_key(atom(), [term()]) -> {atom(), [term()]}.
cache_key(F, [Username, AuthProps])
  when F =:= user_login_authentication; F =:= user_login_authorization ->
    {F, [Username, redact_credentials(AuthProps)]};
cache_key(F, A) ->
    {F, A}.

redact_credentials(AuthProps) when is_list(AuthProps) ->
    [redact_pair(Pair) || Pair <- AuthProps];
redact_credentials(AuthProps) when is_map(AuthProps) ->
    maps:map(fun (password, V) -> hash_secret(V);
                 (_K, V)        -> V
             end, AuthProps);
redact_credentials(AuthProps) ->
    AuthProps.

redact_pair({password, V}) -> {password, hash_secret(V)};
redact_pair(Other)         -> Other.

%% The salt is initialised once at app start (see
%% `rabbit_auth_backend_cache_app:init/1')
hash_secret(V) ->
    {hmac_sha256, crypto:mac(hmac, sha256, key_salt(), term_to_binary(V))}.

-define(KEY_SALT_PT, {?MODULE, cache_key_salt}).

%% Idempotent: a supervisor restart must not regenerate the salt or
%% existing cache entries would become unreachable.
init_key_salt() ->
    case persistent_term:get(?KEY_SALT_PT, undefined) of
        undefined ->
            persistent_term:put(?KEY_SALT_PT, crypto:strong_rand_bytes(32));
        _Existing ->
            ok
    end.

key_salt() ->
    persistent_term:get(?KEY_SALT_PT).

get_cached_backend(Type) ->
    {ok, BackendConfig} = application:get_env(rabbitmq_auth_backend_cache,
                                              cached_backend),
    case BackendConfig of
        Mod when is_atom(Mod) ->
            Mod;
        {N, Z}                ->
            case Type of
                authn -> N;
                authz -> Z
            end
    end.

should_cache(Result, Fun) ->
    {ok, CacheRefusals} = application:get_env(rabbitmq_auth_backend_cache,
                                              cache_refusals),
    case {Fun(Result), CacheRefusals} of
        {success, _}    -> true;
        {refusal, true} -> true;
        _               -> false
    end.
