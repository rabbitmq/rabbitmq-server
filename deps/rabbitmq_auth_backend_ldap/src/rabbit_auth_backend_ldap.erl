%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_auth_backend_ldap).

%% Connect to an LDAP server for authentication and authorisation

-include_lib("eldap/include/eldap.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").
-include("logging.hrl").

-behaviour(rabbit_authn_backend).
-behaviour(rabbit_authz_backend).

-export([user_login_authentication/2, user_login_authorization/2,
         check_vhost_access/3, check_resource_access/4, check_topic_access/4,
         expiry_timestamp/1,
         format_multi_attr/1, format_multi_attr/2]).

-export([get_connections/0]).

%% for tests
-export([purge_connections/0,
         fill_user_dn_pattern/1, escaped_user_dn/1, simple_bind_fill_pattern/1,
         fill_dn_with_username/2, invalid_credentials_refused/1, with_login/4,
         evaluate/4]).

-define(APP, rabbitmq_auth_backend_ldap).

-define(L(F, A),  log("LDAP "         ++ F, A)).
-define(L1(F, A), log("    LDAP "     ++ F, A)).
-define(L2(F, A), log("        LDAP " ++ F, A)).
-define(SCRUBBED_CREDENTIAL,  "xxxx").
-define(RESOURCE_ACCESS_QUERY_VARIABLES, [username, user_dn, vhost, resource, name, permission]).

-define(LDAP_OPERATION_RETRIES, 10).

-import(rabbit_misc, [pget/2]).

-record(impl, { user_dn, password }).

%%--------------------------------------------------------------------

get_connections() ->
    worker_pool:submit(ldap_pool, fun() -> get(ldap_conns) end, reuse).

purge_connections() ->
    %% Get and purge must happen in the same worker submission
    %% because ldap_conns is stored in the worker's process dictionary.
    worker_pool:submit(ldap_pool,
        fun() ->
            case get(ldap_conns) of
                undefined ->
                    ok;
                Conns ->
                    [purge_conn(Anon, Servers, Opts)
                     || {{Anon, Servers, Opts}, _} <- maps:to_list(Conns)],
                    ok
            end
        end, reuse).

user_login_authentication(Username, []) ->
    %% Without password, e.g. EXTERNAL
    ?L("CHECK: passwordless login for ~ts", [Username]),
    R = with_ldap(creds(none),
                  fun(LDAP) -> do_login(Username, unknown, none, LDAP) end),
    ?L("DECISION: passwordless login for ~ts: ~tp",
       [Username, log_result(R)]),
    R;

user_login_authentication(Username, AuthProps) when is_list(AuthProps) ->
    case extractPassword(AuthProps) of
        undefined -> user_login_authentication(Username, []);
        invalid ->
            ?L("CHECK: login for ~ts", [Username]),
            ?L("DECISION: login for ~ts: denied, no valid password provided", [Username]),
            {refused, "user '~ts' - no valid password provided", [Username]};
        <<>> ->
            %% Password "" is special in LDAP, see
            %% https://tools.ietf.org/html/rfc4513#section-5.1.2
            ?L("CHECK: unauthenticated login for ~ts", [Username]),
            ?L("DECISION: unauthenticated login for ~ts: denied", [Username]),
            {refused, "user '~ts' - unauthenticated bind not allowed", [Username]};
        PW ->
            ?L("CHECK: login for ~ts", [Username]),
            R = case dn_lookup_when() of
                    prebind -> case username_to_dn_prebind(Username) of
                                   UserDN when is_list(UserDN) ->
                                       with_ldap({ok, {UserDN, PW}},
                                                 login_fun(Username, UserDN, PW, AuthProps));
                                   Refused ->
                                       Refused
                               end;
                    _       -> with_ldap({ok, {simple_bind_fill_pattern(Username), PW}},
                                         login_fun(Username, unknown, PW, AuthProps))
                end,
            ?L("DECISION: login for ~ts: ~tp", [Username, log_result(R)]),
            R
    end;

user_login_authentication(Username, _AuthProps) ->
    {refused, "user '~ts' - unauthenticated. Not enough credentials", [Username]}.

%% Credentials (i.e. password) maybe directly in the password attribute in AuthProps
%% or as a Function with the attribute rabbit_auth_backend_ldap if the user was already authenticated with http backend
%% or as a Function with the attribute rabbit_auth_backend_cache if the user was already authenticated via cache backend
-spec extractPassword(list()) -> rabbit_types:option(binary()) | invalid.
extractPassword(AuthProps) ->
    case proplists:get_value(password, AuthProps, none) of
        none ->
            case proplists:get_value(rabbit_auth_backend_ldap, AuthProps, none) of
                none -> case proplists:get_value(rabbit_auth_backend_cache, AuthProps, none) of
                            none -> undefined;
                            PasswordFun ->
                                normalize_password((PasswordFun())#impl.password)
                        end;
                PasswordFun ->
                    normalize_password((PasswordFun())#impl.password)
            end;
        Password ->
            normalize_password(Password)
    end.

normalize_password(none) -> undefined;
normalize_password(Password) when is_binary(Password) -> Password;
normalize_password(_) -> invalid.

user_login_authorization(Username, AuthProps) ->
    case user_login_authentication(Username, AuthProps) of
        {ok, #auth_user{impl = Impl, tags = Tags}} -> {ok, Impl, Tags};
        Else                                       -> Else
    end.

check_vhost_access(User = #auth_user{username = Username,
                                     impl     = ImplFun},
                   VHost, AuthzData) ->
    UserDN = (ImplFun())#impl.user_dn,
    OptionsArgs = context_as_options(AuthzData, undefined),
    ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(Username),
    Args = [{username, Username},
            {user_dn,  UserDN},
            {vhost,    VHost}] ++ OptionsArgs ++ ADArgs,
    ?L("CHECK: ~ts for ~ts", [log_vhost(Args), log_user(User)]),
    R0 = evaluate_ldap(env(vhost_access_query), Args, User),
    R1 = ensure_rabbit_authz_backend_result(R0),
    ?L("DECISION: ~ts for ~ts: ~tp (~tp)",
       [log_vhost(Args), log_user(User),
        log_result(R0), log_result(R1)]),
    R1.

check_resource_access(User = #auth_user{username = Username,
                                        impl     = ImplFun},
                      #resource{virtual_host = VHost, kind = Type, name = Name},
                      Permission,
                      AuthzContext) ->
    UserDN = (ImplFun())#impl.user_dn,
    OptionsArgs = context_as_options(AuthzContext, undefined),
    ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(Username),
    Args = [{username,   Username},
            {user_dn,    UserDN},
            {vhost,      VHost},
            {resource,   Type},
            {name,       Name},
            {permission, Permission}] ++ OptionsArgs ++ ADArgs,
    ?L("CHECK: ~ts for ~ts", [log_resource(Args), log_user(User)]),
    R0 = evaluate_ldap(env(resource_access_query), Args, User),
    R1 = ensure_rabbit_authz_backend_result(R0),
    ?L("DECISION: ~ts for ~ts: ~tp (~tp)",
       [log_resource(Args), log_user(User),
        log_result(R0), log_result(R1)]),
    R1.

check_topic_access(User = #auth_user{username = Username,
                                     impl     = ImplFun},
                   #resource{virtual_host = VHost, kind = topic = Resource, name = Name},
                   Permission,
                   Context) ->
    UserDN = (ImplFun())#impl.user_dn,
    OptionsArgs = context_as_options(Context, undefined),
    ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(Username),
    Args0 = [{username,   Username},
             {user_dn,    UserDN},
             {vhost,      VHost},
             {resource,   Resource},
             {name,       Name},
             {permission, Permission}] ++ OptionsArgs ++ ADArgs,
    Args = case Permission of
               read -> [A || {K, V} = A <- Args0,
                             K =:= routing_key orelse not has_wildcard_word(V)];
               _    -> Args0
           end,
    ?L("CHECK: ~ts for ~ts", [log_resource(Args), log_user(User)]),
    R0 = evaluate_ldap(env(topic_access_query), Args, User),
    R1 = ensure_rabbit_authz_backend_result(R0),
    ?L("DECISION: ~ts for ~ts: ~tp (~tp)",
        [log_resource(Args), log_user(User),
         log_result(R0), log_result(R1)]),
    R1.

has_wildcard_word(V) when is_binary(V) ->
    lists:any(fun(W) -> W =:= <<"*">> orelse W =:= <<"#">> end,
              binary:split(V, <<".">>, [global]));
has_wildcard_word(_) ->
    false.

expiry_timestamp(_) -> never.

%%--------------------------------------------------------------------

ensure_rabbit_authz_backend_result(true) ->
    true;
ensure_rabbit_authz_backend_result(false) ->
    false;
ensure_rabbit_authz_backend_result({error, _}=Error) ->
    Error;
% rabbitmq/rabbitmq-auth-backend-ldap#116
ensure_rabbit_authz_backend_result({refused, _, _}) ->
    false;
ensure_rabbit_authz_backend_result({ok, _}) ->
    true;
ensure_rabbit_authz_backend_result({ok, _, _}) ->
    true.

context_as_options(Context, Namespace) when is_map(Context) ->
    % filter keys that would erase fixed variables
    lists:flatten([begin
         Value = maps:get(Key, Context),
         case Value of
             MapOfValues when is_map(MapOfValues) ->
                 context_as_options(MapOfValues, Key);
             SimpleValue ->
                 case Namespace of
                     undefined ->
                         {rabbit_data_coercion:to_atom(Key), SimpleValue};
                     Namespace ->
                         {create_option_name_with_namespace(Namespace, Key), Value}
                 end
         end
     end || Key <- maps:keys(Context), lists:member(
                    rabbit_data_coercion:to_atom(Key),
                    ?RESOURCE_ACCESS_QUERY_VARIABLES) =:= false]);
context_as_options(_, _) ->
    [].

create_option_name_with_namespace(Namespace, Key) ->
    rabbit_data_coercion:to_atom(
        rabbit_data_coercion:to_list(Namespace) ++ "." ++ rabbit_data_coercion:to_list(Key)
    ).

evaluate(Query, Args, User, LDAP) ->
    ?L1("evaluating query: ~tp", [Query]),
    evaluate0(Query, Args, User, LDAP).

evaluate0({constant, Bool}, _Args, _User, _LDAP) ->
    ?L1("evaluated constant: ~tp", [Bool]),
    Bool;

evaluate0({for, [{Type, Value, SubQuery}|Rest]}, Args, User, LDAP) ->
    case pget(Type, Args) of
        undefined -> {error, {args_do_not_contain, Type, Args}};
        Value     -> ?L1("selecting subquery ~ts = ~ts", [Type, Value]),
                     evaluate(SubQuery, Args, User, LDAP);
        _         -> evaluate0({for, Rest}, Args, User, LDAP)
    end;

evaluate0({for, []}, _Args, _User, _LDAP) ->
    {error, {for_query_incomplete}};

evaluate0({exists, DNPattern}, Args, _User, LDAP) ->
    %% eldap forces us to have a filter. objectClass should always be there.
    Filter = eldap:present("objectClass"),
    DN = fill_dn_with_username(DNPattern, Args),
    R = object_exists(DN, Filter, LDAP),
    ?L1("evaluated exists for \"~ts\": ~tp", [DN, R]),
    R;

evaluate0({in_group, DNPattern}, Args, User, LDAP) ->
    evaluate({in_group, DNPattern, "member"}, Args, User, LDAP);

evaluate0({in_group, DNPattern, Desc}, Args,
          #auth_user{impl = ImplFun}, LDAP) ->
    UserDN = (ImplFun())#impl.user_dn,
    Filter = eldap:equalityMatch(Desc, UserDN),
    DN = fill_dn_with_username(DNPattern, Args),
    R = object_exists(DN, Filter, LDAP),
    ?L1("evaluated in_group for \"~ts\": ~tp", [DN, R]),
    R;

evaluate0({in_group_nested, DNPattern}, Args, User, LDAP) ->
	evaluate({in_group_nested, DNPattern, "member", subtree},
             Args, User, LDAP);
evaluate0({in_group_nested, DNPattern, Desc}, Args, User, LDAP) ->
    evaluate({in_group_nested, DNPattern, Desc, subtree},
             Args, User, LDAP);
evaluate0({in_group_nested, DNPattern, Desc, Scope}, Args,
          #auth_user{impl = ImplFun}, LDAP) ->
    GroupsBase = case env(group_lookup_base) of
                     none ->
                         get_expected_env_str(dn_lookup_base, none);
                     B ->
                         B
                 end,
    GroupDN = fill_dn_with_username(DNPattern, Args),
    EldapScope =
        case Scope of
            subtree      -> eldap:wholeSubtree();
            singlelevel  -> eldap:singleLevel();
            single_level -> eldap:singleLevel();
            onelevel     -> eldap:singleLevel();
            one_level    -> eldap:singleLevel()
        end,
    UserDN = (ImplFun())#impl.user_dn,
    search_nested_group(LDAP, Desc, GroupsBase, EldapScope, UserDN, GroupDN, []);

evaluate0({'not', SubQuery}, Args, User, LDAP) ->
    case evaluate(SubQuery, Args, User, LDAP) of
        {error, _} = E ->
            E;
        R ->
            ?L1("negated result to ~ts", [R]),
            not R
    end;

evaluate0({'and', Queries}, Args, User, LDAP) when is_list(Queries) ->
    R = lists:foldl(fun (Q,  true)         -> evaluate(Q, Args, User, LDAP);
                        (_Q, {error, _} = E) -> E;
                        % Treat any other non-true result as false
                        (_Q, _Result)      -> false
                    end, true, Queries),
    ?L1("'and' result: ~tp", [R]),
    R;

evaluate0({'or', Queries}, Args, User, LDAP) when is_list(Queries) ->
    R = lists:foldl(fun (_Q, true)          -> true;
                        (Q,  {error, _} = E) -> case evaluate(Q, Args, User, LDAP) of
                                                    true -> true;
                                                    _    -> E
                                                end;
                        (Q,  _Result)       -> evaluate(Q, Args, User, LDAP)
                    end, false, Queries),
    ?L1("'or' result: ~tp", [R]),
    R;

evaluate0({equals, StringQuery1, StringQuery2}, Args, User, LDAP) ->
    safe_eval(fun (String1, String2) ->
                      R  = if String1 =:= String2 -> true;
                              true -> is_multi_attr_member(String1, String2)
                           end,
                      ?L1("evaluated equals \"~ts\", \"~ts\": ~ts",
                          [format_multi_attr(String1),
                           format_multi_attr(String2), R]),
                      R
              end,
              evaluate(StringQuery1, Args, User, LDAP),
              evaluate(StringQuery2, Args, User, LDAP));

evaluate0({match, {string, _} = StringQuery, {string, _} = REQuery}, Args, User, LDAP) ->
    safe_eval(fun (String1, String2) ->
                      do_match(String1, String2)
              end,
              evaluate(StringQuery, Args, User, LDAP),
              evaluate_re(REQuery, Args, User, LDAP));

evaluate0({match, StringQuery, {string, _} = REQuery}, Args, User, LDAP) when is_list(StringQuery)->
    safe_eval(fun (String1, String2) ->
                      do_match(String1, String2)
              end,
        evaluate(StringQuery, Args, User, LDAP),
        evaluate_re(REQuery, Args, User, LDAP));

evaluate0({match, {string, _} = StringQuery, REQuery}, Args, User, LDAP) when is_list(REQuery) ->
    safe_eval(fun (String1, String2) ->
                      do_match(String1, String2)
              end,
        evaluate(StringQuery, Args, User, LDAP),
        evaluate_re(REQuery, Args, User, LDAP));

evaluate0({match, StringQuery, REQuery}, Args, User, LDAP) when is_list(StringQuery),
                                                                is_list(REQuery)  ->
    safe_eval(fun (String1, String2) ->
                      do_match(String1, String2)
              end,
        evaluate(StringQuery, Args, User, LDAP),
        evaluate_re(REQuery, Args, User, LDAP));

evaluate0({match, StringQuery, REQuery}, Args, User, LDAP) ->
    safe_eval(fun (String1, String2) ->
                      do_match_multi(String1, String2)
              end,
        evaluate(StringQuery, Args, User, LDAP),
        evaluate_re(REQuery, Args, User, LDAP));

evaluate0(StringPattern, Args, User, LDAP) when is_list(StringPattern) ->
    evaluate0({string, StringPattern}, Args, User, LDAP);

evaluate0({string, StringPattern}, Args, _User, _LDAP) ->
    R = fill(StringPattern, Args),
    ?L1("evaluated string for \"~ts\"", [R]),
    R;

evaluate0({attribute, DNPattern, AttributeName}, Args, _User, LDAP) ->
    DN = fill_dn_with_username(DNPattern, Args),
    R = attribute(DN, AttributeName, LDAP),
    ?L1("evaluated attribute \"~ts\" for \"~ts\": ~tp",
        [AttributeName, DN, format_multi_attr(R)]),
    R;

evaluate0(Q, Args, _User, _LDAP) ->
    {error, {unrecognised_query, Q, Args}}.

evaluate_re(Pattern, Args, User, LDAP) when is_list(Pattern) ->
    evaluate_re({string, Pattern}, Args, User, LDAP);
evaluate_re({string, Pattern}, Args, _User, _LDAP) ->
    R = rabbit_auth_backend_ldap_util:fill_re(Pattern, Args),
    ?L1("evaluated regular expression for \"~ts\"", [R]),
    R;
evaluate_re({for, [{Type, Value, SubQuery}|Rest]}, Args, User, LDAP) ->
    case pget(Type, Args) of
        undefined -> {error, {args_do_not_contain, Type, Args}};
        Value     -> evaluate_re(SubQuery, Args, User, LDAP);
        _         -> evaluate_re({for, Rest}, Args, User, LDAP)
    end;
evaluate_re({for, []}, _Args, _User, _LDAP) ->
    {error, {for_query_incomplete}};
evaluate_re(Query, Args, User, LDAP) ->
    evaluate(Query, Args, User, LDAP).

search_groups(LDAP, Desc, GroupsBase, Scope, DN) ->
    Filter = eldap:equalityMatch(Desc, DN),
    case search(LDAP,
                      [{base, GroupsBase},
                       {filter, Filter},
                       {attributes, ["dn"]},
                       {scope, Scope}]) of
        {error, _} = E ->
            ?L("error searching for parent groups for \"~ts\": ~tp", [DN, E]),
            E;
        {ok, {referral, Referrals}} ->
            {error, {referrals_not_supported, Referrals}};
        {ok, {eldap_search_result, [], _Referrals, _Controls}}->
            [];
        {ok, {eldap_search_result, Entries, _Referrals, _Controls}} ->
            [ON || #eldap_entry{object_name = ON} <- Entries]
    end.

search_nested_group(LDAP, Desc, GroupsBase, Scope, CurrentDN, TargetDN, Path) ->
    Pred0 = fun(S) ->
                string:equal(CurrentDN, S, true)
            end,
    case lists:any(Pred0, Path) of
        true  ->
            ?L("recursive cycle on DN ~ts while searching for group ~ts",
               [CurrentDN, TargetDN]),
            false;
        false ->
            case search_groups(LDAP, Desc, GroupsBase, Scope, CurrentDN) of
                {error, _} = E ->
                    E;
                GroupDNs ->
                    Pred1 = fun(S) ->
                                string:equal(TargetDN, S, true)
                            end,
                    case lists:any(Pred1, GroupDNs) of
                        true  ->
                            true;
                        false ->
                            NextPath = [CurrentDN | Path],
                            any_or_error(fun(DN) ->
                                search_nested_group(LDAP, Desc, GroupsBase, Scope,
                                                    DN, TargetDN, NextPath)
                            end,
                            GroupDNs)
                    end
            end
    end.

any_or_error(Fun, List) ->
    lists:foldl(fun (_X, true) -> true;
                    (X,  Acc)  -> case Fun(X) of
                                      true           -> true;
                                      false          -> Acc;
                                      {error, _} = E -> E
                                  end
                end, false, List).

safe_eval(_F, {error, E} = Error, _) when E =/= not_found -> Error;
safe_eval(_F, _, {error, E} = Error) when E =/= not_found -> Error;
safe_eval(_F, {error, _}, _)                              -> false;
safe_eval(_F, _,          {error, _})                     -> false;
safe_eval(F,  V1,         V2)                             -> F(V1, V2).

do_match(S1, S2) ->
    R = case rabbit_re:run(S1, S2, [report_errors, {capture, none}]) of
            match          -> true;
            nomatch        -> false;
            {error, _} = E -> E
        end,
    log_match(S1, S2, R),
    R.

%% In some cases when fetching regular expressions, LDAP evalution()
%% returns a list of strings, so we need to wrap guards around that.
%% If a list of strings is returned, loop and match versus each element.
do_match_multi(S1, []) ->
    R = false,
    log_match(S1, [], R),
    R;
do_match_multi(S1 = [H1|_], [H2|Tail]) when is_list(H2) and not is_list(H1) ->
    case do_match(S1, H2) of
        false       -> do_match_multi(S1, Tail);
        TrueOrError -> TrueOrError
    end;
do_match_multi([], S2) ->
    R = false,
    log_match([], S2, R),
    R;
do_match_multi([H1|Tail], S2 = [H2|_] ) when is_list(H1) and not is_list(H2) ->
    case do_match(H1, S2) of
        false       -> do_match_multi(Tail, S2);
        TrueOrError -> TrueOrError
    end;
do_match_multi([H1|_],[H2|_]) when is_list(H1) and is_list(H2) ->
    false; %% Unsupported combination
do_match_multi(S1, S2) ->
    do_match(S1, S2).

log_match(String, RE, Result) ->
    ?L1("evaluated match \"~ts\" against RE \"~ts\": ~tP",
        [format_multi_attr(String),
         format_multi_attr(RE), Result, ?FORMAT_DEPTH_LIMIT]).

object_exists(DN, Filter, LDAP) ->
    case search(LDAP,
                      [{base, DN},
                       {filter, Filter},
                       {attributes, ["objectClass"]}, %% Reduce verbiage
                       {scope, eldap:baseObject()}]) of
        {ok, {referral, Referrals}} ->
            {error, {referrals_not_supported, Referrals}};
        {ok, {eldap_search_result, Entries, _Referrals, _Controls}} ->
            length(Entries) > 0;
        {error, _} = E ->
            E
    end.

attribute(DN, AttributeName, LDAP) ->
    case search(LDAP,
                      [{base, DN},
                       {filter, eldap:present("objectClass")},
                       {attributes, [AttributeName]},
                       {scope, eldap:baseObject()}]) of
        {ok, {referral, Referrals}} ->
            {error, {referrals_not_supported, Referrals}};
        {ok, {eldap_search_result, E = [#eldap_entry{}|_], _Referrals, _Controls}} ->
            get_attributes(AttributeName, E);
        {ok, {eldap_search_result, [], _Referrals, _Controls}} ->
            {error, noSuchObject};
        {error, _} = E ->
            E
    end.

evaluate_ldap(Q, Args, User) ->
    with_ldap(creds(User), fun(LDAP) -> evaluate(Q, Args, User, LDAP) end).

%%--------------------------------------------------------------------

with_ldap(Creds, Fun) -> with_ldap(Creds, Fun, env(servers)).

with_ldap(_Creds, _Fun, undefined) ->
    {error, no_ldap_servers_defined};

with_ldap({error, _} = E, _Fun, _State) ->
    E;

%% TODO - while we now pool LDAP connections we don't make any attempt
%% to avoid rebinding if the connection is already bound as the user
%% of interest, so this could still be more efficient.
with_ldap({ok, Creds}, Fun, Servers) ->
    Opts0 = [{port, env(port)},
             {idle_timeout, env(idle_timeout)},
             {anon_auth, env(anon_auth)}],
    Opts1 = case env(log) of
                network ->
                    Pre = "    LDAP network traffic: ",
                    ?LOG_INFO("LDAP connecting to servers: ~tp", [Servers],
                              #{domain => ?RMQLOG_DOMAIN_LDAP}),
                    [{log, fun(1, S, A) ->
                                   ?LOG_WARNING(Pre ++ S, A,
                                                #{domain => ?RMQLOG_DOMAIN_LDAP});
                              (2, S, A) ->
                                   ?LOG_INFO(Pre ++ S, scrub_creds(A, []),
                                             #{domain => ?RMQLOG_DOMAIN_LDAP})
                           end} | Opts0];
                network_unsafe ->
                    Pre = "    LDAP network traffic: ",
                    ?LOG_INFO("    LDAP connecting to servers: ~tp", [Servers],
                              #{domain => ?RMQLOG_DOMAIN_LDAP}),
                    [{log, fun(1, S, A) ->
                                   ?LOG_WARNING(Pre ++ S, A,
                                                #{domain => ?RMQLOG_DOMAIN_LDAP});
                              (2, S, A) ->
                                   ?LOG_INFO(Pre ++ S, A,
                                             #{domain => ?RMQLOG_DOMAIN_LDAP})
                           end} | Opts0];
                _ ->
                    Opts0
            end,
    %% eldap defaults to 'infinity' but doesn't allow you to set that. Harrumph.
    Opts = case env(timeout) of
               infinity -> Opts1;
               MS       -> [{timeout, MS} | Opts1]
           end,

    worker_pool:submit(
      ldap_pool,
      fun () ->
              try with_login(Creds, Servers, Opts, Fun) of
                  {error, {gen_tcp_error, _}} ->
                      purge_connection(Creds, Servers, Opts),
                      with_login(Creds, Servers, Opts, Fun);
                  Result -> Result
              catch
                  %% An exit of a pool worker counts towards the restart intensity of the pool.
                  Class:Reason ->
                      ?LOG_ERROR("LDAP operation failed: ~tp:~tP",
                                 [Class, Reason, ?FORMAT_DEPTH_LIMIT],
                                 #{domain => ?RMQLOG_DOMAIN_LDAP}),
                      {error, ldap_evaluate_error}
              end
      end, reuse).

with_login(Creds, Servers, Opts, Fun) ->
    with_login(Creds, Servers, Opts, Fun, ?LDAP_OPERATION_RETRIES).
with_login(_Creds, _Servers, _Opts, _Fun, 0 = _RetriesLeft) ->
    ?LOG_WARNING("LDAP failed to perform an operation. TCP connection to a LDAP server was closed or otherwise defunct. Exhausted all retries.",
                 #{domain => ?RMQLOG_DOMAIN_LDAP}),
    {error, ldap_connect_error};
with_login(Creds, Servers, Opts, Fun, RetriesLeft) ->
    case get_or_create_conn(Creds == anon, Servers, Opts) of
        {ok, {ConnType, LDAP}} ->
            try
                login(Creds, LDAP, Fun)
            catch
                throw:{ldap_connection_error, LDAP, _} ->
                    case ConnType of
                        eldap_transient -> unlink(LDAP), exit(LDAP, closed);
                        _               -> ok
                    end,
                    purge_connection(Creds, Servers, Opts),
                    with_login(Creds, Servers, Opts, Fun, RetriesLeft - 1)
            after
                case ConnType of
                    eldap_transient -> eldap:close(LDAP);
                    _               -> ok
                end
            end;
        Error ->
            ?L1("connect error: ~tp", [Error]),
            case Error of
                {error, {gen_tcp_error, _}} -> Error;
                %% Do not report internal connection error to a client
                _Other                      -> {error, ldap_connect_error}
            end
    end.

login(anon, LDAP, Fun) ->
    ?L1("anonymous bind", []),
    call_ldap_fun(Fun, LDAP, "");
login({UserDN, Password}, LDAP, Fun) ->
    case ldap_result(LDAP, eldap:simple_bind(LDAP, UserDN, Password)) of
        ok ->
            ?L1("bind succeeded: ~ts", [scrub_dn(UserDN, env(log))]),
            call_ldap_fun(Fun, LDAP, UserDN);
        {error, invalidCredentials} ->
            ?L1("bind returned \"invalid credentials\": ~ts",
                [scrub_dn(UserDN, env(log))]),
            invalid_credentials_refused(UserDN);
        {error, E} ->
            ?L1("bind error: ~tp ~tp", [scrub_dn(UserDN, env(log)), E]),
            {error, ldap_bind_error}
    end.

search(LDAP, Args) ->
    ldap_result(LDAP, eldap:search(LDAP, Args)).

ldap_result(LDAP, {error, Reason} = Error) ->
    case Reason of
        ldap_closed        -> throw({ldap_connection_error, LDAP, Error});
        {gen_tcp_error, _} -> throw({ldap_connection_error, LDAP, Error});
        _ ->
            case is_late_reply(Reason) of
                true  -> throw({ldap_connection_error, LDAP, Error});
                false -> Error
            end
    end;
ldap_result(_LDAP, Result) ->
    Result.

%% eldap wraps a reply to a different request in an error tuple.
is_late_reply({ok, Msg}) ->
    is_tuple(Msg) andalso element(1, Msg) =:= 'LDAPMessage';
is_late_reply({Op, _}) ->
    lists:member(Op, [bindResponse, searchResEntry, searchResDone, searchResRef,
                     modifyResponse, addResponse, delResponse, modDNResponse,
                     compareResponse, extendedResp, intermediateResponse]);
is_late_reply(_) ->
    false.

purge_connection(Creds, Servers, Opts) ->
    %% purge and retry with a new connection
    ?LOG_WARNING("TCP connection to a LDAP server was closed or otherwise defunct.",
                 #{domain => ?RMQLOG_DOMAIN_LDAP}),
    purge_conn(Creds == anon, Servers, Opts),
    ?LOG_WARNING("LDAP will retry with a new connection.",
                 #{domain => ?RMQLOG_DOMAIN_LDAP}).

call_ldap_fun(Fun, LDAP, UserDN) ->
    case ldap_result(LDAP, Fun(LDAP)) of
        {error, E} ->
            ?L1("evaluate error: ~ts ~tp", [scrub_dn(UserDN, env(log)), E]),
            {error, ldap_evaluate_error};
        Other -> Other
    end.

%% Gets either the anonymous or bound (authenticated) connection
get_or_create_conn(IsAnon, Servers, Opts) ->
    Conns = case get(ldap_conns) of
                undefined -> #{};
                Dict      -> Dict
            end,
    Key = {IsAnon, Servers, Opts},
    case maps:find(Key, Conns) of
        {ok, Conn} ->
            Timeout = rabbit_misc:pget(idle_timeout, Opts, infinity),
            %% Defer the timeout by re-setting it.
            _ = set_connection_timeout(Key, Timeout),
            {ok, {eldap_pooled, Conn}};
        error      ->
            {Timeout, EldapOpts} = case lists:keytake(idle_timeout, 1, Opts) of
                false                             -> {infinity, Opts};
                {value, {idle_timeout, T}, EOpts} -> {T, EOpts}
            end,
            case {eldap_open(Servers, EldapOpts), Timeout} of
                %% If the timeout was set to 0, treat it as a one-off connection.
                %% See rabbitmq/rabbitmq-auth-backend-ldap#120 for background.
                {{ok, Conn}, 0} ->
                    {ok, {eldap_transient, Conn}};
                %% Non-zero timeout, put it in the pool
                {{ok, Conn}, Timeout} ->
                    put(ldap_conns, maps:put(Key, Conn, Conns)),
                    _ = set_connection_timeout(Key, Timeout),
                    {ok, {eldap_pooled, Conn}};
                {Error, _} ->
                    Error
            end
    end.

set_connection_timeout(_, infinity) ->
    ok;
set_connection_timeout(Key, Timeout) when is_integer(Timeout) ->
    worker_pool_worker:set_timeout(Key, Timeout,
        fun() ->
            Conns = case get(ldap_conns) of
                undefined -> #{};
                Dict      -> Dict
            end,
            case maps:find(Key, Conns) of
                {ok, Conn} ->
                    eldap:close(Conn),
                    put(ldap_conns, maps:remove(Key, Conns));
                _ -> ok
            end
        end).

%% Get attribute(s) from eldap entry
get_attributes(_AttrName, []) -> {error, not_found};
get_attributes(AttrName, [#eldap_entry{attributes = A}|Rem]) ->
    %% Attribute names are case-insensitive, see RFC 4512, section 2.5.
    case [Values || {Name, Values} <- A, string:equal(Name, AttrName, true)] of
        [[Attr] | _]                       -> Attr;
        [Attrs | _] when length(Attrs) > 1 -> Attrs;
        _                                  -> get_attributes(AttrName, Rem)
    end;
get_attributes(AttrName, [_|Rem])    -> get_attributes(AttrName, Rem).

%% Format multiple attribute values for logging
%% The attribute can be:
%%  - an ascii string (Erlang recognizes it as a printable_list)
%%  - an non-ascii string (Erlang does not recognize it as a printable_list)
%%  - a list/array of strings, which may contain ascii only or non-ascii and ascii characters
utf8_list_to_string(List) -> unicode:characters_to_list(list_to_binary(List)).
join_utf8_list(Acc, Sep, List) -> Acc ++ utf8_list_to_string(List) ++ Sep.

format_multi_attr_value(Acc, _Sep, []) -> Acc;
format_multi_attr_value(Acc, Sep, [H|T]) when is_list(H) ->
  [H1|_T1] = H,
  case H1 of
    V when is_list(V) -> format_multi_attr_value(join_utf8_list(Acc, Sep, V), Sep, T);
    _ -> format_multi_attr_value(join_utf8_list(Acc, Sep, H), Sep, T)
  end;
format_multi_attr_value(Acc, Sep, List) -> join_utf8_list(Acc, Sep, List).

format_multi_attr(Attrs) -> format_multi_attr(io_lib:printable_list(Attrs), Attrs).
format_multi_attr(true, Attrs)                     -> Attrs;
format_multi_attr(_,    Attrs) when is_list(Attrs) ->
  [H|_T] = Attrs,
  case H of
    V when is_list(V) -> format_multi_attr_value("", "; ", Attrs);
    _ -> utf8_list_to_string(Attrs)
  end;
format_multi_attr(_,    Error)                     -> Error.

%% In case of multiple attributes, check for equality bi-directionally
is_multi_attr_member(Str1, Str2) ->
    lists:member(Str1, Str2) orelse lists:member(Str2, Str1).

purge_conn(IsAnon, Servers, Opts) ->
    Conns = case get(ldap_conns) of
                undefined -> #{};
                Dict      -> Dict
            end,
    Key = {IsAnon, Servers, Opts},
    case maps:find(Key, Conns) of
        {ok, Conn} ->
            ?LOG_WARNING("LDAP will purge an already closed or defunct LDAP server connection from the pool",
                         #{domain => ?RMQLOG_DOMAIN_LDAP}),
            % We cannot close the connection with eldap:close/1 because as of OTP-13327
            % eldap will try to do_unbind first, which fails or waits on a defunct
            % connection, so we kill its process.
            unlink(Conn),
            exit(Conn, closed),
            put(ldap_conns, maps:remove(Key, Conns)),
            ok;
        error ->
            %% One-off connections (`idle_timeout = 0`) are never pooled, and
            %% nothing is pooled when the connection could not be opened.
            ok
    end.

eldap_open(Servers, Opts) ->
    case eldap:open(Servers, ssl_conf() ++ Opts) of
        {ok, LDAP} ->
            TLS = env(use_starttls),
            case {TLS, at_least("5.10.4")} of %%R16B03
                {false, _}     -> {ok, LDAP};
                {true,  false} -> exit({starttls_requires_min_r16b3});
                {true,  _}     -> TLSOpts = ssl_options(),
                                  ELDAP = eldap, %% Fool xref
                                  case ELDAP:start_tls(LDAP, TLSOpts) of
                                      ok    -> {ok, LDAP};
                                      Error -> unlink(LDAP),
                                               exit(LDAP, closed),
                                               Error
                                  end
            end;
        Error ->
            Error
    end.

%% We must make sure not to add SSL options unless:
%% a) we have at least R16A
%% b) we have SSL turned on (or it breaks StartTLS...)
ssl_conf() ->
    ssl_conf(env(use_ssl, false)).

ssl_conf(true) ->
    [{ssl, true}, {sslopts, ssl_options()}];
ssl_conf(false) ->
    [{ssl, false}].

ssl_options() ->
    ssl_options(env(ssl_options)).

ssl_options(Opts0) ->
    Opts1 = rabbit_ssl_options:fix_client(Opts0),
    case env(ssl_hostname_verification, undefined) of
        wildcard ->
            ?LOG_DEBUG("Enabling wildcard-aware hostname verification for LDAP client connections",
                       #{domain => ?RMQLOG_DOMAIN_LDAP}),
            %% Needed for non-HTTPS connections that connect to servers that use wildcard certificates.
            %% See https://erlang.org/doc/man/public_key.html#pkix_verify_hostname_match_fun-1.
            [{customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]} | Opts1];
        _ ->
            Opts1
    end.

at_least(Ver) ->
    rabbit_misc:version_compare(erlang:system_info(version), Ver) =/= lt.

% Note:
% Default is configured in the Makefile
get_expected_env_str(Key, Default) ->
    V = case env(Key) of
            Default ->
                ?LOG_WARNING("rabbitmq_auth_backend_ldap configuration key '~tp' is set to "
                             "the default value of '~tp', expected to get a non-default value",
                             [Key, Default],
                             #{domain => ?RMQLOG_DOMAIN_LDAP}),
                Default;
            V0 ->
                V0
        end,
    rabbit_data_coercion:to_list(V).

env(ssl_options) ->
    case application:get_env(?APP, ssl_options) of
        {ok, undefined} -> [{verify, verify_peer}];
        {ok, V}         -> V;
        %% be extra defensive against `advanced.config` mistakes
        undefined       -> [{verify, verify_peer}]
    end;
env(Key) ->
    case application:get_env(?APP, Key) of
        {ok, V} -> V;
        undefined -> undefined
    end.

env(Key, Default) ->
    application:get_env(?APP, Key, Default).

login_fun(User, UserDN, Password, AuthProps) ->
    fun(L) -> case pget(vhost, AuthProps) of
                  undefined -> do_login(User, UserDN, Password, L);
                  VHost     -> do_login(User, UserDN, Password, VHost, L)
              end
    end.

do_login(Username, PrebindUserDN, Password, LDAP) ->
    do_login(Username, PrebindUserDN, Password, <<>>, LDAP).

do_login(Username, unknown, Password, VHost, LDAP) ->
    case username_to_dn(Username, LDAP, dn_lookup_when()) of
        UserDN when is_list(UserDN) -> do_login1(Username, UserDN, Password, VHost, LDAP);
        Refused                     -> Refused
    end;
do_login(Username, PrebindUserDN, Password, VHost, LDAP) ->
    do_login1(Username, PrebindUserDN, Password, VHost, LDAP).

do_login1(Username, UserDN, Password, VHost, LDAP) ->
    User = #auth_user{username     = Username,
                      impl         = fun() -> #impl{user_dn  = UserDN,
                                                    password = Password}
                                     end},
    DTQ = fun (LDAPn) -> do_tag_queries(Username, UserDN, User, VHost, LDAPn) end,
    TagRes = case env(other_bind) of
                 as_user -> DTQ(LDAP);
                 _       -> with_ldap(creds(User), DTQ)
             end,
    case TagRes of
        {ok, L} -> {ok, User#auth_user{tags = [Tag || {Tag, true} <- L]}};
        E       -> E
    end.

do_tag_queries(Username, UserDN, User, VHost, LDAP) ->
    {ok, [begin
              ?L1("CHECK: does ~ts have tag ~ts?", [Username, Tag]),
              VhostArgs = vhost_if_defined(VHost),
              ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(Username),
              EvalArgs = [{username, Username}, {user_dn, UserDN}] ++ VhostArgs ++ ADArgs,
              R = evaluate(Q, EvalArgs, User, LDAP),
              ?L1("DECISION: does ~ts have tag ~ts? ~tp",
                  [Username, Tag, R]),
              {Tag, R}
          end || {Tag, Q} <- env(tag_queries)]}.

vhost_if_defined([])    -> [];
vhost_if_defined(<<>>)  -> [];
vhost_if_defined(VHost) -> [{vhost, VHost}].

dn_lookup_when() ->
    case {env(dn_lookup_attribute), env(dn_lookup_bind)} of
        {none, _} ->
            never;
        {_, as_user} ->
            postbind;
        %% make it more obvious what the invariants are,
        %% see rabbitmq/rabbitmq-auth-backend-ldap#94. MK.
        {_, anon} ->
            prebind;
        {_, _} ->
            prebind
    end.

username_to_dn_prebind(Username) ->
    with_ldap({ok, env(dn_lookup_bind)},
              fun (LDAP) -> dn_lookup(Username, LDAP, prebind) end).

username_to_dn(Username, LDAP,  postbind) -> dn_lookup(Username, LDAP, postbind);
username_to_dn(Username, _LDAP, prebind)  -> username_to_dn_prebind(Username);
username_to_dn(Username, _LDAP, _When)    -> escaped_user_dn(Username).

dn_lookup(Username, LDAP, When) ->
    Filled = fill_user_dn_pattern(Username),
    Attribute = get_expected_env_str(dn_lookup_attribute, none),
    case dn_search(LDAP, Attribute, Filled, {value, Attribute, list_to_binary(Filled)}) of
        {ok, DN} ->
            ?L1("DN lookup: ~ts -> ~ts", [Username, DN]),
            DN;
        not_found ->
            ?L1("DN lookup: no entry for ~ts", [Filled]),
            case When =:= prebind orelse env(user_bind_pattern) =:= none of
                true  -> try_ad_lookups(ad_lookups(Filled), Username, LDAP);
                false -> dn_lookup_refused(Username)
            end;
        {not_unique, DNs} ->
            log_not_unique(Filled, DNs),
            dn_lookup_not_unique(Username);
        {error, _} = E ->
            E
    end.

log_not_unique(Value, DNs) ->
    ?LOG_WARNING("Searching for DN for ~ts, got back ~tp",
                 [Value, DNs],
                 #{domain => ?RMQLOG_DOMAIN_LDAP}).

dn_search(LDAP, Attribute, Value, Match) ->
    case search(LDAP,
                [{base, get_expected_env_str(dn_lookup_base, none)},
                 {filter, eldap:equalityMatch(Attribute, rabbit_data_coercion:to_list(Value))},
                 {attributes, match_attributes(Match)}]) of
        {ok, {referral, Referrals}} ->
            {error, {referrals_not_supported, Referrals}};
        {ok, {eldap_search_result, Entries, _Referrals, _Controls}} ->
            case [DN || #eldap_entry{object_name = DN} = E <- Entries,
                        entry_matches(Match, E)] of
                [DN] -> {ok, DN};
                []   -> not_found;
                DNs  -> {not_unique, DNs}
            end;
        {error, _} = E ->
            E
    end.

%% Active Directory also accepts `DOMAIN\user` and `user@domain` as bind names.
try_ad_lookups([], Username, LDAP) ->
    existing_user_dn(Username, LDAP);
try_ad_lookups([{Attribute, Value, Match} | Rest], Username, LDAP) ->
    case dn_search(LDAP, Attribute, Value, Match) of
        {ok, DN} ->
            ?L1("DN lookup: ~ts -> ~ts", [Username, DN]),
            DN;
        not_found ->
            try_ad_lookups(Rest, Username, LDAP);
        {not_unique, DNs} ->
            log_not_unique(Value, DNs),
            dn_lookup_not_unique(Username);
        {error, _} = E ->
            E
    end.

ad_lookups(Filled) ->
    Name = list_to_binary(Filled),
    IsAD = is_binary(unicode:characters_to_binary(Name)) andalso
        string:equal(get_expected_env_str(dn_lookup_attribute, none),
                     "sAMAccountName", true),
    case {IsAD,
          rabbit_auth_backend_ldap_util:get_active_directory_args(Name),
          string:split(Name, "@", trailing)} of
        {true, [{ad_domain, Domain}, {ad_user, User}], _} ->
            [{"sAMAccountName", User, {principal_name, Domain, User}}];
        {true, [], [User, DNSDomain]} when User =/= <<>>, DNSDomain =/= <<>> ->
            [{"userPrincipalName", Name, {value, "userPrincipalName", Name}}];
        _ ->
            []
    end.

match_attributes({principal_name, _, _}) -> ["msDS-PrincipalName"];
match_attributes({value, Attribute, _})  -> [Attribute].

%% A lookup by the user part matches in every domain, so keep only the entries
%% in the domain the user named.
entry_matches({principal_name, Domain, User}, #eldap_entry{attributes = Attrs}) ->
    lists:any(fun({Attr, [Value]}) ->
                      string:equal(Attr, "msDS-PrincipalName", true) andalso
                          case binary:split(list_to_binary(Value), <<"\\">>) of
                              [EntryDomain, EntryUser] ->
                                  ascii_lowercase(EntryDomain) =:= ascii_lowercase(Domain)
                                      andalso names_equal(EntryUser, User);
                              _ ->
                                  false
                          end;
                 (_) ->
                      false
              end, Attrs);
%% The directory's equality match can fold more than case, such as character
%% width in AD.
entry_matches({value, Attribute, Name}, #eldap_entry{object_name = DN, attributes = Attrs}) ->
    %% The server can return the attribute under another name, such as `uid`
    %% for `userid`.
    case [list_to_binary(V) || {_, Vs} <- Attrs, V <- Vs] of
        [] ->
            ?LOG_WARNING("LDAP DN lookup: entry ~ts has no readable ~ts attribute",
                         [DN, Attribute],
                         #{domain => ?RMQLOG_DOMAIN_LDAP}),
            false;
        Values ->
            lists:any(fun(Value) -> names_equal(Value, Name) end, Values)
    end.

%% Unicode case folding also matches look-alikes, such as `ß` for `ss`, so
%% compare lowercased NFC forms.
names_equal(A, B) ->
    unicode:characters_to_binary(A) =:= A andalso
        unicode:characters_to_binary(B) =:= B andalso
        lowercase_nfc(A) =:= lowercase_nfc(B).

lowercase_nfc(Bin) ->
    unicode:characters_to_nfc_binary(string:lowercase(unicode:characters_to_nfc_binary(Bin))).

%% The client chooses the domain. Unicode case folding matches look-alikes,
%% such as U+212A KELVIN SIGN for `K`, and fails on invalid UTF-8.
ascii_lowercase(Bin) ->
    << <<(if C >= $A, C =< $Z -> C + 32; true -> C end)>> || <<C>> <= Bin >>.

existing_user_dn(Username, LDAP) ->
    case search(LDAP,
                [{base, escaped_user_dn(Username)},
                 {filter, eldap:present("objectClass")},
                 {attributes, ["objectClass"]},
                 {scope, eldap:baseObject()}]) of
        {ok, {eldap_search_result, [#eldap_entry{object_name = DN}], _Referrals, _Controls}} ->
            DN;
        _ ->
            dn_lookup_refused(Username)
    end.

dn_lookup_refused(Username) ->
    {refused, "LDAP DN lookup for '~ts' did not find a matching entry", [Username]}.

dn_lookup_not_unique(Username) ->
    {refused, "LDAP DN lookup for '~ts' found more than one matching entry", [Username]}.

invalid_credentials_refused(UserDN) ->
    {refused, "LDAP bind failed with invalid credentials for DN '~ts'", [UserDN]}.

fill_user_dn_pattern(Username) ->
    fill_raw(env(user_dn_pattern), Username).

escaped_user_dn(Username) ->
    fill_bind_dn(env(user_dn_pattern), Username).

simple_bind_fill_pattern(Username) ->
    simple_bind_fill_pattern(env(user_bind_pattern), Username).

simple_bind_fill_pattern(none, Username) ->
    escaped_user_dn(Username);
simple_bind_fill_pattern(Pattern, Username) ->
    fill_bind_dn(Pattern, Username).

fill_bind_dn(Pattern, Username) ->
    case is_dn_pattern(Pattern) of
        true  -> fill_dn_pattern(Pattern, Username, []);
        false -> fill_raw(Pattern, Username)
    end.

fill_raw(Pattern, Username) ->
    ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(Username),
    fill(Pattern, [{username, Username}] ++ ADArgs).

%% A DN always contains an `attr=value' pair. A pattern without one produces
%% a bind name that is not a DN — a complete DN supplied as the username, a
%% userPrincipalName, a down-level logon name — and RFC 4514 escaping would
%% corrupt such names.
is_dn_pattern(Pattern) ->
    lists:member($=, rabbit_data_coercion:to_list(Pattern)).

fill_dn_with_username(DNPattern, Args) ->
    Username = pget(username, Args),
    OtherArgs = [KV || {K, _} = KV <- Args,
                       K =/= username, K =/= ad_domain, K =/= ad_user],
    fill_dn_pattern(DNPattern, Username, OtherArgs).

fill_dn_pattern(Pattern, Username, OtherArgs) ->
    ADArgs = safe_ad_args(
               rabbit_auth_backend_ldap_util:get_active_directory_args(Username)),
    fill_dn(Pattern, [{username, Username}] ++ ADArgs ++ OtherArgs).

%% Rejects an unusable "DOMAIN\user" split: a backslash in the user part
%% makes the separator ambiguous, and an escaped user part starting with a
%% backslash would pair with a preceding literal one, un-escaping the
%% character after it (a DN injection). The AD variables then stay unfilled.
safe_ad_args([{ad_domain, _}, {ad_user, User}] = ADArgs) ->
    UserList = rabbit_data_coercion:to_list(User),
    EscapedUser = rabbit_ldap_rfc4514:escape_value(UserList),
    case lists:member($\\, UserList) orelse lists:prefix("\\", EscapedUser) of
        false -> ADArgs;
        true  -> []
    end;
safe_ad_args([]) ->
    [].

creds(User) -> creds(User, env(other_bind)).

creds(none, as_user) ->
    {error, "'other_bind' set to 'as_user' but no password supplied"};
creds(#auth_user{impl = ImplFun}, as_user) ->
    #impl{user_dn = UserDN, password = PW} = ImplFun(),
    {ok, {UserDN, PW}};
creds(_, Creds) ->
    {ok, Creds}.

%% Scrub credentials
scrub_creds([], Acc)      -> lists:reverse(Acc);
scrub_creds([H|Rem], Acc) ->
    scrub_creds(Rem, [scrub_payload_creds(H)|Acc]).

%% Scrub credentials from specific payloads
scrub_payload_creds({'BindRequest', N, DN, {simple, _PWD}}) ->
  {'BindRequest', N, scrub_dn(DN), {simple, ?SCRUBBED_CREDENTIAL}};
scrub_payload_creds(Any) -> Any.

scrub_dn(DN) -> scrub_dn(DN, network).

scrub_dn(DN, network_unsafe) -> DN;
scrub_dn(DN, false)          -> DN;
scrub_dn(DN, _) ->
    case is_dn(DN) of
        true -> scrub_rdn(string:lexemes(DN, ","), []);
        _    ->
            %% We aren't fully certain its a DN, & don't know what sensitive
            %% info could be contained, thus just scrub the entire credential
            ?SCRUBBED_CREDENTIAL
    end.

scrub_rdn([], Acc) ->
    string:join(lists:reverse(Acc), ",");
scrub_rdn([DN|Rem], Acc) ->
    DN0 = case try string:lexemes(DN, "=") catch _:_ -> [] end of
              L = [RDN, _] -> case string:lowercase(RDN) of
                                  "cn"  -> [RDN, ?SCRUBBED_CREDENTIAL];
                                  "dc"  -> [RDN, ?SCRUBBED_CREDENTIAL];
                                  "ou"  -> [RDN, ?SCRUBBED_CREDENTIAL];
                                  "uid" -> [RDN, ?SCRUBBED_CREDENTIAL];
                                  _     -> L
                              end;
              _Any ->
                  %% There's no RDN, log "xxxx=xxxx"
                  [?SCRUBBED_CREDENTIAL, ?SCRUBBED_CREDENTIAL]
          end,
  scrub_rdn(Rem, [string:join(DN0, "=")|Acc]).

is_dn(S) when is_list(S) ->
    case try string:lexemes(rabbit_data_coercion:to_list(S), "=")
         catch _:_ -> []
         end of
        L when length(L) > 1 -> true;
        _                    -> false
    end;
is_dn(_S) -> false.

log(Fmt,  Args) -> case env(log) of
                       false -> ok;
                       _     -> ?LOG_INFO(Fmt ++ "", Args,
                                          #{domain => ?RMQLOG_DOMAIN_LDAP})
                   end.

fill(Fmt, Args) ->
    ?L2("filling template \"~ts\" with~n            ~tp", [Fmt, Args]),
    R = rabbit_auth_backend_ldap_util:fill(Fmt, Args),
    ?L2("template result: \"~ts\"", [R]),
    R.

fill_dn(Fmt, Args) ->
    ?L2("filling DN template \"~ts\" with~n            ~tp", [Fmt, Args]),
    R = rabbit_ldap_rfc4514:fill_dn(Fmt, Args),
    ?L2("DN template result: \"~ts\"", [R]),
    R.

log_result({ok, #auth_user{}}) -> ok;
log_result(true)               -> ok;
log_result(false)              -> denied;
log_result({refused, _, _})    -> denied;
log_result(E)                  -> E.

log_user(#auth_user{username = U}) -> rabbit_misc:format("\"~ts\"", [U]).

log_vhost(Args) ->
    rabbit_misc:format("access to vhost \"~ts\"", [pget(vhost, Args)]).

log_resource(Args) ->
    rabbit_misc:format("~ts permission for ~ts \"~ts\" in \"~ts\"",
                       [pget(permission, Args), pget(resource, Args),
                        pget(name, Args), pget(vhost, Args)]).
