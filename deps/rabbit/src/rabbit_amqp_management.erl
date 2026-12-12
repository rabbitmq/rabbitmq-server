-module(rabbit_amqp_management).

-include("rabbit_amqp.hrl").
-include("amqqueue.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-export([handle_request/5]).

-import(rabbit_amqp_session,
        [check_resource_access/4,
         check_read_permitted_on_topic/4,
         check_write_permitted_on_topics/4]).
-import(rabbit_misc,
        [queue_resource/2,
         exchange_resource/2]).

-ifdef(TEST).
-export([check_routing_arg/5,
         check_alternate_exchange/4,
         check_dead_letter_exchange/4,
         check_dead_letter_routing_key/4,
         handle_http_req/8,
         args_amqp_to_amqpl/1,
         decode_queue/1,
         decode_exchange/1,
         decode_binding/1,
         parse_uri/1,
         decode_binding_path_segment/1,
         require_utf8/1]).
-endif.

-type permission_caches() :: {rabbit_amqp_session:permission_cache(),
                              rabbit_amqp_session:topic_permission_cache()}.

-define(DEAD_LETTER_EXCHANGE_KEY, <<"x-dead-letter-exchange">>).
-define(DEAD_LETTER_ROUTING_KEY_KEY, <<"x-dead-letter-routing-key">>).
-define(ALTERNATE_EXCHANGE_KEY, <<"alternate-exchange">>).

-spec handle_request(binary(),
                     rabbit_types:vhost(),
                     rabbit_types:user(),
                     pid(),
                     permission_caches()) ->
    {iolist(), permission_caches()}.
handle_request(Request, Vhost, User, ConnectionPid, PermCaches0) ->
    ReqSections = amqp10_framing:decode_bin(Request),

    {#'v1_0.properties'{
        message_id = MessageId,
        to = {utf8, HttpRequestTarget},
        subject = {utf8, HttpMethod},
        %% see Link Pair CS 01 §2.1
        %% https://docs.oasis-open.org/amqp/linkpair/v1.0/cs01/linkpair-v1.0-cs01.html#_Toc51331305
        reply_to = {utf8, <<"$me">>}},
     ReqBody
    } = decode_req(ReqSections, {undefined, undefined}),

    {StatusCode,
     RespBody,
     PermCaches
    } = try {PathSegments, QueryMap} = parse_uri(HttpRequestTarget),
            handle_http_req(HttpMethod,
                            PathSegments,
                            QueryMap,
                            ReqBody,
                            Vhost,
                            User,
                            ConnectionPid,
                            PermCaches0)
        catch throw:{?MODULE, StatusCode0, Explanation} ->
                  ?LOG_WARNING("request ~ts ~ts failed: ~ts",
                               [HttpMethod, HttpRequestTarget, Explanation]),
                  {StatusCode0, {utf8, Explanation}, PermCaches0}
        end,

    RespProps = #'v1_0.properties'{
                   subject = {utf8, StatusCode},
                   %% "To associate a response with a request, the correlation-id value of the response
                   %% properties MUST be set to the message-id value of the request properties."
                   %% [HTTP over AMQP WD 06 §5.1]
                   correlation_id = MessageId},
    RespAppProps = #'v1_0.application_properties'{
                      content = [
                                 {{utf8, <<"http:response">>}, {utf8, <<"1.1">>}}
                                ]},
    RespDataSect = #'v1_0.amqp_value'{content = RespBody},
    RespSections = [RespProps, RespAppProps, RespDataSect],
    ?TRACE("HTTP over AMQP request:~n ~tp~nHTTP over AMQP response:~n ~tp",
           [[amqp10_framing:pprint(Sect) || Sect <- ReqSections],
            [amqp10_framing:pprint(Sect) || Sect <- RespSections]]),
    IoList = [amqp10_framing:encode_bin(Sect) || Sect <- RespSections],
    {IoList, PermCaches}.

handle_http_req(<<"GET">>,
                [<<"queues">>, QNameBinQuoted],
                _Query,
                null,
                Vhost,
                User,
                _ConnPid,
                {PermCache0, TopicPermCache}) ->
    QNameBin = cow_uri:urldecode(QNameBinQuoted),
    QName = queue_resource(Vhost, QNameBin),
    %% Same permission check as for queue.declare with passive=true in AMQP 0.9.1
    PermCache = check_resource_any_access(QName, User, PermCache0),
    PermCaches = {PermCache, TopicPermCache},
    case rabbit_amqqueue:with(
           QName,
           fun(Q) ->
                   {ok, NumMsgs, NumConsumers} = rabbit_amqqueue:stat(Q),
                   case rabbit_volatile_queue:is(QNameBin) andalso
                        not rabbit_volatile_queue:exists(QName) of
                       true ->
                           {error, not_found};
                       false ->
                           RespPayload = encode_queue(Q, NumMsgs, NumConsumers),
                           {ok, {<<"200">>, RespPayload, PermCaches}}
                   end
           end) of
        {ok, Result} ->
            Result;
        {error, not_found} ->
            throw(<<"404">>, "~ts not found", [rabbit_misc:rs(QName)]);
        {error, {absent, Q, Reason}} ->
            absent(Q, Reason)
    end;

handle_http_req(HttpMethod = <<"PUT">>,
                PathSegments = [<<"queues">>, QNameBinQuoted],
                Query,
                ReqPayload,
                Vhost,
                User = #user{username = Username},
                ConnPid,
                {PermCache0, TopicPermCache}) ->
    #{durable := Durable,
      auto_delete := AutoDelete,
      exclusive := Exclusive,
      arguments := QArgs0
     } = decode_queue(ReqPayload),
    QNameBin = cow_uri:urldecode(QNameBinQuoted),
    Owner = case Exclusive of
                true -> ConnPid;
                false -> none
            end,
    QArgs = rabbit_amqqueue:augment_declare_args(
              Vhost, Durable, Exclusive, AutoDelete, QArgs0),
    case QNameBin of
        <<>> -> throw(<<"400">>, "declare queue with empty name not allowed", []);
        _ -> ok
    end,
    ok = prohibit_cr_lf(QNameBin),
    ok = require_utf8(QNameBin),
    QName = queue_resource(Vhost, QNameBin),
    ok = prohibit_reserved_amq(QName),
    PermCache1 = check_resource_access(QName, configure, User, PermCache0),
    rabbit_core_metrics:queue_declared(QName),

    case rabbit_amqqueue:with(
           QName,
           fun(Q) ->
                   try rabbit_amqqueue:assert_equivalence(
                         Q, Durable, AutoDelete, QArgs, Owner) of
                       ok ->
                           {ok, Msgs, Consumers} = rabbit_amqqueue:stat(Q),
                           RespPayload = encode_queue(Q, Msgs, Consumers),
                           {ok, {<<"200">>, RespPayload, {PermCache1, TopicPermCache}}}
                   catch exit:#amqp_error{name = precondition_failed,
                                          explanation = Expl} ->
                             throw(<<"409">>, "~ts", [Expl]);
                         exit:#amqp_error{explanation = Expl} ->
                             throw(<<"400">>, "~ts", [Expl])
                   end
           end,
           %% The declare takes over a delete whose owner died.
           fun({absent, _, deleting}) -> {error, not_found};
              (Reason) -> {error, Reason}
           end) of
        {ok, Result} ->
            Result;
        {error, not_found} ->
            PermCache = check_dead_letter_exchange(QName, QArgs, User, PermCache1),
            TopicPermCache1 = check_dead_letter_routing_key(
                                QName, QArgs, User, TopicPermCache),
            PermCaches = {PermCache, TopicPermCache1},
            try rabbit_amqqueue:declare(
                  QName, Durable, AutoDelete, QArgs, Owner, Username) of
                {new, Q} ->
                    rabbit_core_metrics:queue_created(QName),
                    RespPayload = encode_queue(Q, 0, 0),
                    {<<"201">>, RespPayload, PermCaches};
                {owner_died, Q} ->
                    %% Presumably our own days are numbered since the
                    %% connection has died. Pretend the queue exists though,
                    %% just so nothing fails.
                    RespPayload = encode_queue(Q, 0, 0),
                    {<<"201">>, RespPayload, PermCaches};
                {absent, Q, Reason} ->
                    absent(Q, Reason);
                {existing, Q} when ?amqqueue_state_is(Q, deleting) ->
                    throw(<<"409">>, "~ts is being deleted",
                          [rabbit_misc:rs(QName)]);
                {existing, _Q} ->
                    %% Must have been created in the meantime. Loop around again.
                    handle_http_req(HttpMethod, PathSegments, Query, ReqPayload,
                                    Vhost, User, ConnPid, PermCaches);
                {error, queue_limit_exceeded, Reason, ReasonArgs} ->
                    throw(<<"403">>,
                          Reason,
                          ReasonArgs);
                {protocol_error, _ErrorType, Reason, ReasonArgs} ->
                    throw(<<"400">>, Reason, ReasonArgs)
            catch exit:#amqp_error{name = precondition_failed,
                                   explanation = Expl} ->
                      throw(<<"409">>, "~ts", [Expl]);
                  exit:#amqp_error{explanation = Expl} ->
                      throw(<<"400">>, "~ts", [Expl])
            end;
        {error, {absent, Q, Reason}} ->
            absent(Q, Reason)
    end;

handle_http_req(<<"PUT">>,
                [<<"exchanges">>, XNameBinQuoted],
                _Query,
                ReqPayload,
                Vhost,
                User = #user{username = Username},
                _ConnPid,
                {PermCache0, TopicPermCache0}) ->
    XNameBin = cow_uri:urldecode(XNameBinQuoted),
    #{type := XTypeBin,
      durable := Durable,
      auto_delete := AutoDelete,
      internal := Internal,
      arguments := XArgs
     } = decode_exchange(ReqPayload),
    XTypeAtom = try rabbit_exchange:check_type(XTypeBin)
                catch exit:#amqp_error{explanation = Explanation} ->
                          throw(<<"400">>, "~ts", [Explanation])
                end,
    XName = exchange_resource(Vhost, XNameBin),
    ok = prohibit_default_exchange(XName),
    PermCache1 = check_resource_access(XName, configure, User, PermCache0),
    {X, PermCache, TopicPermCache} =
        case rabbit_exchange:lookup(XName) of
            {ok, FoundX} ->
                {FoundX, PermCache1, TopicPermCache0};
            {error, not_found} ->
                ok = prohibit_cr_lf(XNameBin),
                ok = require_utf8(XNameBin),
                ok = prohibit_reserved_amq(XName),
                PermCache2 = check_alternate_exchange(XName, XArgs, User, PermCache1),
                TopicPermCache1 = check_alternate_exchange_topic_access(
                                    XName, XArgs, User, TopicPermCache0),
                try rabbit_exchange:declare(
                      XName, XTypeAtom, Durable, AutoDelete,
                      Internal, XArgs, Username) of
                    {ok, DeclaredX} ->
                        {DeclaredX, PermCache2, TopicPermCache1};
                    {error, timeout} ->
                        throw(
                          <<"503">>,
                          "Could not create ~ts because the operation "
                          "timed out",
                          [rabbit_misc:rs(XName)])
                catch exit:#amqp_error{name = precondition_failed,
                                       explanation = DeclareExpl} ->
                          throw(<<"409">>, "~ts", [DeclareExpl]);
                      exit:#amqp_error{explanation = DeclareExpl} ->
                          throw(<<"400">>, "~ts", [DeclareExpl])
                end
        end,
    try rabbit_exchange:assert_equivalence(
          X, XTypeAtom, Durable, AutoDelete, Internal, XArgs) of
        ok ->
            {<<"204">>, null, {PermCache, TopicPermCache}}
    catch exit:#amqp_error{name = precondition_failed,
                           explanation = Expl} ->
              throw(<<"409">>, "~ts", [Expl])
    end;

handle_http_req(<<"DELETE">>,
                [<<"queues">>, QNameBinQuoted, <<"messages">>],
                _Query,
                null,
                Vhost,
                User,
                ConnPid,
                {PermCache0, TopicPermCache}) ->
    QNameBin = cow_uri:urldecode(QNameBinQuoted),
    QName = queue_resource(Vhost, QNameBin),
    PermCache = check_resource_access(QName, read, User, PermCache0),
    try rabbit_amqqueue:with_exclusive_access_or_die(
          QName, ConnPid,
          fun (Q) ->
                  case rabbit_queue_type:purge(Q) of
                      {ok, NumMsgs} ->
                          RespPayload = purge_or_delete_queue_response(NumMsgs),
                          {<<"200">>, RespPayload, {PermCache, TopicPermCache}};
                      {error, not_supported} ->
                          throw(<<"400">>,
                                "purge not supported by ~ts",
                                [rabbit_misc:rs(QName)])
                  end
          end)
    catch exit:#amqp_error{name = not_found, explanation = Explanation} ->
              throw(<<"404">>, "~ts", [Explanation]);
          exit:#amqp_error{explanation = Explanation} ->
              throw(<<"400">>, "~ts", [Explanation])
    end;

handle_http_req(<<"DELETE">>,
                [<<"queues">>, QNameBinQuoted],
                _Query,
                null,
                Vhost,
                User = #user{username = Username},
                ConnPid,
                {PermCache0, TopicPermCache}) ->
    QNameBin = cow_uri:urldecode(QNameBinQuoted),
    QName = queue_resource(Vhost, QNameBin),
    ok = prohibit_cr_lf(QNameBin),
    PermCache = check_resource_access(QName, configure, User, PermCache0),
    try rabbit_amqqueue:delete_with(QName, ConnPid, false, false, Username, true) of
        {ok, NumMsgs} ->
            RespPayload = purge_or_delete_queue_response(NumMsgs),
            {<<"200">>, RespPayload, {PermCache, TopicPermCache}}
    catch exit:#amqp_error{explanation = Explanation} ->
              throw(<<"400">>, "~ts", [Explanation])
    end;

handle_http_req(<<"DELETE">>,
                [<<"exchanges">>, XNameBinQuoted],
                _Query,
                null,
                Vhost,
                User = #user{username = Username},
                _ConnPid,
                {PermCache0, TopicPermCache}) ->
    XNameBin = cow_uri:urldecode(XNameBinQuoted),
    XName = exchange_resource(Vhost, XNameBin),
    ok = prohibit_cr_lf(XNameBin),
    ok = prohibit_default_exchange(XName),
    ok = prohibit_reserved_amq(XName),
    PermCache = check_resource_access(XName, configure, User, PermCache0),
    case rabbit_exchange:ensure_deleted(XName, false, Username) of
        ok ->
            {<<"204">>, null, {PermCache, TopicPermCache}};
        {error, timeout} ->
            throw(
              <<"503">>,
              "failed to delete ~ts due to a timeout",
              [rabbit_misc:rs(XName)])
    end;

handle_http_req(<<"POST">>,
                [<<"bindings">>],
                _Query,
                ReqPayload,
                Vhost,
                User = #user{username = Username},
                ConnPid,
                PermCaches0) ->
    #{source := SrcXNameBin,
      binding_key := BindingKey,
      arguments := Args} = BindingMap = decode_binding(ReqPayload),
    %% Yes, throwing is the intent here.
    ok = require_utf8(BindingKey),
    {DstKind, DstNameBin} = case BindingMap of
                                #{destination_queue := Bin} ->
                                    {queue, Bin};
                                #{destination_exchange := Bin} ->
                                    {exchange, Bin}
                            end,
    SrcXName = exchange_resource(Vhost, SrcXNameBin),
    DstName = rabbit_misc:r(Vhost, DstKind, DstNameBin),
    {PermCache, TopicPermCache1} = binding_checks(
                                     SrcXName, DstName, BindingKey, User, PermCaches0),
    Binding = #binding{source      = SrcXName,
                       destination = DstName,
                       key         = BindingKey,
                       args        = Args},
    TopicPermCache = check_write_permitted_on_new_exchange_binding(
                       Binding, User, TopicPermCache1),
    ok = binding_action(add, Binding, Username, ConnPid),
    {<<"204">>, null, {PermCache, TopicPermCache}};

handle_http_req(<<"DELETE">>,
                [<<"bindings">>, BindingSegment],
                _Query,
                null,
                Vhost,
                User = #user{username = Username},
                ConnPid,
                PermCaches0) ->
    {SrcXNameBin,
     DstKind,
     DstNameBin,
     BindingKey,
     ArgsHash} = decode_binding_path_segment(BindingSegment),
    SrcXName = exchange_resource(Vhost, SrcXNameBin),
    DstName = rabbit_misc:r(Vhost, DstKind, DstNameBin),
    PermCaches = binding_checks(SrcXName, DstName, BindingKey, User, PermCaches0),
    Bindings = rabbit_binding:list_for_source_and_destination(SrcXName, DstName),
    case search_binding(BindingKey, ArgsHash, Bindings) of
        {value, Binding} ->
            ok = binding_action(remove, Binding, Username, ConnPid);
        false ->
            ok
    end,
    {<<"204">>, null, PermCaches};

handle_http_req(<<"GET">>,
                [<<"bindings">>],
                QueryMap = #{<<"src">> := SrcXNameBin,
                             <<"key">> := Key},
                null,
                Vhost,
                User,
                _ConnPid,
                PermCaches0) ->
    {DstKind,
     DstNameBin} = case QueryMap of
                       #{<<"dste">> := DstX} ->
                           {exchange, DstX};
                       #{<<"dstq">> := DstQ} ->
                           {queue, DstQ};
                       _ ->
                           throw(<<"400">>,
                                 "missing 'dste' or 'dstq' in query: ~tP",
                                 [QueryMap, ?FORMAT_DEPTH_LIMIT])
                   end,
    SrcXName = exchange_resource(Vhost, SrcXNameBin),
    DstName = rabbit_misc:r(Vhost, DstKind, DstNameBin),
    PermCaches = binding_checks(SrcXName, DstName, Key, User, PermCaches0),
    Bindings0 = rabbit_binding:list_for_source_and_destination(SrcXName, DstName),
    Bindings = [B || B = #binding{key = K} <- Bindings0, K =:= Key],
    RespPayload = encode_bindings(Bindings),
    {<<"200">>, RespPayload, PermCaches};

handle_http_req(<<"PUT">>,
                [<<"auth">>, <<"tokens">>],
                _Query,
                ReqPayload,
                _Vhost,
                _User,
                ConnPid,
                PermCaches) ->
    {binary, Token} = ReqPayload,
    ok = rabbit_amqp_reader:set_credential(ConnPid, Token),
    {<<"204">>, null, PermCaches}.

decode_queue({map, KVList}) ->
    M = lists:foldl(
          fun({{utf8, <<"durable">>}, V}, Acc)
                when is_boolean(V) ->
                  Acc#{durable => V};
             ({{utf8, <<"exclusive">>}, V}, Acc)
               when is_boolean(V) ->
                  Acc#{exclusive => V};
             ({{utf8, <<"auto_delete">>}, V}, Acc)
               when is_boolean(V) ->
                  Acc#{auto_delete => V};
             ({{utf8, <<"arguments">>}, Args}, Acc) ->
                  Acc#{arguments => args_amqp_to_amqpl(Args)};
             (Prop, _Acc) ->
                  throw(<<"400">>, "bad queue property ~tP", [Prop, ?FORMAT_DEPTH_LIMIT])
          end, #{}, KVList),
    Defaults = #{durable => true,
                 exclusive => false,
                 auto_delete => false,
                 arguments => []},
    maps:merge(Defaults, M).

encode_queue(Q, NumMsgs, NumConsumers) ->
    #resource{name = QNameBin} = amqqueue:get_name(Q),
    Vhost = amqqueue:get_vhost(Q),
    Durable = amqqueue:is_durable(Q),
    AutoDelete = amqqueue:is_auto_delete(Q),
    Exclusive = amqqueue:is_exclusive(Q),
    QType = amqqueue:get_type(Q),
    QArgs091 = amqqueue:get_arguments(Q),
    QArgs = args_amqpl_to_amqp(QArgs091),
    {Leader, Replicas} = queue_topology(Q),
    KVList0 = [
               {{utf8, <<"message_count">>}, {ulong, NumMsgs}},
               {{utf8, <<"consumer_count">>}, {uint, NumConsumers}},
               {{utf8, <<"name">>}, {utf8, QNameBin}},
               {{utf8, <<"vhost">>}, {utf8, Vhost}},
               {{utf8, <<"durable">>}, {boolean, Durable}},
               {{utf8, <<"auto_delete">>}, {boolean, AutoDelete}},
               {{utf8, <<"exclusive">>}, {boolean, Exclusive}},
               {{utf8, <<"type">>},
                {utf8, case rabbit_queue_type:short_alias_of(QType) of
                           undefined ->
                               atom_to_binary(QType);
                           ShortName ->
                               ShortName
                       end}},
               {{utf8, <<"arguments">>}, QArgs},
               {{utf8, <<"replicas">>},
                {array, utf8, [{utf8, atom_to_binary(R)} || R <- Replicas]}
               }
              ],
    KVList = case Leader of
                 none ->
                     KVList0;
                 _ ->
                     [{{utf8, <<"leader">>},
                       {utf8, atom_to_binary(Leader)}
                      } | KVList0]
             end,
    {map, KVList}.

%% The returned Replicas contain both online and offline replicas.
-spec queue_topology(amqqueue:amqqueue()) ->
    {Leader :: node() | none, Replicas :: [node(),...]}.
queue_topology(Q) ->
    Leader = amqqueue:get_leader_node(Q),
    Replicas = rabbit_queue_type:get_nodes(Q),
    {Leader, Replicas}.

decode_exchange({map, KVList}) ->
    M = lists:foldl(
          fun({{utf8, <<"durable">>}, V}, Acc)
                when is_boolean(V) ->
                  Acc#{durable => V};
             ({{utf8, <<"auto_delete">>}, V}, Acc)
               when is_boolean(V) ->
                  Acc#{auto_delete => V};
             ({{utf8, <<"type">>}, {utf8, V}}, Acc) ->
                  Acc#{type => V};
             ({{utf8, <<"internal">>}, V}, Acc)
               when is_boolean(V) ->
                  Acc#{internal => V};
             ({{utf8, <<"arguments">>}, Args}, Acc) ->
                  Acc#{arguments => args_amqp_to_amqpl(Args)};
             (Prop, _Acc) ->
                  throw(<<"400">>, "bad exchange property ~tP", [Prop, ?FORMAT_DEPTH_LIMIT])
          end, #{}, KVList),
    Defaults = #{durable => true,
                 auto_delete => false,
                 type => <<"direct">>,
                 internal => false,
                 arguments => []},
    maps:merge(Defaults, M).

decode_binding({map, KVList}) ->
    lists:foldl(
      fun({{utf8, <<"source">>}, {utf8, V}}, Acc) ->
              Acc#{source => V};
         ({{utf8, <<"destination_queue">>}, {utf8, V}}, Acc) ->
              Acc#{destination_queue => V};
         ({{utf8, <<"destination_exchange">>}, {utf8, V}}, Acc) ->
              Acc#{destination_exchange => V};
         ({{utf8, <<"binding_key">>}, {utf8, V}}, Acc) ->
              Acc#{binding_key => V};
         ({{utf8, <<"arguments">>}, Args}, Acc) ->
              Acc#{arguments => args_amqp_to_amqpl(Args)};
         (Field, _Acc) ->
              throw(<<"400">>, "bad binding field ~tP", [Field, ?FORMAT_DEPTH_LIMIT])
      end, #{}, KVList).

encode_bindings(Bindings) ->
    Bs = lists:map(
           fun(#binding{source = #resource{name = SrcName},
                        key = BindingKey,
                        destination = #resource{kind = DstKind,
                                                name = DstName},
                        args = Args091}) ->
                   DstKindBin = case DstKind of
                                    queue -> <<"queue">>;
                                    exchange -> <<"exchange">>
                                end,
                   Args = args_amqpl_to_amqp(Args091),
                   Location = compose_binding_uri(
                                SrcName, DstKind, DstName, BindingKey, Args091),
                   KVList = [
                             {{utf8, <<"source">>}, {utf8, SrcName}},
                             {{utf8, <<"destination_", DstKindBin/binary>>}, {utf8, DstName}},
                             {{utf8, <<"binding_key">>}, {utf8, BindingKey}},
                             {{utf8, <<"arguments">>}, Args},
                             {{utf8, <<"location">>}, {utf8, Location}}
                            ],
                   {map, KVList}
           end, Bindings),
    {list, Bs}.

args_amqp_to_amqpl({map, KVList}) ->
    lists:map(fun({{T, Key}, TypeVal})
                    when (T =:= utf8 orelse T =:= symbol) ->
                      case mc_amqpl:is_representable(Key, TypeVal) of
                          true ->
                              mc_amqpl:to_091(Key, TypeVal);
                          false ->
                              throw(<<"400">>,
                                    "unsupported argument name or value ~tP",
                                    [{{T, Key}, TypeVal}, ?FORMAT_DEPTH_LIMIT])
                      end;
                 (Arg) ->
                      throw(<<"400">>,
                            "unsupported argument ~tP",
                            [Arg, ?FORMAT_DEPTH_LIMIT])
              end, KVList).

args_amqpl_to_amqp(Args) ->
    {map, [{{utf8, K}, mc_amqpl:from_091(T, V)} || {K, T, V} <- Args]}.

decode_req([], Acc) ->
    Acc;
decode_req([#'v1_0.properties'{} = P | Rem], Acc) ->
    decode_req(Rem, setelement(1, Acc, P));
decode_req([#'v1_0.amqp_value'{content = C} | Rem], Acc) ->
    decode_req(Rem, setelement(2, Acc, C));
decode_req([_IgnoreSection | Rem], Acc) ->
    decode_req(Rem, Acc).

parse_uri(Uri) ->
    case uri_string:normalize(Uri, [return_map]) of
        UriMap = #{path := Path} ->
            [<<>> | Segments] = binary:split(Path, <<"/">>, [global]),
            QueryMap = case maps:find(query, UriMap) of
                           {ok, Query} ->
                               case uri_string:dissect_query(Query) of
                                   QueryList
                                     when is_list(QueryList) ->
                                       maps:from_list(QueryList);
                                   {error, Atom, Term} ->
                                       throw(<<"400">>,
                                             "failed to dissect query '~ts': ~s ~tP",
                                             [truncate_for_error(Query), Atom, Term, ?FORMAT_DEPTH_LIMIT])
                               end;
                           error ->
                               #{}
                       end,
            {Segments, QueryMap};
        {error, Atom, Term} ->
            throw(<<"400">>,
                  "failed to normalize URI '~ts': ~s ~tP",
                  [truncate_for_error(Uri), Atom, Term, ?FORMAT_DEPTH_LIMIT])
    end.

compose_binding_uri(Src, DstKind, Dst, Key, Args) ->
    SrcQ = uri_string:quote(Src),
    DstQ = uri_string:quote(Dst),
    KeyQ = uri_string:quote(Key),
    ArgsHash = args_hash(Args),
    DstChar = destination_kind_to_char(DstKind),
    <<"/bindings/src=", SrcQ/binary,
      ";dst", DstChar, $=, DstQ/binary,
      ";key=", KeyQ/binary,
      ";args=", ArgsHash/binary>>.

decode_binding_path_segment(Segment) ->
    PersistentTermKey = mp_binding_uri_path_segment,
    MP = try persistent_term:get(PersistentTermKey)
         catch error:badarg ->
                   %% This regex matches for example binding:
                   %% src=e1;dstq=q2;key=my-key;args=
                   %% Source, destination, and binding key values must be percent encoded.
                   %% Binding args use the URL safe Base 64 Alphabet:
                   %% https://datatracker.ietf.org/doc/html/rfc4648#section-5
                   {ok, MP0} = re:compile(
                                 <<"^src=([0-9A-Za-z\-.\_\~%]+);dst([eq])=([0-9A-Za-z\-.\_\~%]+);",
                                   "key=([0-9A-Za-z\-.\_\~%]*);args=([0-9A-Za-z\-\_]*)$">>),
                   ok = persistent_term:put(PersistentTermKey, MP0),
                   MP0
         end,
    case re:run(Segment, MP, [{capture, all_but_first, binary}]) of
        {match, [SrcQ, <<DstKindChar>>, DstQ, KeyQ, ArgsHash]} ->
            Src = cow_uri:urldecode(SrcQ),
            Dst = cow_uri:urldecode(DstQ),
            Key = cow_uri:urldecode(KeyQ),
            DstKind = destination_char_to_kind(DstKindChar),
            {Src, DstKind, Dst, Key, ArgsHash};
        nomatch ->
            throw(<<"400">>, "bad binding path segment '~s'",
                  [truncate_for_error(Segment)])
    end.

destination_kind_to_char(exchange) -> $e;
destination_kind_to_char(queue) -> $q.

destination_char_to_kind($e) -> exchange;
destination_char_to_kind($q) -> queue.

search_binding(BindingKey, ArgsHash, Bindings) ->
    lists:search(fun(#binding{key = Key,
                              args = Args})
                       when Key =:= BindingKey ->
                         args_hash(Args) =:= ArgsHash;
                    (_) ->
                         false
                 end, Bindings).

-spec args_hash(rabbit_framing:amqp_table()) -> binary().
args_hash([]) ->
    <<>>;
args_hash(Args)
  when is_list(Args) ->
    %% Args is already sorted.
    Bin = <<(erlang:phash2(Args, 1 bsl 32)):32>>,
    base64:encode(Bin, #{mode => urlsafe,
                         padding => false}).

-spec binding_checks(rabbit_types:exchange_name(),
                     rabbit_types:r(exchange | queue),
                     rabbit_types:binding_key(),
                     rabbit_types:user(),
                     permission_caches()) ->
    permission_caches().
binding_checks(SrcXName, DstName, BindingKey, User, {PermCache0, TopicPermCache0}) ->
    lists:foreach(fun(#resource{name = NameBin} = Name) ->
                          ok = prohibit_default_exchange(Name),
                          ok = prohibit_cr_lf(NameBin)
                  end, [SrcXName, DstName]),
    PermCache1 = check_resource_access(DstName, write, User, PermCache0),
    PermCache = check_resource_access(SrcXName, read, User, PermCache1),
    TopicPermCache = case rabbit_exchange:lookup(SrcXName) of
                         {ok, SrcX} ->
                             check_read_permitted_on_topic(
                               SrcX, User, BindingKey, TopicPermCache0);
                         {error, not_found} ->
                             TopicPermCache0
                     end,
    {PermCache, TopicPermCache}.

binding_action(Action, Binding, Username, ConnPid) ->
    try rabbit_channel:binding_action(Action, Binding, Username, ConnPid)
    catch exit:#amqp_error{explanation = Explanation} ->
              throw(<<"400">>, "~ts", [Explanation])
    end.

purge_or_delete_queue_response(NumMsgs) ->
    {map, [{{utf8, <<"message_count">>}, {ulong, NumMsgs}}]}.

prohibit_cr_lf(NameBin) ->
    case binary:match(NameBin, [<<"\n">>, <<"\r">>]) of
        nomatch ->
            ok;
        _Found ->
            throw(<<"400">>,
                  <<"Bad name '~ts': line feed and carriage return characters not allowed">>,
                  [NameBin])
    end.

require_utf8(NameBin) ->
    case rabbit_binary_parser:validate_utf8(NameBin) of
        ok ->
            ok;
        error ->
            throw(<<"400">>, <<"Bad name: not valid UTF-8">>, [])
    end.

prohibit_default_exchange(#resource{kind = exchange,
                                    name = <<"">>}) ->
    throw(<<"403">>, <<"operation not permitted on the default exchange">>, []);
prohibit_default_exchange(_) ->
    ok.

check_resource_any_access(Resource, User, Cache) ->
    IsCached = lists:any(fun({R, _Permission}) when R =:= Resource ->
                                 true;
                            (_) ->
                                 false
                         end, Cache),
    case IsCached of
        true ->
            Cache;
        false ->
            Perms = [read, write, configure],
            try_resource_access(Resource, Perms, User, Cache)
    end.

try_resource_access(Resource, [Perm], User, Cache) ->
    check_resource_access(Resource, Perm, User, Cache);
try_resource_access(Resource, [Perm | Rest], User, Cache) ->
    try check_resource_access(Resource, Perm, User, Cache)
    catch exit:#'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS} ->
              try_resource_access(Resource, Rest, User, Cache)
    end.

-spec prohibit_reserved_amq(rabbit_types:r(exchange | queue)) -> ok.
prohibit_reserved_amq(Res = #resource{name = <<"amq.", _/binary>>}) ->
    throw(<<"403">>,
          "~ts starts with reserved prefix 'amq.'",
          [rabbit_misc:rs(Res)]);
prohibit_reserved_amq(#resource{}) ->
    ok.

check_dead_letter_exchange(QName, QArgs, User, PermCache) ->
    check_routing_arg(QName, QArgs, ?DEAD_LETTER_EXCHANGE_KEY, User, PermCache).

check_dead_letter_routing_key(#resource{virtual_host = Vhost}, QArgs, User, TopicPermCache) ->
    case rabbit_misc:r_arg(Vhost, exchange, QArgs, ?DEAD_LETTER_EXCHANGE_KEY) of
        #resource{} = DLX ->
            RoutingKeys = case rabbit_misc:table_lookup(QArgs, ?DEAD_LETTER_ROUTING_KEY_KEY) of
                              {longstr, RK} -> [RK];
                              _ -> ?ANY_ROUTING_KEY_PROBES
                          end,
            check_write_permitted_on_routing_keys(DLX, RoutingKeys, User, TopicPermCache);
        _ ->
            TopicPermCache
    end.

check_alternate_exchange_topic_access(#resource{virtual_host = Vhost}, XArgs, User, TopicPermCache) ->
    case rabbit_misc:r_arg(Vhost, exchange, XArgs, ?ALTERNATE_EXCHANGE_KEY) of
        #resource{} = AE ->
            check_write_permitted_on_routing_keys(AE, ?ANY_ROUTING_KEY_PROBES, User, TopicPermCache);
        _ ->
            TopicPermCache
    end.

check_write_permitted_on_new_exchange_binding(
  #binding{destination = #resource{kind = exchange} = XName} = Binding, User, TopicPermCache) ->
    case rabbit_exchange:lookup(XName) of
        {ok, #exchange{type = topic} = X} ->
            case rabbit_binding:exists(Binding) of
                true -> TopicPermCache;
                _ -> check_write_permitted_on_topics(X, User, ?ANY_ROUTING_KEY_PROBES, TopicPermCache)
            end;
        _ ->
            TopicPermCache
    end;
check_write_permitted_on_new_exchange_binding(_, _, TopicPermCache) ->
    TopicPermCache.

check_write_permitted_on_routing_keys(XName, RoutingKeys, User, TopicPermCache) ->
    case rabbit_exchange:lookup(XName) of
        {ok, X} ->
            check_write_permitted_on_topics(X, User, RoutingKeys, TopicPermCache);
        {error, not_found} ->
            TopicPermCache
    end.

check_alternate_exchange(XName, XArgs, User, PermCache) ->
    check_routing_arg(XName, XArgs, ?ALTERNATE_EXCHANGE_KEY, User, PermCache).

%% Read on the source and write on the target.
check_routing_arg(Source = #resource{virtual_host = Vhost}, Args, ArgKey, User, PermCache0) ->
    case rabbit_misc:r_arg(Vhost, exchange, Args, ArgKey) of
        undefined ->
            PermCache0;
        {error, {invalid_type, Type}} ->
            throw(<<"400">>,
                  "invalid type '~ts' for arg '~s'",
                  [Type, ArgKey]);
        TargetX ->
            PermCache = check_resource_access(Source, read, User, PermCache0),
            check_resource_access(TargetX, write, User, PermCache)
    end.

-spec absent(amqqueue:amqqueue(),
             rabbit_amqqueue:absent_reason()) ->
    no_return().
absent(Queue, Reason) ->
    Explanation = try rabbit_amqqueue:absent(Queue, Reason)
                  catch exit:#amqp_error{explanation = E} -> E
                  end,
    throw(<<"400">>, "~ts", [Explanation]).

-spec throw(binary(), io:format(), [term()]) -> no_return().
throw(StatusCode, Format, Data) ->
    Reason0 = lists:flatten(io_lib:format(Format, Data)),
    Reason = unicode:characters_to_binary(Reason0),
    throw({?MODULE, StatusCode, Reason}).

truncate_for_error(Bin) when byte_size(Bin) > 200 ->
    <<(binary:part(Bin, 0, 200))/binary, "...">>;
truncate_for_error(Bin) ->
    Bin.
