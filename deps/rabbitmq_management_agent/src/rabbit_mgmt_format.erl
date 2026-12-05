%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_format).

-export([format/2, ip/1, ipb/1, amqp_table/1, tuple/1]).
-export([parameter/1, now_to_str/0, now_to_str/1, strip_pids/1]).
-export([protocol/1, resource/1, queue/1, queue/2, queue_state/1, queue_info/1]).
-export([exchange/1, user/1, internal_user/1, binding/1, url/2, internal_owner/1]).
-export([pack_binding_props/2, tokenise/1]).
-export([to_amqp_table/1, listener/1, web_context/1, properties/1, basic_properties/1]).
-export([record/2, to_basic_properties/1, copy_binaries/1]).
-export([addr/1, port/1]).
-export([prepare_for_encoding/1]).
-export([print/2, print/1]).

-export([format_queue_stats/1, format_queue_basic_stats/1,
         format_channel_stats/1,
         format_consumer_arguments/1,
         format_connection_created/1,
         format_accept_content/1, format_args/1]).

-export([strip_queue_pids/1]).

-export([clean_consumer_details/1, clean_channel_details/1, clean_connection_details/1,
         clean_owner_pid_details/1]).

-export([args_hash/1]).

-import(rabbit_misc, [pget/2, pget/3, pset/3]).
-import(rabbit_data_coercion, [to_binary/1]).

-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbit_common/include/rabbit_framing.hrl").
-include_lib("rabbit/include/amqqueue.hrl").

%%--------------------------------------------------------------------

format(Stats, {[], _}) ->
    [Stat || {_Name, Value} = Stat <- Stats, Value =/= unknown];
format(Stats, {Fs, true}) ->
    [Fs(Stat) || {_Name, Value} = Stat <- Stats, Value =/= unknown];
format(Stats, {Fs, false}) ->
    lists:concat([Fs(Stat) || {_Name, Value} = Stat <- Stats,
                              Value =/= unknown]).

format_queue_stats({reductions, _}) ->
    [];
format_queue_stats({exclusive_consumer_pid, _}) ->
    [];
format_queue_stats({single_active_consumer_pid, _}) ->
    [];
format_queue_stats({leader, Leader}) ->
    [{node, Leader}];
format_queue_stats({effective_policy_definition, []}) ->
    [{effective_policy_definition, #{}}];
format_queue_stats({backing_queue_status, Value}) ->
    case proplists:get_value(version, Value, undefined) of
        undefined -> [];
        Version   -> [{storage_version, Version}]
    end;
format_queue_stats({idle_since, Value}) ->
    [{idle_since, now_to_str(Value)}];
format_queue_stats({state, Value}) ->
    queue_state(Value);
format_queue_stats({disk_reads, _}) ->
    [];
format_queue_stats({disk_writes, _}) ->
    [];
format_queue_stats({members, Value}) ->
    [{members, lists:sort(Value)}];
format_queue_stats({online, Value}) ->
    [{online, lists:sort(Value)}];
format_queue_stats({open_files, Value}) ->
    [{open_files, lists:sort(Value)}];
format_queue_stats({message_rates, Snapshot}) ->
    [{message_rates, rabbit_msg_rates:format(Snapshot)}];
format_queue_stats(Stat) ->
    [Stat].

format_queue_basic_stats({_, ''}) ->
    [];
format_queue_basic_stats({reductions, _}) ->
    [];
format_queue_basic_stats({exclusive_consumer_pid, _}) ->
    [];
format_queue_basic_stats({single_active_consumer_pid, _}) ->
    [];
format_queue_basic_stats({slave_pids, Pids}) ->
    [{slave_nodes, [node(Pid) || Pid <- Pids]}];
format_queue_basic_stats({leader, Leader}) ->
    [{node, Leader}];
format_queue_basic_stats({effective_policy_definition, []}) ->
    [{effective_policy_definition, #{}}];
format_queue_basic_stats({synchronised_slave_pids, Pids}) ->
    [{synchronised_slave_nodes, [node(Pid) || Pid <- Pids]}];
format_queue_basic_stats({backing_queue_status, Value}) ->
    case proplists:get_value(version, Value, undefined) of
        undefined -> [];
        Version   -> [{storage_version, Version}]
    end;
format_queue_basic_stats({garbage_collection, _}) ->
    [];
format_queue_basic_stats({idle_since, _Value}) ->
    [];
format_queue_basic_stats({state, Value}) ->
    queue_state(Value);
format_queue_basic_stats({disk_reads, _}) ->
    [];
format_queue_basic_stats({disk_writes, _}) ->
    [];
format_queue_basic_stats({members, Value}) ->
    [{members, lists:sort(Value)}];
format_queue_basic_stats({online, Value}) ->
    [{online, lists:sort(Value)}];
format_queue_basic_stats({open_files, Value}) ->
    [{open_files, lists:sort(Value)}];
format_queue_basic_stats({message_rates, Snapshot}) ->
    [{message_rates, rabbit_msg_rates:format(Snapshot)}];
format_queue_basic_stats(Stat) ->
    [Stat].

format_channel_stats([{idle_since, Value} | Rest]) ->
    [{idle_since, now_to_str(Value)} | Rest];
format_channel_stats(Stats) ->
    Stats.

%% Conerts an HTTP API request payload value
%% to AMQP 0-9-1 arguments table
format_args({arguments, []}) ->
    {arguments, []};
format_args({arguments, Value}) ->
    {arguments, to_amqp_table(Value)};
format_args(Stat) ->
    Stat.

format_connection_created({host, Value}) ->
    {host, addr(Value)};
format_connection_created({peer_host, Value}) ->
    {peer_host, addr(Value)};
format_connection_created({peer_addr, Value}) ->
    {peer_addr, addr(Value)};
format_connection_created({port, Value}) ->
    {port, port(Value)};
format_connection_created({peer_port, Value}) ->
    {peer_port, port(Value)};
format_connection_created({protocol, Value}) ->
    {protocol, protocol(Value)};
format_connection_created({client_properties, Value}) ->
    {client_properties, amqp_table(Value)};
format_connection_created(Stat) ->
    Stat.

format_exchange_and_queue({policy, Value}) ->
    policy(Value);
format_exchange_and_queue({arguments, Value}) ->
    [{arguments, amqp_table(Value)}];
format_exchange_and_queue({name, Value}) ->
    resource(Value);
format_exchange_and_queue(Stat) ->
    [Stat].

format_binding({source, Value}) ->
    resource(source, Value);
format_binding({arguments, Value}) ->
    [{arguments, amqp_table(Value)}];
format_binding(Stat) ->
    [Stat].

format_basic_properties({headers, Value}) ->
    {headers, amqp_table(Value)};
format_basic_properties(Stat) ->
    Stat.

format_accept_content({durable, Value}) ->
    {durable, parse_bool(Value)};
format_accept_content({auto_delete, Value}) ->
    {auto_delete, parse_bool(Value)};
format_accept_content({internal, Value}) ->
    {internal, parse_bool(Value)};
format_accept_content(Stat) ->
    Stat.

print(Fmt, Val) when is_list(Val) ->
    list_to_binary(lists:flatten(io_lib:format(Fmt, Val)));
print(Fmt, Val) ->
    print(Fmt, [Val]).

print(Val) when is_list(Val) ->
    list_to_binary(lists:flatten(Val));
print(Val) ->
    Val.

%% TODO - can we remove all these "unknown" cases? Coverage never hits them.

ip(unknown) -> unknown;
ip(IP)      -> rabbit_data_coercion:to_utf8_binary(rabbit_misc:ntoa(IP)).

ipb(unknown) -> unknown;
ipb(IP)      -> iolist_to_binary(rabbit_misc:ntoab(IP)).

addr(S)    when is_list(S); is_atom(S); is_binary(S) -> print("~ts", S);
addr(Addr) when is_tuple(Addr)                       -> ip(Addr).

port(Port) when is_number(Port) -> Port;
port(Port)                      -> print("~w", Port).

properties(unknown) -> unknown;
properties(Table)   -> maps:from_list([{Name, tuple(Value)} ||
                                          {Name, Value} <- Table]).

amqp_table(Value)   -> rabbit_misc:amqp_table(Value).

parameter(P) -> pset(value, pget(value, P), P).

tuple(unknown)                    -> unknown;
tuple(Tuple) when is_tuple(Tuple) -> [tuple(E) || E <- tuple_to_list(Tuple)];
tuple(Term)                       -> Term.

protocol(unknown) ->
    unknown;
protocol(Version = {_Major, _Minor, _Revision}) ->
    protocol({'AMQP', Version});
protocol(Version = {1, 0}) ->
    protocol({'AMQP', Version});
protocol({Family, Version}) ->
    print("~ts ~ts", [Family, protocol_version(Version)]);
protocol(Protocol) when is_binary(Protocol) ->
    print("~ts", [Protocol]).

protocol_version(Arbitrary)
  when is_list(Arbitrary)                  -> Arbitrary;
protocol_version({Major, Minor})           -> io_lib:format("~B-~B", [Major, Minor]);
protocol_version({Major, Minor, 0})        -> protocol_version({Major, Minor});
protocol_version({Major, Minor, Revision}) -> io_lib:format("~B-~B-~B",
                                                    [Major, Minor, Revision]).
% Note:
% Uses the same format as the OTP logger:
% https://github.com/erlang/otp/blob/82e74303e715c7c64c1998bf034b12a48ce814b1/lib/kernel/src/logger_formatter.erl#L306-L311
now_to_str() ->
    Str = calendar:system_time_to_rfc3339(os:system_time(millisecond), [{unit, millisecond}]),
    rabbit_data_coercion:to_binary(Str).

now_to_str(MilliSeconds) when is_integer(MilliSeconds) ->
    Str = calendar:system_time_to_rfc3339(MilliSeconds, [{unit, millisecond}]),
    rabbit_data_coercion:to_binary(Str);
now_to_str(NonInteger) ->
    rabbit_data_coercion:to_binary(NonInteger).

resource(unknown) -> unknown;
resource(Res)     -> resource(name, Res).

resource(_, unknown) ->
    unknown;
resource(NameAs, #resource{name = Name, virtual_host = VHost}) ->
    [{NameAs, Name}, {vhost, VHost}].

policy('')     -> [];
policy(Policy) -> [{policy, Policy}].

internal_user(User) ->
    [{name,              internal_user:get_username(User)},
     {hashing_algorithm, rabbit_auth_backend_internal:hashing_module_for_user(
                             User)},
     {has_password,      byte_size(internal_user:get_password_hash(User)) > 0},
     {tags,              tags_as_binaries(internal_user:get_tags(User))},
     {limits,            internal_user:get_limits(User)}].

user(User) ->
    [{name, User#user.username},
     {tags, tags_as_binaries(User#user.tags)},
     {is_internal_user, lists:any(fun({Module,_}) -> Module == rabbit_auth_backend_internal  end,
                                    User#user.authz_backends)}].

tags_as_binaries(Tags) ->
    [to_binary(T) || T <- Tags].


listener(#listener{node = Node, protocol = Protocol,
                   ip_address = IPAddress, port = Port, opts=Opts}) ->
    [{node, Node},
     {protocol, Protocol},
     {ip_address, ip(IPAddress)},
     {port, Port},
     {socket_opts, format_socket_opts(Opts)},
     {tls, has_tls_enabled(Protocol, Opts)}
    ].

web_context(Props0) ->
    SslOpts0 = pget(ssl_opts, Props0, []),

    % Note: cacerts is pre-formatted by cowboy, and is a very large binary
    % at this point. This fixes up the output to not show the contents of
    % the CA certs
    SslOpts1 = lists:keyreplace(cacerts, 1, SslOpts0, {cacerts, truncated}),

    Props1 = proplists:delete(ssl_opts, Props0),
    [{ssl_opts, format_socket_opts(SslOpts1)} | Props1].

has_tls_enabled('clustering/ssl', _Opts) ->
    true;
has_tls_enabled(clustering, _Opts) ->
    false;
has_tls_enabled(_Protocol, Opts) ->
    S = proplists:get_value(socket_opts, Opts, Opts),
    (proplists:get_value(ssl_opts, S, undefined) =/= undefined) orelse
    (proplists:get_value(cacertfile, S, undefined) =/= undefined) orelse
    (proplists:get_value(certfile, S, undefined) =/= undefined) orelse
    (proplists:get_value(keyfile, S, undefined) =/= undefined).

format_socket_opts(Opts) ->
    format_socket_opts(Opts, []).

format_socket_opts([], Acc) ->
    lists:reverse(Acc);
%% for HTTP API listeners this will be included into
%% socket_opts
format_socket_opts([{ssl_opts, Value} | Tail], Acc) ->
    format_socket_opts(Tail, [{ssl_opts, format_socket_opts(Value)} | Acc]);
%% exclude options that have values that are nested
%% data structures or may include functions. They are fairly
%% obscure and not worth reporting via HTTP API.
format_socket_opts([{customize_hostname_check, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([{crl_cache, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([{partial_chain, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([{user_lookup_fun, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([{sni_fun, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
%% https://www.erlang.org/doc/apps/ssl/ssl.html#t:server_option_cert/0
format_socket_opts([{cacerts, Cacerts} | Tail], Acc) when is_list(Cacerts) ->
    CacertsMsg = rabbit_data_coercion:to_utf8_binary(
        io_lib:format("(~b cacerts entries)", [length(Cacerts)])),
    format_socket_opts(Tail, [{cacerts, CacertsMsg} | Acc]);
%% https://www.erlang.org/doc/apps/ssl/ssl.html#t:common_option_cert/0
%% https://www.erlang.org/doc/apps/ssl/ssl.html#t:cert_key_conf/0
format_socket_opts([{certs_keys, CertsKeys} | Tail], Acc) when is_list(CertsKeys) ->
    CertsKeysMsg = rabbit_data_coercion:to_utf8_binary(
        io_lib:format("(~b certs_keys entries)", [length(CertsKeys)])),
    format_socket_opts(Tail, [{certs_keys, CertsKeysMsg} | Acc]);
%% hide sensitive information
format_socket_opts([{cert, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, [{cert, '...'} | Acc]);
format_socket_opts([{key, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, [{key, '...'} | Acc]);
format_socket_opts([{password, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, [{password, '...'} | Acc]);
format_socket_opts([{stateless_tickets_seed, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, [{stateless_tickets_seed, '...'} | Acc]);
%% we do not report SNI host details in the UI,
%% so skip this option and avoid some recursive formatting
%% complexity
format_socket_opts([{sni_hosts, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([{reuse_session, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
%% we do not want to report configured cipher suites, even
%% though formatting them is straightforward
format_socket_opts([{ciphers, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
%% single atom options, e.g. `binary`
format_socket_opts([Head | Tail], Acc) when is_atom(Head) ->
    format_socket_opts(Tail, [{Head, true} | Acc]);
%% verify_fun value is a tuple that includes a function
format_socket_opts([{verify_fun, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
%% match_fun value is a tuple that includes a function
format_socket_opts([{match_fun, _Value} | Tail], Acc) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([Head = {Name, Value} | Tail], Acc) when is_list(Value) ->
    case io_lib:printable_unicode_list(Value) of
        true -> format_socket_opts(Tail, [{Name, unicode:characters_to_binary(Value)} | Acc]);
        false -> format_socket_opts(Tail, [Head | Acc])
    end;
format_socket_opts([{Name, Value} | Tail], Acc) when is_tuple(Value) ->
    format_socket_opts(Tail, [{Name, tuple_to_list(Value)} | Acc]);
%% exclude functions from JSON encoding
format_socket_opts([_Head = {_Name, Value} | Tail], Acc) when is_function(Value) ->
    format_socket_opts(Tail, Acc);
format_socket_opts([Head | Tail], Acc) ->
    format_socket_opts(Tail, [Head | Acc]).

pack_binding_props(<<"">>, []) ->
    <<"~">>;
pack_binding_props(Key, []) ->
    list_to_binary(quote_binding(Key));
pack_binding_props(Key, Args) ->
    ArgsEnc = args_hash(Args),
    list_to_binary(quote_binding(Key) ++ "~" ++ quote_binding(ArgsEnc)).

quote_binding(Name) ->
    re:replace(rabbit_http_util:quote_plus(Name), "~", "%7E", [global]).

%% Unfortunately string:tokens("foo~~bar", "~"). -> ["foo","bar"], we lose
%% the fact that there's a double ~.
tokenise("") ->
    [];
tokenise(Str) ->
    Count = string:cspan(Str, "~"),
    case length(Str) of
        Count -> [Str];
        _     -> [string:sub_string(Str, 1, Count) |
                  tokenise(string:sub_string(Str, Count + 2))]
    end.

to_amqp_table(V) when is_map(V); is_list(V) ->
    rabbit_misc:to_amqp_table(copy_binaries(V));
to_amqp_table(_) ->
    err(not_table, arguments).

%% Decoded JSON strings are sub-binaries that keep the whole request body alive.
copy_binaries(B) when is_binary(B) ->
    binary:copy(B);
copy_binaries(M) when is_map(M) ->
    maps:fold(fun(K, V, Acc) -> Acc#{copy_binaries(K) => copy_binaries(V)} end, #{}, M);
copy_binaries(L) when is_list(L) ->
    [copy_binaries(E) || E <- L];
copy_binaries(T) ->
    T.

url(Fmt, Vals) ->
    print(Fmt, [rabbit_http_util:quote_plus(V) || V <- Vals]).

exchange(X) ->
    format(X, {fun format_exchange_and_queue/1, false}).

%% We get queues using rabbit_amqqueue:list/1 rather than :info_all/1 since
%% the latter wakes up each queue. Therefore we have a record rather than a
%% proplist to deal with.
queue(Q) ->
    queue(Q, #{}).

queue(Q, Ctx) when ?is_amqqueue(Q) ->
    #resource{name = Name, virtual_host = VHost} = amqqueue:get_name(Q),
    Durable = amqqueue:is_durable(Q),
    AutoDelete = amqqueue:is_auto_delete(Q),
    ExclusiveOwner = amqqueue:get_exclusive_owner(Q),
    Arguments = amqqueue:get_arguments(Q),
    Pid = amqqueue:get_pid(Q),
    [{name, Name},
     {vhost, VHost},
     {durable, Durable},
     {auto_delete, AutoDelete},
     {exclusive, is_pid(ExclusiveOwner)},
     {owner_pid, ExclusiveOwner},
     {arguments, amqp_table(Arguments)},
     {pid, Pid},
     {internal, amqqueue:is_internal(Q)},
     {internal_owner, internal_owner(amqqueue:internal_owner(Q))}
     %% type specific stuff like, state, type, members etc is returned here
     | rabbit_queue_type:format(Q, Ctx)].

internal_owner(undefined) ->
    false;
internal_owner(#resource{} = Owner) ->
    [{name, Owner#resource.name},
     {kind, Owner#resource.kind},
     {vhost, Owner#resource.virtual_host}].

queue_info(List) ->
    format(List, {fun format_exchange_and_queue/1, false}).

queue_state({syncing, Msgs}) -> [{state,         syncing},
                                 {sync_messages, Msgs}];
queue_state({terminated_by, Name}) ->
                                [{state, terminated},
                                 {terminated_by, Name}];
queue_state(Status)          -> [{state,         Status}].

%% We get bindings using rabbit_binding:list_*/1 rather than :info_all/1 since
%% there are no per-exchange / queue / etc variants for the latter. Therefore
%% we have a record rather than a proplist to deal with.
binding(#binding{source      = S,
                 key         = Key,
                 destination = D,
                 args        = Args}) ->
    format(
      [{source,           S},
       {destination,      D#resource.name},
       {destination_type, D#resource.kind},
       {routing_key,      Key},
       {arguments,        Args},
       {properties_key, pack_binding_props(Key, Args)}],
      {fun format_binding/1, false}).

basic_properties(Props = #'P_basic'{}) ->
    Res = record(Props, record_info(fields, 'P_basic')),
    format(Res, {fun format_basic_properties/1, true}).

record(Record, Fields) ->
    {Res, _Ix} = lists:foldl(fun (K, {L, Ix}) ->
                                     {case element(Ix, Record) of
                                          undefined -> L;
                                          V         -> [{K, V}|L]
                                      end, Ix + 1}
                             end, {[], 2}, Fields),
    Res.

to_basic_properties(Props) when not is_map(Props) ->
    err(not_object, properties);
to_basic_properties(Props) ->
    E = fun err/2,
    Fmt = fun (headers,       H) when is_map(H); H =:= [] -> to_amqp_table(H);
              (headers,       _H)                         -> E(not_table, headers);
              (delivery_mode, V) when is_integer(V)       -> V;
              (delivery_mode, _V)                         -> E(not_int,delivery_mode);
              (priority,      V) when is_integer(V)       -> V;
              (priority,      _V)                         -> E(not_int, priority);
              (timestamp,     V) when is_integer(V)       -> V;
              (timestamp,     _V)                         -> E(not_int, timestamp);
              (K,             V) when byte_size(V) > 255  -> E(string_too_long, K);
              (_,             V) when is_binary(V)        -> V;
              (K,             _V)                         -> E(not_string, K)
          end,
    {Res, _Ix} = lists:foldl(
                   fun (K, {P, Ix}) ->
                           {case maps:get(a2b(K), Props, undefined) of
                                undefined -> P;
                                V         -> setelement(Ix, P, Fmt(K, V))
                            end, Ix + 1}
                   end, {#'P_basic'{}, 2},
                   record_info(fields, 'P_basic')),
    try rabbit_framing_amqp_0_9_1:encode_properties(Res) of
        _ -> Res
    catch
        exit:content_properties_shortstr_overflow -> err(string_too_long, headers)
    end.

-spec err(term(), term()) -> no_return().
err(A, B) ->
    throw({error, {A, B}}).

a2b(A) ->
    list_to_binary(atom_to_list(A)).

strip_queue_pids(Item) ->
    strip_queue_pids(Item, []).

strip_queue_pids([{_, unknown} | T], Acc) ->
    strip_queue_pids(T, Acc);
strip_queue_pids([{pid, Pid} | T], Acc0) when is_pid(Pid) ->
    Acc = case proplists:is_defined(node, Acc0) of
              false -> [{node, node(Pid)} | Acc0];
              true  -> Acc0
          end,
    strip_queue_pids(T, Acc);
strip_queue_pids([{pid, _} | T], Acc) ->
    strip_queue_pids(T, Acc);
strip_queue_pids([{owner_pid, _} | T], Acc) ->
    strip_queue_pids(T, Acc);
strip_queue_pids([Any | T], Acc) ->
    strip_queue_pids(T, [Any | Acc]);
strip_queue_pids([], Acc) ->
    Acc.

%% Items can be connections, channels, consumers or queues, hence remove takes
%% various items.
strip_pids(Item = [T | _]) when is_tuple(T) ->
    lists:usort(strip_pids(Item, []));

strip_pids(Items) -> [lists:usort(strip_pids(I)) || I <- Items].

strip_pids([{_, unknown} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{pid, Pid} | T], Acc) when is_pid(Pid) ->
    strip_pids(T, [{node, node(Pid)} | Acc]);
strip_pids([{pid, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{connection, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{owner_pid, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{channel, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{channel_pid, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{exclusive_consumer_pid, _} | T], Acc) ->
    strip_pids(T, Acc);
strip_pids([{K, [P|_] = Nested} | T], Acc) when is_tuple(P) -> % recurse
    strip_pids(T, [{K, strip_pids(Nested)} | Acc]);
strip_pids([{K, [L|_] = Nested} | T], Acc) when is_list(L) -> % recurse
    strip_pids(T, [{K, strip_pids(Nested)} | Acc]);
strip_pids([Any | T], Acc) ->
    strip_pids(T, [Any | Acc]);
strip_pids([], Acc) ->
    Acc.

%% Format for JSON replies. Transforms '' into null and deduplicates keys.
prepare_for_encoding(Items) when is_list(Items) ->
    dedup_keys([format_null_item(Pair) || Pair <- Items]);
prepare_for_encoding(Item) ->
    format_null_item(Item).

format_null_item({Key, ''}) ->
    {Key, null};
format_null_item({Key, Value}) when is_list(Value) ->
    {Key, prepare_for_encoding(Value)};
format_null_item({Key, Value}) ->
    {Key, Value};
format_null_item([{_K, _V} | _T] = L) ->
    prepare_for_encoding(L);
format_null_item(Value) ->
    Value.

%% Keep only the first occurrence of each key in a proplist.
dedup_keys(Items) ->
    dedup_keys(Items, sets:new([{version, 2}]), []).

dedup_keys([], _Seen, Acc) ->
    lists:reverse(Acc);
dedup_keys([{Key, _} = Item | Rest], Seen, Acc) ->
    case sets:is_element(Key, Seen) of
        true ->
            dedup_keys(Rest, Seen, Acc);
        false ->
            dedup_keys(Rest, sets:add_element(Key, Seen), [Item | Acc])
    end;
dedup_keys([Item | Rest], Seen, Acc) ->
    dedup_keys(Rest, Seen, [Item | Acc]).

-spec clean_consumer_details(proplists:proplist()) -> proplists:proplist().
clean_consumer_details(Obj) ->
     case pget(consumer_details, Obj) of
         undefined -> Obj;
         Cds ->
             Cons = [format_consumer_arguments(clean_channel_details(Con)) || Con <- Cds],
             pset(consumer_details, Cons, Obj)
     end.

-spec clean_channel_details(proplists:proplist()) -> proplists:proplist().
clean_channel_details(Obj) ->
    Obj0 = lists:keydelete(channel_pid, 1, Obj),
    case pget(channel_details, Obj0) of
         undefined -> Obj0;
         Chd ->
             pset(channel_details,
                  format_channel_details(lists:keydelete(pid, 1, Chd)),
                  Obj0)
     end.

format_channel_details([]) -> #{};
format_channel_details(Any) -> Any.

-spec clean_connection_details(proplists:proplist()) -> proplists:proplist().
clean_connection_details(Obj) ->
    case pget(connection_details, Obj) of
        undefined -> Obj;
        Cnd ->
            pset(connection_details, format_connection_details(Cnd), Obj)
    end.

format_connection_details([]) -> #{};
format_connection_details(Any) -> Any.

-spec clean_owner_pid_details(proplists:proplist()) -> proplists:proplist().
clean_owner_pid_details(Obj) ->
    case pget(owner_pid_details, Obj) of
        undefined -> Obj;
        Opd ->
            pset(owner_pid_details, format_owner_pid_details(Opd), Obj)
    end.

format_owner_pid_details([]) -> #{};
format_owner_pid_details(Any) -> Any.

-spec format_consumer_arguments(proplists:proplist()) -> proplists:proplist().
format_consumer_arguments(Obj) ->
    %% Make sure arguments is a map and not an empty list
    Obj1 = case pget(arguments, Obj) of
        undefined -> Obj;
        #{}       -> Obj;
        []        -> pset(arguments, #{}, Obj);
        Args      -> pset(arguments, amqp_table(Args), Obj)
    end,
    %% Make sure channel_details is a map and not an empty list
    case pget(channel_details, Obj1) of
        undefined -> Obj1;
        #{}       -> Obj1;
        []        -> pset(channel_details, #{}, Obj1);
        _         -> Obj1
    end.


parse_bool(<<"true">>)  -> true;
parse_bool(<<"false">>) -> false;
parse_bool(true)        -> true;
parse_bool(false)       -> false;
parse_bool(undefined)   -> undefined;
parse_bool(V)           -> throw({error, {not_boolean, V}}).

args_hash(Args) ->
    list_to_binary(rabbit_misc:base64url(<<(erlang:phash2(Args, 1 bsl 32)):32>>)).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

listener_redacts_ssl_opts_secrets_test() ->
    Listener = #listener{node = node(), protocol = 'https',
                         ip_address = {0,0,0,0}, port = 15671,
                         opts = [{ssl_opts, [{verify, verify_peer},
                                             {password, "hunter2"},
                                             {key, {'RSAPrivateKey', <<1, 2, 3>>}},
                                             {cert, <<4, 5, 6>>},
                                             {sni_hosts, [{"other.example.com",
                                                           [{key, {'RSAPrivateKey', <<1, 2, 3>>}}]}]},
                                             {stateless_tickets_seed, <<10, 11, 12>>},
                                             {verify_fun, {fun(_,_,_) -> {valid, ok} end,
                                                           <<"secretstate">>}},
                                             {user_lookup_fun, {fun(_,_,_) -> ok end,
                                                               #{<<"client1">> => <<"supersecretpsk">>}}}]}]},
    Formatted = listener(Listener),
    {socket_opts, SocketOpts} = lists:keyfind(socket_opts, 1, Formatted),
    {ssl_opts, SslOpts} = lists:keyfind(ssl_opts, 1, SocketOpts),
    ?assertEqual(verify_peer, proplists:get_value(verify, SslOpts)),
    [?assertEqual('...', proplists:get_value(K, SslOpts))
     || K <- [password, key, cert, stateless_tickets_seed]],
    [?assertEqual(undefined, proplists:get_value(K, SslOpts))
     || K <- [sni_hosts, verify_fun, user_lookup_fun]].

-endif.
