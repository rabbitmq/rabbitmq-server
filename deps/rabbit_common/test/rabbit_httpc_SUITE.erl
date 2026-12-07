%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_httpc_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

-compile(export_all).
-compile(nowarn_export_all).

all() ->
    [
     no_redirect,
     relative_redirect_is_followed,
     redirect_to_another_origin_drops_credentials,
     redirect_to_the_same_origin_keeps_credentials,
     post_becomes_get_on_303,
     post_stays_post_on_307,
     put_is_not_redirected,
     post_stays_post_on_300,
     redirect_limit,
     redirect_without_location,
     full_result_false,
     autoredirect_true_still_refuses_http,
     autoredirect_false_is_honoured,
     https_to_https_redirect_is_followed,
     https_to_http_redirect_is_refused_for_get,
     https_to_http_redirect_is_refused_for_post
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([ssl, inets]),
    #{server_config := ServerTLS, client_config := ClientTLS} =
        public_key:pkix_test_data(
          #{server_chain => #{root => [{key, {rsa, 2048, 65537}}],
                              peer => [{key, {rsa, 2048, 65537}},
                                       {extensions,
                                        [#'Extension'{
                                            extnID = ?'id-ce-subjectAltName',
                                            extnValue = [{dNSName, "localhost"}],
                                            critical = false}]}]},
            client_chain => #{root => [{key, {rsa, 2048, 65537}}],
                              peer => [{key, {rsa, 2048, 65537}}]}}),
    [{server_tls, ServerTLS},
     {client_tls, [{verify, verify_peer},
                   {cacerts, proplists:get_value(cacerts, ClientTLS)},
                   {server_name_indication, "localhost"}]} | Config].

end_per_suite(_Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Http = start_server(tcp, Config),
    Https = start_server(ssl, Config),
    [{http, Http}, {https, Https} | Config].

end_per_testcase(_TestCase, Config) ->
    [exit(Pid, kill) || {_, Pid} <- [?config(http, Config), ?config(https, Config)]],
    ok.

%% -------------------------------------------------------------------

no_redirect(Config) ->
    set_routes(http, #{"/a" => {200, [], <<"a">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"a">>}},
                 get(url(http, "/a", Config), [], Config)).

relative_redirect_is_followed(Config) ->
    set_routes(http, #{"/a" => {302, [{"location", "/b"}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 get(url(http, "/a", Config), [], Config)).

redirect_to_another_origin_drops_credentials(Config) ->
    set_routes(http, #{"/a" => {302, [{"location", url(other, "/b", Config)}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    Headers = [{"Authorization", "Bearer x"}, {"cookie", "c"}, {"x-other", "o"}],
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 get(url(http, "/a", Config), Headers, Config)),
    {_, _, ReqHeaders} = last_request("/b"),
    ?assertEqual(false, lists:keymember(<<"authorization">>, 1, ReqHeaders)),
    ?assertEqual(false, lists:keymember(<<"cookie">>, 1, ReqHeaders)),
    ?assertEqual({<<"x-other">>, <<"o">>}, lists:keyfind(<<"x-other">>, 1, ReqHeaders)).

redirect_to_the_same_origin_keeps_credentials(Config) ->
    set_routes(http, #{"/a" => {301, [{"location", url(http, "/b", Config)}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 get(url(http, "/a", Config), [{"authorization", "Bearer x"}], Config)),
    {_, _, ReqHeaders} = last_request("/b"),
    ?assertEqual({<<"authorization">>, <<"Bearer x">>},
                 lists:keyfind(<<"authorization">>, 1, ReqHeaders)).

post_becomes_get_on_303(Config) ->
    set_routes(http, #{"/a" => {303, [{"location", "/b"}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 post(url(http, "/a", Config), Config)),
    ?assertMatch({'GET', _, _}, last_request("/b")).

post_stays_post_on_307(Config) ->
    set_routes(http, #{"/a" => {307, [{"location", "/b"}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 post(url(http, "/a", Config), Config)),
    ?assertMatch({'POST', _, _}, last_request("/b")).

put_is_not_redirected(Config) ->
    set_routes(https, #{"/a" => {307, [{"location", url(http, "/b", Config)}], <<>>}},
               Config),
    ?assertMatch({ok, {{_, 307, _}, _, _}},
                 rabbit_httpc:request(put, {url(https, "/a", Config), [],
                                            "application/json", <<"{}">>},
                                      [{ssl, ?config(client_tls, Config)}],
                                      [{body_format, binary}])),
    ?assertEqual([], requests("/b")).

post_stays_post_on_300(Config) ->
    set_routes(http, #{"/a" => {300, [{"location", "/b"}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 post(url(http, "/a", Config), Config)),
    ?assertMatch({'POST', _, _}, last_request("/b")).

redirect_limit(Config) ->
    set_routes(http, #{"/a" => {302, [{"location", "/a"}], <<>>}}, Config),
    ?assertMatch({ok, {{_, 302, _}, _, _}},
                 get(url(http, "/a", Config), [], Config)),
    ?assertEqual(6, length(requests("/a"))).

redirect_without_location(Config) ->
    set_routes(http, #{"/a" => {302, [], <<>>}}, Config),
    ?assertMatch({ok, {{_, 302, _}, _, _}},
                 get(url(http, "/a", Config), [], Config)).

full_result_false(Config) ->
    set_routes(http, #{"/a" => {302, [{"location", "/b"}], <<>>},
                       "/b" => {200, [], <<"b">>}}, Config),
    ?assertEqual({ok, {200, <<"b">>}},
                 rabbit_httpc:request(get, {url(http, "/a", Config), []}, [],
                                      [{body_format, binary},
                                       {full_result, false}])).

autoredirect_true_still_refuses_http(Config) ->
    set_routes(https, #{"/a" => {302, [{"location", url(http, "/b", Config)}], <<>>}},
               Config),
    ?assertMatch({error, {redirect_to_insecure_uri, _}},
                 rabbit_httpc:request(get, {url(https, "/a", Config), []},
                                      [{autoredirect, true},
                                       {ssl, ?config(client_tls, Config)}],
                                      [{body_format, binary}])).

autoredirect_false_is_honoured(Config) ->
    set_routes(http, #{"/a" => {302, [{"location", "/b"}], <<>>}}, Config),
    ?assertMatch({ok, {{_, 302, _}, _, _}},
                 rabbit_httpc:request(get, {url(http, "/a", Config), []},
                                      [{autoredirect, false}],
                                      [{body_format, binary}])),
    ?assertEqual([], requests("/b")).

https_to_https_redirect_is_followed(Config) ->
    set_routes(https, #{"/a" => {301, [{"location", "/b"}], <<>>},
                        "/b" => {200, [], <<"b">>}}, Config),
    ?assertMatch({ok, {{_, 200, _}, _, <<"b">>}},
                 get(url(https, "/a", Config), [], Config)).

https_to_http_redirect_is_refused_for_get(Config) ->
    Target = url(http, "/b", Config),
    set_routes(https, #{"/a" => {302, [{"location", Target}], <<>>}}, Config),
    set_routes(http, #{"/b" => {200, [], <<"b">>}}, Config),
    ?assertEqual({error, {redirect_to_insecure_uri, Target}},
                 get(url(https, "/a", Config), [], Config)),
    ?assertEqual([], requests("/b")).

https_to_http_redirect_is_refused_for_post(Config) ->
    Target = url(http, "/b", Config),
    set_routes(https, #{"/a" => {307, [{"location", Target}], <<>>}}, Config),
    set_routes(http, #{"/b" => {200, [], <<"b">>}}, Config),
    ?assertEqual({error, {redirect_to_insecure_uri, Target}},
                 post(url(https, "/a", Config), Config)),
    ?assertEqual([], requests("/b")).

%% -------------------------------------------------------------------

get(Url, Headers, Config) ->
    rabbit_httpc:request(get, {Url, Headers},
                         [{ssl, ?config(client_tls, Config)}],
                         [{body_format, binary}]).

post(Url, Config) ->
    rabbit_httpc:request(post, {Url, [], "application/x-www-form-urlencoded",
                                <<"secret=s">>},
                         [{ssl, ?config(client_tls, Config)}],
                         [{body_format, binary}]).

%% `other' is the plain HTTP server reached through a different host name.
url(other, Path, Config) ->
    {Port, _} = ?config(http, Config),
    "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path;
url(http, Path, Config) ->
    {Port, _} = ?config(http, Config),
    "http://localhost:" ++ integer_to_list(Port) ++ Path;
url(https, Path, Config) ->
    {Port, _} = ?config(https, Config),
    "https://localhost:" ++ integer_to_list(Port) ++ Path.

set_routes(Server, Routes, Config) ->
    {_, Pid} = ?config(Server, Config),
    Pid ! {routes, Routes},
    ok.

requests(Path) ->
    BinPath = list_to_binary(Path),
    receive_requests(BinPath, []).

receive_requests(Path, Acc) ->
    receive
        {request, Method, Path, Headers} ->
            receive_requests(Path, [{Method, Path, Headers} | Acc])
    after 100 ->
        lists:reverse(Acc)
    end.

last_request(Path) ->
    lists:last(requests(Path)).

start_server(Transport, Config) ->
    Self = self(),
    Opts = case Transport of
               tcp -> [];
               ssl -> [{verify, verify_none} | ?config(server_tls, Config)]
           end,
    {ok, LSock} = listen(Transport, [binary, {active, false}, {reuseaddr, true},
                                     {ip, {127, 0, 0, 1}} | Opts]),
    {ok, {_, Port}} = sockname(Transport, LSock),
    Pid = spawn(fun() -> accept_loop(Transport, LSock, Self, #{}) end),
    ok = controlling_process(Transport, LSock, Pid),
    {Port, Pid}.

accept_loop(Transport, LSock, Tester, Routes0) ->
    case accept(Transport, LSock) of
        {ok, Sock} ->
            Routes = update_routes(Routes0),
            _ = handle(Transport, Sock, Tester, Routes),
            accept_loop(Transport, LSock, Tester, Routes);
        {error, timeout} ->
            accept_loop(Transport, LSock, Tester, Routes0)
    end.

update_routes(Routes) ->
    receive
        {routes, R} -> update_routes(maps:merge(Routes, R))
    after 0 ->
        Routes
    end.

handle(Transport, Sock, Tester, Routes) ->
    ok = setopts(Transport, Sock, [{packet, http_bin}]),
    {ok, {http_request, Method, {abs_path, Path}, _}} = recv(Transport, Sock),
    Headers = recv_headers(Transport, Sock, []),
    ok = setopts(Transport, Sock, [{packet, raw}]),
    case proplists:get_value(<<"content-length">>, Headers) of
        undefined -> ok;
        <<"0">> -> ok;
        Len -> {ok, _} = recv(Transport, Sock, binary_to_integer(Len))
    end,
    Tester ! {request, Method, Path, Headers},
    {Code, RespHeaders, Body} = maps:get(binary_to_list(Path), Routes,
                                         {404, [], <<>>}),
    Resp = [<<"HTTP/1.1 ">>, integer_to_binary(Code), <<" X\r\n">>,
            [[N, <<": ">>, V, <<"\r\n">>] || {N, V} <- RespHeaders],
            <<"content-length: ">>, integer_to_binary(byte_size(Body)),
            <<"\r\nconnection: close\r\n\r\n">>, Body],
    ok = send(Transport, Sock, Resp),
    close(Transport, Sock).

recv_headers(Transport, Sock, Acc) ->
    case recv(Transport, Sock) of
        {ok, {http_header, _, Name, _, Value}} ->
            recv_headers(Transport, Sock,
                         [{string:lowercase(to_bin(Name)), Value} | Acc]);
        {ok, http_eoh} ->
            Acc
    end.

to_bin(A) when is_atom(A) -> atom_to_binary(A);
to_bin(B) -> B.

listen(tcp, Opts) -> gen_tcp:listen(0, Opts);
listen(ssl, Opts) -> ssl:listen(0, Opts).

sockname(tcp, S) -> inet:sockname(S);
sockname(ssl, S) -> ssl:sockname(S).

controlling_process(tcp, S, Pid) -> gen_tcp:controlling_process(S, Pid);
controlling_process(ssl, S, Pid) -> ssl:controlling_process(S, Pid).

accept(tcp, L) ->
    gen_tcp:accept(L, 100);
accept(ssl, L) ->
    case ssl:transport_accept(L, 100) of
        {ok, S0} ->
            case ssl:handshake(S0, 5000) of
                {ok, S} -> {ok, S};
                {error, _} -> {error, timeout}
            end;
        Error ->
            Error
    end.

setopts(tcp, S, O) -> inet:setopts(S, O);
setopts(ssl, S, O) -> ssl:setopts(S, O).

recv(T, S) -> recv(T, S, 0).
recv(tcp, S, N) -> gen_tcp:recv(S, N, 5000);
recv(ssl, S, N) -> ssl:recv(S, N, 5000).

send(tcp, S, D) -> gen_tcp:send(S, D);
send(ssl, S, D) -> ssl:send(S, D).

close(tcp, S) -> gen_tcp:close(S);
close(ssl, S) -> ssl:close(S).
