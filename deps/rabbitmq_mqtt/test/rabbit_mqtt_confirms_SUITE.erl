-module(rabbit_mqtt_confirms_SUITE).

-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").

%%%===================================================================
%%% Common Test callbacks
%%%===================================================================

all() ->
    [
     {group, tests}
    ].

groups() ->
    [
     {tests, [shuffle],
      [confirm,
       reject,
       remove_queue,
       retained_confirmation
      ]}].

-define(MOD, rabbit_mqtt_confirms).

confirm(_Config) ->
    A = {1, make_ref()},
    B = {2, make_ref()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"Q">>),
    QName2 = rabbit_misc:r(<<"/">>, queue, <<"Q2">>),
    U0 = ?MOD:init(),
    ?assertEqual(0, ?MOD:size(U0)),

    U1 = ?MOD:insert(A, [QName], U0),
    ?assertEqual(1, ?MOD:size(U1)),
    ?assert(?MOD:contains(1, U1)),

    {[1], U2} = ?MOD:confirm([A], QName, U1),
    ?assertEqual(0, ?MOD:size(U2)),
    ?assertNot(?MOD:contains(1, U2)),

    U3 = ?MOD:insert(B, [QName], U1),
    ?assertEqual(2, ?MOD:size(U3)),
    ?assert(?MOD:contains(1, U3)),
    ?assert(?MOD:contains(2, U3)),

    {[1], U4} = ?MOD:confirm([A], QName, U3),
    ?assertEqual(1, ?MOD:size(U4)),
    ?assertNot(?MOD:contains(1, U4)),
    ?assert(?MOD:contains(2, U4)),

    U5 = ?MOD:insert(B, [QName, QName2], U1),
    ?assertEqual(2, ?MOD:size(U5)),
    ?assert(?MOD:contains(1, U5)),
    ?assert(?MOD:contains(2, U5)),

    {[1], U6} = ?MOD:confirm([A, B], QName, U5),
    {[2], U7} = ?MOD:confirm([B], QName2, U6),
    ?assertEqual(0, ?MOD:size(U7)),

    U8 = ?MOD:insert(B, [QName], U1),
    {Confirmed, _U9} = ?MOD:confirm([A, B], QName, U8),
    ?assertEqual([1, 2], lists:sort(Confirmed)),
    ok.


reject(_Config) ->
    A = {1, make_ref()},
    B = {2, make_ref()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"Q">>),
    QName2 = rabbit_misc:r(<<"/">>, queue, <<"Q2">>),
    U0 = ?MOD:init(),
    ?assertEqual(0, ?MOD:size(U0)),

    U1 = ?MOD:insert(A, [QName], U0),
    ?assert(?MOD:contains(1, U1)),

    {[1], U2} = ?MOD:reject([A], U1),
    {[], U2} = ?MOD:reject([A], U2),
    ?assertEqual(0, ?MOD:size(U2)),
    ?assertNot(?MOD:contains(1, U2)),

    U3 = ?MOD:insert(B, [QName, QName2], U1),

    {[1], U4} = ?MOD:reject([A], U3),
    {[], U4} = ?MOD:reject([A], U4),
    ?assertEqual(1, ?MOD:size(U4)),

    {[2], U5} = ?MOD:reject([B], U3),
    {[], U5} = ?MOD:reject([B], U5),
    ?assertEqual(1, ?MOD:size(U5)),
    ?assert(?MOD:contains(1, U5)),
    ok.

remove_queue(_Config) ->
    A = {1, make_ref()},
    B = {2, make_ref()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"Q">>),
    QName2 = rabbit_misc:r(<<"/">>, queue, <<"Q2">>),
    U0 = ?MOD:init(),

    U1 = ?MOD:insert(A, [QName, QName2], U0),
    U2 = ?MOD:insert(B, [QName2], U1),
    {[2], U3} = ?MOD:remove_queue(QName2, U2),
    ?assertEqual(1, ?MOD:size(U3)),
    ?assert(?MOD:contains(1, U3)),
    {[1], U4} = ?MOD:remove_queue(QName, U3),
    ?assertEqual(0, ?MOD:size(U4)),
    ?assertNot(?MOD:contains(1, U4)),

    U5 = ?MOD:insert(A, [QName], U0),
    U6 = ?MOD:insert(B, [QName], U5),
    {Confirmed, U7} = ?MOD:remove_queue(QName, U6),
    ?assertEqual([1, 2], lists:sort(Confirmed)),
    ?assertEqual(0, ?MOD:size(U7)),
    ok.

retained_confirmation(_Config) ->
    A = {1, make_ref()},
    QName = rabbit_misc:r(<<"/">>, queue, <<"Q">>),
    Token = retained,
    U0 = ?MOD:insert(A, [Token], ?MOD:init()),
    U1 = ?MOD:insert(A, [QName], U0),
    {[], U2} = ?MOD:confirm([A], QName, U1),
    ?assert(?MOD:contains(1, U2)),
    ?assert(?MOD:awaiting(A, Token, U2)),
    {[1], _} = ?MOD:confirm([A], Token, U2),
    {[], U3} = ?MOD:confirm([A], Token, U1),
    {[1], _} = ?MOD:confirm([A], QName, U3),
    {[], U4} = ?MOD:remove_queue(QName, U1),
    {[1], _} = ?MOD:confirm([A], Token, U4),
    {[1], U5} = ?MOD:reject([A], U1),
    Next = {1, make_ref()},
    U6 = ?MOD:insert(Next, [QName], U5),
    ?assertNot(?MOD:awaiting(A, Token, U6)),
    {[], U6} = ?MOD:confirm([A], Token, U6),
    {[], U6} = ?MOD:confirm([A], QName, U6),
    {[], U6} = ?MOD:reject([A], U6),
    {[1], _} = ?MOD:confirm([Next], QName, U6),
    ok.
