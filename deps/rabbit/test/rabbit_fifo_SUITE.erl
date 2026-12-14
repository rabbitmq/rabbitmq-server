-module(rabbit_fifo_SUITE).
%% rabbit_fifo unit tests suite

-compile(nowarn_export_all).
-compile(export_all).

-compile({no_auto_import, [apply/3]}).
-export([]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbit_common/include/rabbit_framing.hrl").
-include_lib("rabbit/src/rabbit_fifo.hrl").
-include_lib("rabbit/include/rabbit_queue_type.hrl").
-include_lib("rabbit/include/mc.hrl").

%%%===================================================================
%%% Common Test callbacks
%%%===================================================================

all() ->
    [
     {group, tests}
    ].

%% replicate eunit like test resolution
all_tests() ->
    [F || {F, 1} <- ?MODULE:module_info(functions),
          re:run(atom_to_list(F), "_test$") /= nomatch].

groups() ->
    [
     {tests, [shuffle], all_tests()}
    ].

init_per_group(tests, Config) ->
    [{machine_version, rabbit_fifo:version()} | Config];
init_per_group(machine_version_conversion, Config) ->
    Config.

init_per_testcase(_Testcase, Config) ->
    FF = ?config(machine_version, Config) == rabbit_fifo:version(),
    ok = meck:new(rabbit_feature_flags, [passthrough]),
    meck:expect(rabbit_feature_flags, is_enabled, fun (_) -> FF end),
    Config.

end_per_group(_, Config) ->
    Config.

end_per_testcase(_Group, _Config) ->
    meck:unload(),
    ok.

%%%===================================================================
%%% Test cases
%%%===================================================================

-define(ASSERT_EFF(EfxPat, Effects),
        ?ASSERT_EFF(EfxPat, true, Effects)).

-define(ASSERT_EFF(EfxPat, Guard, Effects),
        ?assert(lists:any(fun (EfxPat) when Guard -> true;
                              (_) -> false
                          end, Effects),
                lists:flatten(io_lib:format("Expected to find effect matching "
                                            "pattern '~s' in effect list '~0p'",
                                            [??EfxPat, Effects])))).

-define(ASSERT_NO_EFF(EfxPat, Effects),
        ?assert(not lists:any(fun (EfxPat) -> true;
                                  (_) -> false
                              end, Effects))).

-define(ASSERT_NO_EFF(EfxPat, Guard, Effects),
        ?assert(not lists:any(fun (EfxPat) when Guard -> true;
                                  (_) -> false
                              end, Effects))).

% -define(assertNoEffect(EfxPat, Effects),
%         ?assert(not lists:any(fun (EfxPat) -> true;
%                                   (_) -> false
%                               end, Effects))).

-define(ASSERT(Guard, Fun),
        {assert, fun (S) -> ?assertMatch(Guard, S), _ = Fun(S) end}).
-define(ASSERT(Guard),
        ?ASSERT(Guard, fun (_) -> true end)).

test_init(Name) ->
    init(#{name => Name,
           queue_resource => rabbit_misc:r("/", queue, atom_to_binary(Name)),
           release_cursor_interval => 0}).

-define(FUNCTION_NAME_B, atom_to_binary(?FUNCTION_NAME)).
-define(LINE_B, integer_to_binary(?LINE)).
enq_enq_checkout_compat_test(C) ->
    enq_enq_checkout_test(C, {auto, 2, simple_prefetch}).

enq_enq_checkout_v4_test(C) ->
    enq_enq_checkout_test(C, {auto, {simple_prefetch, 2}}).

reclaimable_bytes_test(Config) ->
    Conf = #{name => ?FUNCTION_NAME_B,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)
            },
    CPid = spawn(fun () -> ok end),
    Cid = {?FUNCTION_NAME_B, CPid},
    CPid2 = spawn(fun () -> ok end),
    Cid2 = {?FUNCTION_NAME_B, CPid2},
    Msg = crypto:strong_rand_bytes(1000),
    {State1, _} = enq(Config, ?LINE, 1, Msg, init(Conf)),
    %% enqueues should not increment discarded bytes
    ?assertMatch(#{num_messages := 1,
                   reclaimable_bytes_count := 0}, rabbit_fifo:overview(State1)),
    Spec = {auto, {simple_prefetch, 2}},
    {State2, #{key := CKey,
               next_msg_id := NextMsgId}, _Effects} =
        checkout(Config, ?LINE, Cid, Spec, State1),
    #{reclaimable_bytes_count := DiscBytes2} = rabbit_fifo:overview(State2),
    ?assert(DiscBytes2 > 0),
    {State3, _} = settle(Config, CKey, ?LINE, [NextMsgId], State2),
    #{num_messages := 0,
      reclaimable_bytes_count := DiscBytes3} = rabbit_fifo:overview(State3),
    %% disc bytes increment shoudl include message size _and_ settle size
    ?assert(DiscBytes3 - DiscBytes2 > 1000),

    {State4, _, _} = apply(meta(Config, ?LINE),
                           {down, CPid, noconnection}, State3),
    #{reclaimable_bytes_count := DiscBytes4} = rabbit_fifo:overview(State4),
    ?assert(DiscBytes4 > DiscBytes3),
    {State5, _, _} = apply(meta(Config, ?LINE),
                           {nodeup, node()}, State4),
    #{reclaimable_bytes_count := DiscBytes5} = rabbit_fifo:overview(State5),
    ?assert(DiscBytes5 > DiscBytes4),

    {State6, _} = enq(Config, ?LINE, 2, Msg, State5),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes5} = rabbit_fifo:overview(State6),
    {State7, _, _} = apply(meta(Config, ?LINE),
                           rabbit_fifo:make_return(CKey, [NextMsgId + 1]),
                           State6),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes7} = rabbit_fifo:overview(State7),
    ?assert(DiscBytes7 > DiscBytes5 andalso DiscBytes7 - DiscBytes5 < 1000),

    %% discard without at-least-once dead lettering configured should
    %% discard the full message body
    {State8, _, _} = apply(meta(Config, ?LINE),
                           rabbit_fifo:make_discard(CKey, [NextMsgId + 2]),
                           State7),
    #{num_messages := 0,
      reclaimable_bytes_count := DiscBytes8} = rabbit_fifo:overview(State8),
    ?assert(DiscBytes8 - DiscBytes7 > 1000),

    {State9, _} = enq(Config, ?LINE, 3, Msg, State8),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes9} = rabbit_fifo:overview(State9),

    %% update config to have a delivery-limit
    Conf2 = Conf#{delivery_limit => 0},
    {State10, ok, _} = apply(meta(Config, 5),
                             rabbit_fifo:make_update_config(Conf2), State9),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes10} = rabbit_fifo:overview(State10),
    ?assert(DiscBytes10 > DiscBytes9),

    {State11, _, _} = apply(meta(Config, ?LINE),
                            {down, CPid, blah},
                            State10),
    #{num_messages := 0,
      reclaimable_bytes_count := DiscBytes11} = rabbit_fifo:overview(State11),
    ?assert(DiscBytes11 - DiscBytes10 > 1000),

    %% checkout again
    Spec = {auto, {simple_prefetch, 2}},
    {State12, #{key := CKey2,
               next_msg_id := C2NextMsgId}, _} =
        checkout(Config, ?LINE, Cid2, Spec, State11),

    %% at-least-once dead lettering
    Conf3 = Conf2#{dead_letter_handler => at_least_once},
    {State13, ok, _} = apply(meta(Config, ?LINE),
                             rabbit_fifo:make_update_config(Conf3), State12),

    {State14, _} = enq(Config, ?LINE, 4, Msg, State13),

    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes14} = rabbit_fifo:overview(State14),

    {State15, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo:make_discard(CKey2, [C2NextMsgId]),
                            State14),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes15} = rabbit_fifo:overview(State15),
    ?assert(DiscBytes15 > DiscBytes14 andalso
            DiscBytes15 - DiscBytes14 < 1000),

    %% attach dlx consumer

    DlxPid = spawn(fun () -> ok end),
    {State16, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo_dlx:make_checkout(DlxPid, 2),
                            State15),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes16} = rabbit_fifo:overview(State16),
    ?assert(DiscBytes16 > DiscBytes15),

    {State17, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo_dlx:make_settle([0]),
                            State16),
    #{num_messages := 0,
      reclaimable_bytes_count := DiscBytes17} = rabbit_fifo:overview(State17),
    ?assert(DiscBytes17 - DiscBytes16 > 1000),

    {State18, _} = enq(Config, ?LINE, 5, Msg, State17),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes17} = rabbit_fifo:overview(State18),

    {State19, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo:make_modify(CKey2, [C2NextMsgId + 1],
                                                    false, false, #{}),
                            State18),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes19} = rabbit_fifo:overview(State19),
    ?assert(DiscBytes19 > DiscBytes17),

    %% change the dlx handler
    Conf4 = Conf3#{dead_letter_handler =>
                   {at_most_once, {?MODULE, ?FUNCTION_NAME, []}},
                   max_length => 2},
    {State20, ok, _} = apply(meta(Config, ?LINE),
                             rabbit_fifo:make_update_config(Conf4), State19),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes20} = rabbit_fifo:overview(State20),

    {State21, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo:make_modify(CKey2, [C2NextMsgId + 2],
                                                    true, true, #{}),
                            State20),
    #{num_messages := 0,
      reclaimable_bytes_count := DiscBytes21} = rabbit_fifo:overview(State21),
    ?assert(DiscBytes21 - DiscBytes20 > 1000),

    %% unsubsrcibe
    {State22, _, _} = apply(meta(Config, ?LINE),
                            make_checkout(Cid2, remove, #{}), State21),
    ct:pal("State22 ~p", [State22]),
    #{num_messages := 0,
      num_consumers := 0,
      reclaimable_bytes_count := DiscBytes22} = rabbit_fifo:overview(State22),
    ?assert(DiscBytes22 > DiscBytes21),

    {State23, _} = enq(Config, ?LINE, 6, Msg, State22),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes23} = rabbit_fifo:overview(State23),
    ?assert(DiscBytes22 =:= DiscBytes23),

    {State24, _} = enq(Config, ?LINE, 7, Msg, State23),
    #{num_messages := 2,
      reclaimable_bytes_count := DiscBytes24} = rabbit_fifo:overview(State24),
    ?assert(DiscBytes23 =:= DiscBytes24),

    %% drop head should increment
    {State25, _} = enq(Config, ?LINE, 8, Msg, State24),
    #{num_messages := 2,
      reclaimable_bytes_count := DiscBytes25} = rabbit_fifo:overview(State25),
    ?assert(DiscBytes25 - DiscBytes24 > 1000),

    %% duplicate enqueue should also increment discarded bytes
    {State26, _} = enq(Config, ?LINE, 8, Msg, State25),
    #{num_messages := 2,
      reclaimable_bytes_count := DiscBytes26} = rabbit_fifo:overview(State26),
    ?assert(DiscBytes26 - DiscBytes25 > 1000),
    %% test expiration
    {State27, _, _} = apply(meta(Config, ?LINE),
                             rabbit_fifo:make_purge(), State26),
    #{num_messages := 0,
      reclaimable_bytes_count := _DiscBytes27} = rabbit_fifo:overview(State27),

    Conf5 = Conf4#{msg_ttl => 1000,
                   dead_letter_handler => at_least_once,
                   max_length => undefined},
    {State28, ok, _} = apply(meta(Config, ?LINE),
                             rabbit_fifo:make_update_config(Conf5), State27),
    {State29, _} = enq_ts(Config, ?LINE, 9, Msg, 0, State28),
    #{num_messages := 1,
      reclaimable_bytes_count := DiscBytes29} = rabbit_fifo:overview(State29),
    {State30, _} = enq_ts(Config, ?LINE, 10, Msg, 3000, State29),
    % {State31, _} = enq_ts(Config, ?LINE, 11, Msg, 5000, State30),

    #{num_messages := 2,
      reclaimable_bytes_count := DiscBytes30} = rabbit_fifo:overview(State30),
    %% The message is dead-lettered at_least_once, so its bytes are retained
    %% in the DLX state and should not be added to reclaimable_bytes yet.
    ?assert(DiscBytes30 - DiscBytes29 < 1000),

    %% Now process the DLX message
    {State31, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo_dlx:make_checkout(DlxPid, 1),
                            State30),
    {State32, _, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo_dlx:make_settle([0]),
                            State31),
    #{reclaimable_bytes_count := DiscBytes32} = rabbit_fifo:overview(State32),
    %% After settling the DLX message, the bytes should finally be reclaimable
    ?assert(DiscBytes32 - DiscBytes30 > 1000),
    ok.

enq_enq_checkout_test(Config, Spec) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(?FUNCTION_NAME)),
    {State2, _} = enq(Config, 2, 2, second, State1),
    ?assertEqual(2, rabbit_fifo:query_messages_total(State2)),
    {State3, #{key := CKey,
               next_msg_id := NextMsgId}, Effects} =
        checkout(Config, ?LINE, Cid, Spec, State2),
    ?ASSERT_EFF({monitor, _, _}, Effects),
    ?ASSERT_EFF({log_ext, [1, 2], _Fun, _Local}, Effects),

    {State4, _} = settle(Config, CKey, ?LINE,
                         [NextMsgId, NextMsgId+1], State3),
    ?assertMatch(#{num_messages := 0,
                   num_ready_messages := 0,
                   num_checked_out := 0,
                   num_consumers := 1},
                 rabbit_fifo:overview(State4)),
    ok.

credit_enq_enq_checkout_settled_credit_test(Config) ->
    InitDelCnt = 16#ff_ff_ff_ff,
    Ctag = ?FUNCTION_NAME,
    Cid = {Ctag, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(test)),
    {State2, _} = enq(Config, 2, 2, second, State1),
    {State3, #{key := CKey,
               next_msg_id := NextMsgId}, Effects3} =
        checkout(Config, ?LINE, Cid, {auto, {credited, InitDelCnt}}, State2),
    ?ASSERT_EFF({monitor, _, _}, Effects3),
    {State4, Effects4} = credit(Config, CKey, ?LINE, 1, InitDelCnt, false, State3),
    ?ASSERT_EFF({log_ext, [1], _Plan, _Local}, Effects4),
    %% Settling the delivery should not grant new credit.
    {State5, SettledEffects} = settle(Config, CKey, 4, NextMsgId, State4),
    ?assertEqual(false, lists:any(fun ({log_ext, _, _, _}) ->
                                          true;
                                      (_) ->
                                          false
                                  end, SettledEffects)),
    {State6, CreditEffects} = credit(Config, CKey, ?LINE, 1, 0, false, State5),
    ?ASSERT_EFF({log_ext, [2], _, _}, CreditEffects),
    %% The credit_reply should be sent **after** the delivery.
    ?assertEqual({send_msg, self(),
                  {credit_reply, Ctag, _DeliveryCount = 1, _Credit = 0, _Available = 0, _Drain = false},
                  ?DELIVERY_SEND_MSG_OPTS},
                 lists:last(CreditEffects)),
    {_State, FinalEffects} = enq(Config, 6, 3, third, State6),
    ?assertEqual(false, lists:any(fun ({log_ext, _, _, _}) ->
                                          true;
                                      (_) -> false
                                  end, FinalEffects)).


make_credit_non_boolean_drain_test(_Config) ->
    ?assertError(function_clause,
                 rabbit_fifo:make_credit(<<"key">>, 1, 0, {ubyte, 1})).

credit_with_drained_test(Config) ->
    Ctag = ?FUNCTION_NAME,
    Cid = {Ctag, self()},
    State0 = test_init(test),
    %% checkout with a single credit
    {State1, #{key := CKey}, _} = checkout(Config, ?LINE, Cid, {auto, {credited, 0}}, State0),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{credit = 0,
                                                              delivery_count = 0}}},
                 State1),
    {State2, _Effects2} = credit(Config, CKey, ?LINE, 1, 0, false, State1),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{credit = 1,
                                                             delivery_count = 0}}},
                 State2),
    {State, _, Effects} =
        apply(meta(Config, ?LINE), rabbit_fifo:make_credit(CKey, 5, 0, true), State2),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{credit = 0,
                                                             delivery_count = 5}}},
                 State),
    ?assertEqual([{send_msg, self(),
                   {credit_reply, Ctag, _DeliveryCount = 5,
                    _Credit = 0, _Available = 0, _Drain = true},
                   ?DELIVERY_SEND_MSG_OPTS}],
                 Effects).


credit_and_drain_test(Config) ->
    Ctag = ?FUNCTION_NAME_B,
    Cid = {Ctag, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(test)),
    {State2, _} = enq(Config, 2, 2, second, State1),
    InitDelCnt = 16#ff_ff_ff_ff - 1,
    {State3, #{key := CKey}, CheckEffs} = checkout(Config, ?LINE, Cid,
                                                   {auto, {credited, InitDelCnt}},
                                                   State2),
    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey := #consumer{credit = 0,
                                                  delivery_count = InitDelCnt}}},
                 State3),
    ?ASSERT_NO_EFF({log_ext, _, _, _}, CheckEffs),

    {State4, Effects} = credit(Config, CKey, ?LINE, 4, InitDelCnt,
                               true, State3),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{credit = 0,
                                                              delivery_count = 2}}},
                 State4),
    ?ASSERT_EFF({log_ext, [1, 2], _, _}, Effects),
    %% The credit_reply should be sent **after** the deliveries.
    ?assertEqual({send_msg, self(),
                  {credit_reply, Ctag, _DeliveryCount = 2, _Credit = 0,
                   _Available = 0, _Drain = true},
                  ?DELIVERY_SEND_MSG_OPTS},
                 lists:last(Effects)),

    {_State5, EnqEffs} = enq(Config, 5, 2, third, State4),
    ?ASSERT_NO_EFF({log_ext, _, _, _}, EnqEffs),
    ok.

credit_and_drain_single_active_consumer_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),

    % Send 1 message.
    {State1, _} = enq(Config, 1, 1, first, State0),

    % Add 2 consumers.
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 16#ff_ff_ff_ff}}, #{})},
               {CK2, make_checkout(C2, {auto, {credited, 16#ff_ff_ff_ff}}, #{})}
              ],
    {State2, _} = run_log(Config, State1, Entries),

    % The 1st registered consumer is the active one, the 2nd consumer is waiting.
    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 1},
                 rabbit_fifo:overview(State2)),

    % Drain the inactive consumer.
    {State3, Effects0} = credit(Config, CK2, ?LINE, 5000, 16#ff_ff_ff_ff, true, State2),
    % The inactive consumer should not receive any message.
    % Hence, no log effect should be returned.
    % Since we sent drain=true, we expect the sending queue to consume all link credit
    % advancing the delivery-count.
    ?assertEqual({send_msg, Self,
                  {credit_reply, Ctag2, _DeliveryCount = 4999, _Credit = 0,
                   _Available = 0, _Drain = true},
                  ?DELIVERY_SEND_MSG_OPTS},
                 Effects0),

    % Drain the active consumer.
    {_State4, Effects1} = credit(Config, CK1, ?LINE, 1000, 16#ff_ff_ff_ff, true, State3),
    ?assertMatch([
                  {log_ext, [1], _Fun, _Local},
                  {send_msg, Self,
                   {credit_reply, Ctag1, _DeliveryCount = 999, _Credit = 0,
                    _Available = 0, _Drain = true},
                   ?DELIVERY_SEND_MSG_OPTS}
                 ],
                 Effects1).

credit_inactive_consumer_drain_persisted_test(Config) ->
    %% Verify that when an inactive consumer (waiting in SAC mode) receives
    %% a credit command with drain=true, the drain flag is properly stored
    %% in the consumer record.
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),

    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, #{})},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 1},
                 rabbit_fifo:overview(State1)),

    %% Grant credit with drain=true to the inactive consumer C2.
    {State2, _Effects} = credit(Config, CK2, ?LINE, 10, 0, true, State1),

    %% Verify the drain flag is stored in the waiting consumer record.
    ?assertMatch([{CK2, #consumer{drain = true,
                                  credit = 0,
                                  delivery_count = 10}}],
                 rabbit_fifo:query_waiting_consumers(State2)),

    %% Cancel C1 so C2 becomes active.
    {State3, _, _} = apply(meta(Config, ?LINE),
                           make_checkout(C1, cancel, #{}), State2),

    %% Verify C2 is now active and still has drain=true.
    ?assertMatch(#rabbit_fifo{consumers = #{CK2 := #consumer{drain = true}}},
                 State3),
    ok.

snapshot_installed_resends_credit_reply_test(Config) ->
    %% Verify that snapshot_installed/4 generates credit_reply effects
    %% for credited consumers.
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0}),
    Self = self(),

    Ctag = <<"ctag">>,
    Cid = {Ctag, Self},

    %% Add a consumer with credited mode.
    {State1, #{key := CKey}, _} =
        checkout(Config, ?LINE, Cid, {auto, {credited, 0}}, State0),

    %% Grant credit to the consumer.
    {State2, _} = credit(Config, CKey, ?LINE, 5, 0, false, State1),

    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey := #consumer{credit = 5,
                                                  delivery_count = 0}}},
                 State2),

    %% Call snapshot_installed and verify credit_reply is generated.
    SnapshotMeta = #{index => 100, term => 1},
    OldMeta = #{index => 50, term => 1},
    Effects = rabbit_fifo:snapshot_installed(SnapshotMeta, State2,
                                             OldMeta, State0),

    ct:pal("Effects ~p", [Effects]),
    ?ASSERT_EFF({send_msg, _Self,
                 {credit_reply, _Ctag, _DeliveryCount, _Credit,
                  _Available, _Drain},
                 ?DELIVERY_SEND_MSG_OPTS}, Effects),
    ok.

snapshot_installed_resends_credit_reply_sac_test(Config) ->
    %% Verify that snapshot_installed/4 generates credit_reply effects
    %% for both active and waiting consumers in SAC mode, and that the
    %% drain flag is correctly included.
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),

    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, #{})},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 1},
                 rabbit_fifo:overview(State1)),

    %% Grant credit to active consumer C1 (drain=false).
    {State2, _} = credit(Config, CK1, ?LINE, 5, 0, false, State1),

    %% Grant credit to inactive consumer C2 with drain=true.
    {State3, _} = credit(Config, CK2, ?LINE, 10, 0, true, State2),

    %% Verify state before snapshot_installed.
    ?assertMatch(#rabbit_fifo{consumers = #{CK1 := #consumer{credit = 5,
                                                             drain = false}}},
                 State3),
    ?assertMatch([{CK2, #consumer{credit = 0,
                                  drain = true,
                                  delivery_count = 10}}],
                 rabbit_fifo:query_waiting_consumers(State3)),

    %% Call snapshot_installed.
    SnapshotMeta = #{index => 100, term => 1},
    OldMeta = #{index => 50, term => 1},
    Effects = rabbit_fifo:snapshot_installed(SnapshotMeta, State3, OldMeta, State0),

    %% Verify credit_reply for active consumer C1.
    ?ASSERT_EFF({send_msg, _Self,
                 {credit_reply, _Ctag1, _DeliveryCount1, _Credit1, _Available1, false},
                 ?DELIVERY_SEND_MSG_OPTS}, Effects),

    %% Verify credit_reply for waiting consumer C2 with drain=true.
    ?ASSERT_EFF({send_msg, _Self,
                 {credit_reply, _Ctag2, _DeliveryCount2, _Credit2, _Available2, true},
                 ?DELIVERY_SEND_MSG_OPTS}, Effects),
    ok.

link_state_properties_credit_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, Meta)},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, Meta)}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 1},
                 rabbit_fifo:overview(State1)),

    %% Granting credit to the active consumer.
    {State2, Effects1} = credit(Config, CK1, ?LINE, 10, 0, false, State1),
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 10,
                               available = 0, drain = false,
                               properties = #{active := true}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag1,
                Effects1),

    %% Granting credit to the inactive consumer.
    {State3, Effects2} = credit(Config, CK2, ?LINE, 10, 0, false, State2),
    ?assertEqual({send_msg, Self,
                  #credit_reply{ctag = Ctag2, delivery_count = 0, credit = 10,
                                available = 0, drain = false,
                                properties = #{active => false}},
                  ?DELIVERY_SEND_MSG_OPTS},
                 Effects2),

    %% Drain the active consumer.
    {State4, Effects3} = credit(Config, CK1, ?LINE, 1, 0, true, State3),
    ?assertEqual([{send_msg, Self,
                   #credit_reply{ctag = Ctag1, delivery_count = 1, credit = 0,
                                 available = 0, drain = true,
                                 properties = #{active => true}},
                   ?DELIVERY_SEND_MSG_OPTS}],
                 Effects3),

    %% Drain the inactive consumer.
    {_State5, Effects4} = credit(Config, CK2, ?LINE, 500, 0, true, State4),
    ?assertEqual({send_msg, Self,
                  #credit_reply{ctag = Ctag2, delivery_count = 500, credit = 0,
                                available = 0, drain = true,
                                properties = #{active => false}},
                  ?DELIVERY_SEND_MSG_OPTS},
                 Effects4),
    ok.

link_state_properties_consumer_activation_test(Config) ->
    %% When the active consumer is cancelled, the waiting consumer should
    %% receive a credit_reply with #{active => true} via
    %% consumer_update_active_effects.
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, Meta)},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, Meta)}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    %% Remove the active consumer.
    {_State2, Effects} = run_log(Config, State1,
                                 [{CK3, make_checkout(C1, remove, #{})}]),
    %% The waiting consumer should receive #{active => true}.
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 0,
                               available = 0, drain = false,
                               properties = #{active := true}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag2,
                Effects),
    ok.

%% Verify that when a waiting consumer is activated, the credit_reply
%% containing #{active => true} is sent before any message delivery.
%% This ordering is desired so that the session process can send
%% the FLOW frame (with the active notification) to the AMQP 1.0
%% client before any TRANSFER frames.
link_state_properties_activation_before_delivery_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, Meta)},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, Meta)}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    %% Enqueue a message so that the newly activated consumer gets a delivery.
    EnqIdx = ?LINE,
    {State2, _} = enq(Config, EnqIdx, 1, msg1, State1),

    %% Grant credit to the waiting consumer.
    {State3, _} = credit(Config, CK2, ?LINE, 10, 0, false, State2),

    %% Remove the active consumer. This should activate consumer 2
    %% and deliver the ready message.
    {_State4, Effects} = run_log(Config, State3,
                                 [{?LINE, make_checkout(C1, remove, #{})}]),

    %% The activation credit_reply should appear before the delivery.
    ?assertMatch([
                  {send_msg, Self,
                   #credit_reply{ctag = Ctag2, delivery_count = 0, credit = 10,
                                 available = 1, drain = false,
                                 properties = #{active := true}},
                   ?DELIVERY_SEND_MSG_OPTS},
                  {mod_call, rabbit_quorum_queue, update_consumer_handler, _},
                  {mod_call, rabbit_quorum_queue, cancel_consumer_handler, _},
                  {log_ext, [EnqIdx], _Fun, _Local}
                 ],
                 Effects),
    ok.

%% A consumer without link_state_properties should not receive a
%% credit_reply when it becomes active.
link_state_properties_consumer_activation_no_optin_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    C1 = {<<"ctag1">>, Self},
    C2 = {<<"ctag2">>, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, #{})},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    %% Remove the active consumer.
    {_State2, Effects} = run_log(Config, State1,
                                 [{CK3, make_checkout(C1, remove, #{})}]),
    ?ASSERT_NO_EFF({send_msg, _, _, _}, Effects),
    ok.

%% A simple_prefetch consumer should not receive a credit_reply.
link_state_properties_consumer_activation_simple_prefetch_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    C1 = {<<"ctag1">>, Self},
    C2 = {<<"ctag2">>, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 10}}, Meta)},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 10}}, Meta)}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    {_State2, Effects} = run_log(Config, State1,
                                 [{CK3, make_checkout(C1, cancel, #{})}]),
    ?ASSERT_NO_EFF({send_msg, _, #credit_reply{},
                    ?DELIVERY_SEND_MSG_OPTS}, Effects),
    ok.

%% When a higher-priority consumer replaces the active consumer,
%% the demoted consumer should receive #{active => false} and the
%% promoted consumer should receive #{active => true}.
link_state_properties_priority_replacement_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Meta1 = #{link_state_properties => true, priority => 1},
    Meta2 = #{link_state_properties => true, priority => 2},
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, Meta1)}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    ?assertMatch(#{single_active_consumer_id := C1},
                 rabbit_fifo:overview(State1)),

    {State2, _} = credit(Config, CK1, ?LINE, 5, 0, false, State1),

    %% Add a higher-priority consumer which triggers replacement.
    {_State3, Effects} = run_log(Config, State2,
                                 [{CK2, make_checkout(C2, {auto, {credited, 0}}, Meta2)}]),
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 5,
                               available = 0, drain = false,
                               properties = #{active := false}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag1,
                Effects),
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 0,
                               available = 0, drain = false,
                               properties = #{active := true}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag2,
                Effects),
    ok.

%% With competing consumer strategy, credit_reply should contain
%% a properties map signalling that consumers are active.
link_state_properties_competing_strategy_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                        "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => false}),
    Self = self(),
    CK1 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [{CK1, make_checkout({<<"ctag1">>, Self},
                                   {auto, {credited, 0}}, Meta)}],
    {State1, _} = run_log(Config, State0, Entries),

    {_State2, Effects} = credit(Config, CK1, ?LINE, 10, 0, false, State1),
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = <<"ctag1">>, delivery_count = 0,
                               credit = 10, available = 0, drain = false,
                               properties = #{active := true}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self,
                Effects),
    ok.

%% Verify that snapshot_installed generates 7-tuple credit_reply effects
%% with the correct active flag when link_state_properties is enabled.
link_state_properties_snapshot_installed_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r(
                                       "/", queue, atom_to_binary(?FUNCTION_NAME)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    Self = self(),
    Ctag1 = <<"ctag1">>,
    Ctag2 = <<"ctag2">>,
    C1 = {Ctag1, Self},
    C2 = {Ctag2, Self},
    CK1 = ?LINE,
    CK2 = ?LINE,
    Meta = #{link_state_properties => true},
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, Meta)},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, Meta)}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    {State2, _} = credit(Config, CK1, ?LINE, 5, 0, false, State1),
    {State3, _} = credit(Config, CK2, ?LINE, 10, 0, false, State2),

    SnapshotMeta = #{index => 100, term => 1},
    OldMeta = #{index => 50, term => 1},
    Effects = rabbit_fifo:snapshot_installed(SnapshotMeta, State3, OldMeta, State0),

    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 5,
                               available = 0, drain = false,
                               properties = #{active := true}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag1,
                Effects),
    ?ASSERT_EFF({send_msg, Pid,
                 #credit_reply{ctag = Ctag, delivery_count = 0, credit = 10,
                               available = 0, drain = false,
                               properties = #{active := false}},
                 ?DELIVERY_SEND_MSG_OPTS},
                Pid =:= Self andalso Ctag =:= Ctag2,
                Effects),
    ok.

enq_enq_deq_test(C) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(C, 1, 1, first, test_init(test)),
    {State2, _} = enq(C, 2, 2, second, State1),
    % get returns a reply value
    {_State3, _,
     [{log, [1], _Fun},
      {monitor, _, _}]} =
        apply(meta(C, 3), make_checkout(Cid, {dequeue, unsettled}, #{}),
              State2),
    ok.

enq_enq_deq_deq_settle_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(test)),
    {State2, _} = enq(Config, 2, 2, second, State1),
    % get returns a reply value
    {State3, '$ra_no_reply',
     [{log, [1], _},
      {monitor, _, _}]} =
        apply(meta(Config, 3), make_checkout(Cid, {dequeue, unsettled}, #{}),
              State2),
    {State4, {dequeue, empty}} =
        apply(meta(Config, 4), make_checkout(Cid, {dequeue, unsettled}, #{}),
              State3),

    {State, _} = settle(Config, Cid, ?LINE, 0, State4),

    ?assertMatch(#{num_consumers := 0}, rabbit_fifo:overview(State)),
    ok.

enq_enq_checkout_get_settled_test(Config) ->
    Cid = {?FUNCTION_NAME, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(test)),
    % get returns a reply value
    {State2, _, Effs} =
        apply(meta(Config, 3), make_checkout(Cid, {dequeue, settled}, #{}),
              State1),
    ?ASSERT_EFF({log, [1], _}, Effs),
    ?assertEqual(0, rabbit_fifo:query_messages_total(State2)),
    ok.

checkout_get_empty_test(Config) ->
    Cid = {?FUNCTION_NAME, self()},
    State0 = test_init(test),
    {State, {dequeue, empty}, _} = checkout(Config, ?LINE, Cid,
                                            {dequeue, unsettled}, State0),
    ?assertMatch(#{num_consumers := 0}, rabbit_fifo:overview(State)),
    ok.

untracked_enq_deq_test(Config) ->
    Cid = {?FUNCTION_NAME, self()},
    State0 = test_init(test),
    {State1, _, _} = apply(meta(Config, 1),
                           rabbit_fifo:make_enqueue(undefined, undefined, first),
                           State0),
    {_State2, _, Effs} =
        apply(meta(Config, 3), make_checkout(Cid, {dequeue, settled}, #{}), State1),
    ?ASSERT_EFF({log, [1], _}, Effs),
    ok.

untracked_enq_old_deq_test(Config) ->
    Cid = {?FUNCTION_NAME, self()},
    State0 = test_init(test),
    {State1, _, _} = apply(meta(Config, 1),
                           rabbit_fifo:make_enqueue_old(undefined, undefined,
                                                        first),
                           State0),
    {_State2, _, Effs} =
        apply(meta(Config, 3), make_checkout(Cid, {dequeue, settled}, #{}), State1),
    ?ASSERT_EFF({log, [1], _}, Effs),
    ok.

enq_expire_deq_test(C) ->
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>),
             msg_ttl => 0},
    S0 = rabbit_fifo:init(Conf),
    Msg = #basic_message{content = #content{properties = #'P_basic'{},
                                            payload_fragments_rev = []}},
    {S1, ok, _} = apply(meta(C, 1, 100, {notify, 1, self()}),
                        rabbit_fifo:make_enqueue(self(), 1, Msg), S0),
    Cid = {?FUNCTION_NAME, self()},
    {_S2, {dequeue, empty}, Effs} =
        apply(meta(C, 2, 101), make_checkout(Cid, {dequeue, unsettled}, #{}), S1),
    ?ASSERT_EFF({mod_call, rabbit_global_counters, messages_dead_lettered,
                 [expired, rabbit_quorum_queue, disabled, 1]}, Effs),
    ok.

enq_expire_enq_deq_test(Config) ->
    S0 = test_init(test),
    %% Msg1 and Msg2 get enqueued in the same millisecond,
    %% but only Msg1 expires immediately.
    Msg1 = mc_amqpl:from_basic_message(
             #basic_message{routing_keys = [<<"">>],
                            exchange_name = #resource{name = <<"x">>,
                                                      kind = exchange,
                                                      virtual_host = <<"v">>},
                            content = #content{properties = #'P_basic'{
                                                               expiration = <<"0">>},
                                               payload_fragments_rev = [<<"msg1">>]}}),
    Enq1 = rabbit_fifo:make_enqueue(self(), 1, Msg1),
    Idx1 = ?LINE,
    {S1, ok, _} = apply(meta(Config, Idx1, 100, {notify, 1, self()}), Enq1, S0),
    Msg2 = #basic_message{content = #content{properties = #'P_basic'{},
                                             % class_id = 60,
                                             payload_fragments_rev = [<<"msg2">>]}},
    Enq2 = rabbit_fifo:make_enqueue(self(), 2, Msg2),
    Idx2 = ?LINE,
    {S2, ok, _} = apply(meta(Config, Idx2, 100, {notify, 2, self()}), Enq2, S1),
    Cid = {?FUNCTION_NAME, self()},
    {_S3, _, Effs} =
        apply(meta(Config, ?LINE, 101), make_checkout(Cid, {dequeue, unsettled}, #{}), S2),
    {log, [Idx2], Fun} = get_log_eff(Effs),
    [{reply, _From,
      {wrap_reply, {dequeue, {_MsgId, _HeaderMsg}, ReadyMsgCount}}}] = Fun([Enq2]),
    ?assertEqual(0, ReadyMsgCount).

enq_expire_deq_enq_enq_deq_deq_test(Config) ->
    S0 = test_init(test),
    Msg1 = #basic_message{content =
                          #content{properties = #'P_basic'{expiration = <<"0">>},
                                   payload_fragments_rev = [<<"msg1">>]}},
    {S1, ok, _} = apply(meta(Config, 1, 100, {notify, 1, self()}),
                        rabbit_fifo:make_enqueue(self(), 1, Msg1), S0),
    {S2, {dequeue, empty}, _} = apply(meta(Config, 2, 101),
                                      make_checkout({c1, self()},
                                                    {dequeue, unsettled}, #{}), S1),
    {S3, _} = enq(Config, 3, 2, msg2, S2),
    {S4, _} = enq(Config, 4, 3, msg3, S3),
    {S5, '$ra_no_reply',
     [{log, [3], _},
      {monitor, _, _} | _]} =
        apply(meta(Config, 5), make_checkout({c2, self()}, {dequeue, unsettled}, #{}), S4),
    {_S6, '$ra_no_reply',
     [{log, [4], _},
      {monitor, _, _} | _]} =
        apply(meta(Config, 6), make_checkout({c3, self()}, {dequeue, unsettled}, #{}), S5),
    ok.

checkout_enq_settle_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, #{key := CKey,
               next_msg_id := NextMsgId},
     [{monitor, _, _} | _]} = checkout(Config, ?LINE, Cid, 1, test_init(test)),
    {State2, Effects0} = enq(Config, 2, 1,  first, State1),
    ?ASSERT_EFF({send_msg, _, {delivery, _, [{0, {_, first}}]}, _}, Effects0),
    {State3, _} = enq(Config, 3, 2, second, State2),
    {_, _Effects} = settle(Config, CKey, 4, NextMsgId, State3),
    ok.

duplicate_enqueue_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    MsgSeq = 1,
    {State1, [ {monitor, _, _} | _]} = check_n(Config, Cid, 5, 5, test_init(test)),
    {State2, Effects2} = enq(Config, 2, MsgSeq, first, State1),
    ?ASSERT_EFF({send_msg, _, {delivery, _, [{_, {_, first}}]}, _}, Effects2),
    {_State3, Effects3} = enq(Config, 3, MsgSeq, first, State2),
    ?ASSERT_NO_EFF({log_ext, [_], _, _}, Effects3),
    ok.

return_test(Config) ->
    Cid = {<<"cid">>, self()},
    Cid2 = {<<"cid2">>, self()},
    {State0, _} = enq(Config, 1, 1, msg, test_init(test)),
    {State1, #{key := C1Key,
               next_msg_id := MsgId}, _} = checkout(Config, ?LINE, Cid, 1, State0),
    {State2, #{key := C2Key}, _} = checkout(Config, ?LINE, Cid2, 1, State1),
    {State3, _, _} = apply(meta(Config, 4),
                           rabbit_fifo:make_return(C1Key, [MsgId]), State2),
    ?assertMatch(#{C1Key := #consumer{checked_out = C1}}
                   when map_size(C1) == 0, State3#rabbit_fifo.consumers),
    ?assertMatch(#{C2Key := #consumer{checked_out = C2}}
                   when map_size(C2) == 1, State3#rabbit_fifo.consumers),
    ok.

return_multiple_test(Config) ->
    Cid = {<<"cid">>, self()},
    I1 = ?LINE,
    I2 = ?LINE,
    I3 = ?LINE,
    {State0, _} = enq(Config, I1, 1, first, test_init(?FUNCTION_NAME)),
    {State1, _} = enq(Config, I2, 2, second, State0),
    {State2, _} = enq(Config, I3, 3, third, State1),

    {State3,
     #{key := CKey,
       next_msg_id := NextMsgId},
     Effects0} = checkout(Config, ?LINE, Cid, 3, State2),
    % ct:pal("Effects0 ~p", [Effects0]),
    ?ASSERT_EFF({log_ext, [Idx1, Idx2, Idx3], _Fun, _Local},
                Idx1 == I1 andalso
                Idx2 == I2 andalso
                Idx3 == I3, Effects0),

    {_State, _, Effects1} = apply(meta(Config, ?LINE),
                                  rabbit_fifo:make_return(
                                    CKey,
                                    %% Return messages in following order: 3, 1, 2
                                    [NextMsgId + 2, NextMsgId, NextMsgId + 1]),
                                  State3),
    %% We expect messages to be re-delivered in the same order in which we previously returned.
    ?ASSERT_EFF({log_ext, [Idx3, Idx1, Idx2], _Fun, _Local},
                Idx1 == I1 andalso
                Idx2 == I2 andalso
                Idx3 == I3,
                Effects1),
    ok.

return_repeated_msg_id_test(C) ->
    Cid = {<<"one">>, self()},
    {S1, #{key := CKey}, _} = checkout(C, ?LINE, Cid, 2,
                                       test_init(?FUNCTION_NAME)),
    {S2, _} = enq(C, ?LINE, 1, first, S1),
    {S3, _, _} = apply(meta(C, ?LINE),
                       rabbit_fifo:make_return(CKey, [0, 0]), S2),
    ?assertMatch(#{CKey := #consumer{credit = 1,
                                     checked_out = #{1 := _}}},
                 S3#rabbit_fifo.consumers),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S3)),
    ?assertEqual(1, lqueue:len(S3#rabbit_fifo.returns) +
                    rabbit_fifo:query_messages_checked_out(S3)),
    ok.

return_repeated_msg_id_after_cancel_test(C) ->
    Cid = {<<"one">>, self()},
    {S1, #{key := CKey}, _} = checkout(C, ?LINE, Cid, 2,
                                       test_init(?FUNCTION_NAME)),
    {S2, _} = enq(C, ?LINE, 1, first, S1),
    {S3, _, _} = apply(meta(C, ?LINE), make_checkout(Cid, cancel, #{}), S2),
    {S4, _, _} = apply(meta(C, ?LINE),
                       rabbit_fifo:make_return(CKey, [0, 0]), S3),
    ?assertEqual(#{}, S4#rabbit_fifo.consumers),
    ?assertEqual(1, rabbit_fifo:query_messages_ready(S4)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S4)),
    ok.

return_dequeue_delivery_limit_test(C) ->
    %% now tests that more returns than the delivery limit _does _not_
    %% cause the message to be removed
    Init = init(#{name => test,
                  queue_resource => rabbit_misc:r("/", queue,
                                                  atom_to_binary(test, utf8)),
                  delivery_limit => 1}),
    {State0, _} = enq(C, 1, 1, msg, Init),

    Cid = {<<"cid">>, self()},
    Cid2 = {<<"cid2">>, self()},

    Msg = rabbit_fifo:make_enqueue(self(), 1, msg),
    {State1, {MsgId1, _}} = deq(C, ?LINE, Cid, unsettled, Msg, State0),
    % debugger:start(),
    % int:i(rabbit_fifo),
    % int:break(rabbit_fifo, 1914),
    {State2, _, _} = apply(meta(C, ?LINE), rabbit_fifo:make_return(Cid, [MsgId1]),
                           State1),

    ct:pal("State2 ~p", [State2]),
    {State3, {MsgId2, _}} = deq(C, ?LINE, Cid2, unsettled, Msg, State2),
    {State4, _, _} = apply(meta(C, ?LINE), rabbit_fifo:make_return(Cid2, [MsgId2]),
                           State3),
    ?assertMatch(#{num_messages := 1}, rabbit_fifo:overview(State4)),
    ok.

return_non_existent_test(Config) ->
    Cid = {<<"cid">>, self()},
    {State0, _} = enq(Config, 1, 1, second, test_init(test)),
    % return non-existent, check it doesn't crash
    {_State2, _} = apply(meta(Config, 3), rabbit_fifo:make_return(Cid, [99]), State0),
    ok.

return_checked_out_test(Config) ->
    Cid = {<<"cid">>, self()},
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    {State1, #{key := CKey,
               next_msg_id := MsgId}, Effects1} =
        checkout(Config, ?LINE, Cid, 1, State0),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects1),
    % returning immediately checks out the same message again
    {_State, ok, Effects2} =
        apply(meta(Config, 3), rabbit_fifo:make_return(CKey, [MsgId]), State1),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects2),
    ok.

return_checked_out_limit_test(Config) ->
    Cid = {<<"cid">>, self()},
    Init = init(#{name => test,
                  queue_resource => rabbit_misc:r("/", queue,
                                                  atom_to_binary(test, utf8)),
                  release_cursor_interval => 0,
                  max_in_memory_length => 0,
                  delivery_limit => 1}),
    Msg1 = rabbit_fifo:make_enqueue(self(), 1, first),
    {State0, _} = enq(Config, 1, 1, Msg1, Init),
    {State1, #{key := CKey,
               next_msg_id := MsgId}, Effects1} =
        checkout(Config, ?LINE, Cid, 1, State0),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects1),
    % returning immediately checks out the same message again
    {State2, ok, Effects2} =
        apply(meta(Config, 3), rabbit_fifo:make_return(CKey, [MsgId]), State1),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects2),

    {#rabbit_fifo{} = State, ok, _} =
        apply(meta(Config, 4), rabbit_fifo:make_return(Cid, [MsgId + 1]), State2),
    ?assertEqual(1, rabbit_fifo:query_messages_total(State)),
    ok.

return_checked_out_acquired_limit_test(Config) ->
    Cid = {<<"cid">>, self()},
    Init = init(#{name => test,
                  queue_resource => rabbit_misc:r("/", queue,
                                                  atom_to_binary(test, utf8)),
                  delivery_limit => -1,
                  acquired_limit => 1}),
    {State0, _} = enq(Config, 1, 1, first, Init),
    {State1, #{key := CKey,
               next_msg_id := MsgId}, _} =
        checkout(Config, ?LINE, Cid, 1, State0),
    {State2, ok, Effects2} =
        apply(meta(Config, 3), rabbit_fifo:make_return(CKey, [MsgId]), State1),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects2),
    [{_, {_, #{acquired_count := 1}}}] =
        rabbit_fifo:get_checked_out(CKey, MsgId + 1, MsgId + 1, State2),
    {State, ok, _} =
        apply(meta(Config, 4), rabbit_fifo:make_return(CKey, [MsgId + 1]), State2),
    ?assertEqual(0, rabbit_fifo:query_messages_total(State)),
    ok.

acquired_limit_config_test(Config) ->
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    S0 = init(Conf),
    ?assertMatch(#{config := #{acquired_limit := undefined}},
                 rabbit_fifo:overview(S0)),
    {S1, ok, _} = apply(meta(Config, 1),
                        rabbit_fifo:make_update_config(Conf#{acquired_limit => 3}),
                        S0),
    ?assertMatch(#{config := #{acquired_limit := 3}},
                 rabbit_fifo:overview(S1)),
    {S2, ok, _} = apply(meta(Config, 2), rabbit_fifo:make_update_config(Conf), S1),
    ?assertMatch(#{config := #{acquired_limit := undefined}},
                 rabbit_fifo:overview(S2)),
    ok.

down_checked_out_limit_test(Config) ->
    Cid = {<<"cid">>, self()},
    Init = init(#{name => test,
                  queue_resource => rabbit_misc:r("/", queue,
                                                  atom_to_binary(test, utf8)),
                  release_cursor_interval => 0,
                  max_in_memory_length => 0,
                  delivery_limit => 1}),
    Msg1 = rabbit_fifo:make_enqueue(self(), 1, first),
    {State0, _} = enq(Config, 1, 1, Msg1, Init),
    {State1, #{key := _,
               next_msg_id := _C1MsgId}, Effects1} =
        checkout(Config, ?LINE, Cid, 1, State0),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects1),
    % returning immediately checks out the same message again
    {State2, ok, _Effects2} =
        apply(meta(Config, 3), {down, self(), error}, State1),

    {State3, #{key := _,
               next_msg_id := _C2MsgId}, Effects3} =
        checkout(Config, ?LINE, Cid, 1, State2),
    ?ASSERT_EFF({log_ext, [1], _Fun, _Local}, Effects3),

    {State4, ok, _Effects4} =
        apply(meta(Config, ?LINE), {down, self(), error}, State3),
    % {#rabbit_fifo{} = State, ok, _} =
    %     apply(meta(Config, 4), rabbit_fifo:make_return(Cid, [MsgId + 1]), State2),
    State = State4,
    ?assertEqual(0, rabbit_fifo:query_messages_total(State)),
    ok.

return_auto_checked_out_test(Config) ->
    Cid = {<<"cid">>, self()},
    {State00, _} = enq(Config, 1, 1, first, test_init(test)),
    {State0, _} = enq(Config, 2, 2, second, State00),
    % it first active then inactive as the consumer took on but cannot take
    % any more
    {State1, #{key := CKey,
               next_msg_id := MsgId},
     [_Monitor,
      {log_ext, [1], _Fun1, _} ]} = checkout(Config, ?LINE, Cid, 1, State0),
    % return should include another delivery
    {State2, _, Effects} = apply(meta(Config, 3),
                                  rabbit_fifo:make_return(CKey, [MsgId]), State1),
    [{log_ext, [1], _Fun2, _} | _] = Effects,

    MsgId2 = MsgId+1,
    [{_MsgId2, {_, #{acquired_count := 1}}}]
        = rabbit_fifo:get_checked_out(CKey, MsgId2, MsgId2, State2),

    %% a down does not increment the return_count
    {State3, _, _} = apply(meta(Config, ?LINE), {down, self(), noproc}, State2),

    {State4, #{key := CKey2,
                next_msg_id := MsgId3},
     [_, {log_ext, [1], _Fun3, _} ]} = checkout(Config, ?LINE, Cid, 1, State3),

    [{_, {_, #{delivery_count := 1,
               acquired_count := 2}}}]
        = rabbit_fifo:get_checked_out(CKey2, MsgId3, MsgId3, State4),
    ok.

requeue_test(Config) ->
    Cid = {<<"cid">>, test_util:fake_pid(n1@banana)},
    Msg1 = rabbit_fifo:make_enqueue(self(), 1, first),
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    % it first active then inactive as the consumer took on but cannot take
    % any more
    {State1, #{key := CKey,
               next_msg_id := MsgId},
     [_Monitor,
      {log_ext, [1], _Fun, _}]} = checkout(Config, ?LINE, Cid, 1, State0),

    [{MsgId, {H1, _}}] = rabbit_fifo:get_checked_out(CKey, MsgId, MsgId, State1),

    [{append, Requeue, _}] = rabbit_fifo:make_requeue(CKey, {notify, 1, self()},
                                                      [{MsgId, 1, H1, Msg1}], []),
    {State2, _, Effects} = apply(meta(Config, 3), Requeue, State1),
    [{log_ext, [_], _Fun2, _} | _] = Effects,

    %%
    NextMsgId = MsgId + 1,
    [{_MsgId2, {_RaftIdx, #{acquired_count := 1}}}] =
        rabbit_fifo:get_checked_out(CKey, NextMsgId , NextMsgId, State2),
    ok.

cancelled_checkout_empty_queue_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, #{key := _CKey,
               next_msg_id := _NextMsgId}, _} =
        checkout(Config, ?LINE, Cid, 1, test_init(test)),%% prefetch of 1
    % cancelled checkout should clear out service_queue also, else we'd get a
    % build up of these
    {State2, _, _Effects} = apply(meta(Config, 3),
                                  make_checkout(Cid, cancel, #{}), State1),
    ?assertEqual(0, map_size(State2#rabbit_fifo.consumers)),
    ?assertEqual(0, priority_queue:len(State2#rabbit_fifo.service_queue)),
    ok.

cancelled_checkout_out_test(Config) ->
    Cid = {<<"cid">>, self()},
    {State00, _} = enq(Config, 1, 1, first, test_init(test)),
    {State0, _} = enq(Config, 2, 2, second, State00),
    {State1, #{key := CKey,
               next_msg_id := NextMsgId}, _} =
        checkout(Config, ?LINE, Cid, 1, State0),%% prefetch of 1
    % cancelled checkout should not return pending messages to queue
    {State2, _, _} = apply(meta(Config, 4),
                           rabbit_fifo:make_checkout(Cid, cancel, #{}), State1),
    ?assertEqual(1, rabbit_fifo_pq:len(State2#rabbit_fifo.messages)),
    ?assertEqual(0, lqueue:len(State2#rabbit_fifo.returns)),
    ?assertEqual(0, priority_queue:len(State2#rabbit_fifo.service_queue)),

    {State3, {dequeue, empty}} =
        apply(meta(Config, 5), make_checkout(Cid, {dequeue, settled}, #{}), State2),
    %% settle
    {State4, ok, _} =
        apply(meta(Config, 6), rabbit_fifo:make_settle(CKey, [NextMsgId]), State3),

    {_State, _, [{log, [2], _Fun} | _]} =
        apply(meta(Config, 7), make_checkout(Cid, {dequeue, settled}, #{}), State4),
    ok.

down_with_noproc_consumer_returns_unsettled_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State0, _} = enq(Config, 1, 1, second, test_init(test)),
    {State1, #{key := CKey},
     [{monitor, process, Pid} | _]} = checkout(Config, ?LINE, Cid, 1, State0),
    {State2, _, _} = apply(meta(Config, 3), {down, Pid, noproc}, State1),
    {_State, #{key := CKey2}, Effects} = checkout(Config, ?LINE, Cid, 1, State2),
    ?assertNotEqual(CKey, CKey2),
    ?ASSERT_EFF({monitor, process, _}, Effects),
    ok.

removed_consumer_returns_unsettled_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State0, _} = enq(Config, 1, 1, second, test_init(test)),
    {State1, #{key := CKey},
     [{monitor, process, _Pid} | _]} =
        checkout(Config, ?LINE, Cid, 1, State0),
    Remove = rabbit_fifo:make_checkout(Cid, remove, #{}),
    {State2, _, _} = apply(meta(Config, 3), Remove, State1),
    {_State, #{key := CKey2}, Effects} = checkout(Config, ?LINE, Cid, 1, State2),
    ?assertNotEqual(CKey, CKey2),
    ?ASSERT_EFF({monitor, process, _}, Effects),
    ok.

cancelled_down_with_noconnection_comes_back_test(Config) ->
    R = rabbit_misc:r("/", queue, atom_to_binary(?FUNCTION_NAME, utf8)),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {?LINE, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, {_, C2Pid} = C2} = {?LINE, {?LINE_B, test_util:fake_pid(n2)}},
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     {CK2, make_checkout(C2, {auto, {credited, 0}}, #{})},
     {?LINE, rabbit_fifo:make_credit(CK2, 1, 0, false)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         credit = 1},
                                        CK2 := #consumer{status = up,
                                                         credit = 1}}}),
     {?LINE, rabbit_fifo:make_enqueue(self(), 1, one)},
     {?LINE, rabbit_fifo:make_enqueue(self(), 2, two)},
     {?LINE, make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = cancelled,
                                                         credit = 0},
                                        CK2 := #consumer{status = up,
                                                         credit = 0}}}),
     {?LINE, {down, C1Pid, noconnection}},
     {?LINE, {down, C2Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, cancelled},
                                             credit = 0},
                            CK2 := #consumer{status = {suspected_down, up},
                                             credit = 0}}}),
     {?LINE, {nodeup, node(C1Pid)}},
     {?LINE, {nodeup, node(C2Pid)}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = cancelled,
                                             credit = 0},
                            CK2 := #consumer{status = up,
                                             credit = 0}}})
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

down_with_noconnection_marks_suspect_and_node_is_monitored_test(Config) ->
    Pid = spawn(fun() -> ok end),
    Cid = {?FUNCTION_NAME_B, Pid},
    Self = self(),
    Node = node(Pid),
    {State0, Effects0} = enq(Config, 1, 1, second, test_init(test)),
    ?ASSERT_EFF({monitor, process, P}, P =:= Self, Effects0),
    {State1, #{key := CKey}, Effects1} = checkout(Config, ?LINE, Cid, 1, State0),
    #consumer{credit = 0,
             checked_out = CH1} = maps:get(CKey, State1#rabbit_fifo.consumers),
    ?assertMatch(#{0 := _}, CH1),
    ?ASSERT_EFF({monitor, process, P}, P =:= Pid, Effects1),
    % monitor both enqueuer and consumer
    % because we received a noconnection we now need to monitor the node
    {State1b, _, _} = apply(meta(Config, ?LINE), {down, Self, noconnection}, State1),
    {State2, _, Effs} = apply(meta(Config, ?LINE), {down, Pid, noconnection}, State1b),
    ?ASSERT_EFF({timer, {consumer_disconnected_timeout, K}, _Timeout}, K == CKey, Effs),
    Node = node(),
    ?ASSERT_EFF({monitor, node, N}, N == Node , Effs),

    #consumer{credit = 0,
              checked_out = CH1,
              status = {suspected_down, up}} = maps:get(CKey, State2#rabbit_fifo.consumers),

    %% test enter_state(leader, to ensure that the consumer_disconnected_timeout events

    % when the node comes up we need to retry the process monitors for the
    % disconnected processes
    {State3, _, Effects3} = apply(meta(Config, ?LINE), {nodeup, Node}, State2),
    #consumer{status = up,
              credit = 0,
              checked_out = CH1} = maps:get(CKey, State3#rabbit_fifo.consumers),
    % try to re-monitor the suspect process
    ?ASSERT_EFF({monitor, process, P}, P =:= Pid, Effects3),
    ?ASSERT_EFF({monitor, process, P}, P =:= Self, Effects3),
    %% consumer proc is prodded to resend any pending commands that might
    %% have been dropped during the disconnection
    ?ASSERT_EFF({send_msg, CPid, leader_change, ra_event}, CPid == Pid, Effects3),

    %% ALTERNATIVE PATH
    %% the node does not come back before the timeout

    {State4, _, []} = apply(meta(Config, ?LINE),
                            {timeout, {consumer_disconnected_timeout, CKey}},
                            State2),
    #consumer{status = {suspected_down, up},
              credit = 1,
              checked_out = CH2} = maps:get(CKey, State4#rabbit_fifo.consumers),
    ?assertEqual(#{}, CH2),
    ok.

down_with_noproc_enqueuer_is_cleaned_up_test(Config) ->
    State00 = test_init(test),
    Pid = spawn(fun() -> ok end),
    {State0, _, Effects0} = apply(meta(Config, 1, ?LINE, {notify, 1, Pid}),
                                  rabbit_fifo:make_enqueue(Pid, 1, first), State00),
    ?ASSERT_EFF({monitor, process, _}, Effects0),
    {State1, _, _} = apply(meta(Config, 3), {down, Pid, noproc}, State0),
    % ensure there are no enqueuers
    ?assert(0 =:= maps:size(State1#rabbit_fifo.enqueuers)),
    ok.

discarded_message_without_dead_letter_handler_is_removed_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    {State1, #{key := CKey,
               next_msg_id := MsgId}, Effects1} =
        checkout(Config, ?LINE, Cid, 10, State0),
    ?ASSERT_EFF({log_ext, [1], _Fun, _}, Effects1),
    {_State2, _, Effects2} = apply(meta(Config, 1),
                                   rabbit_fifo:make_discard(CKey, [MsgId]), State1),
    ?ASSERT_NO_EFF({log_ext, [1], _Fun, _}, Effects2),
    ok.

discarded_message_with_dead_letter_handler_emits_log_effect_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    State00 = init(#{name => test,
                     queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>),
                     max_in_memory_length => 0,
                     dead_letter_handler =>
                     {at_most_once, {somemod, somefun, [somearg]}}}),

    Mc = mk_mc(<<"first">>),
    Msg1 = rabbit_fifo:make_enqueue(self(), 1, Mc),
    {State0, _} = enq(Config, 1, 1, Mc, State00),
    {State1, #{key := CKey,
               next_msg_id := MsgId}, Effects1} =
        checkout(Config, ?LINE, Cid, 10, State0),
    ?ASSERT_EFF({log_ext, [1], _, _}, Effects1),
    {_State2, _, Effects2} = apply(meta(Config, 1),
                                   rabbit_fifo:make_discard(CKey, [MsgId]), State1),
    % assert mod call effect with appended reason and message
    % dlx still uses log effects
    {value, {log, [1], Fun}} = lists:search(fun (E) -> element(1, E) == log end,
                                            Effects2),
    [{mod_call, somemod, somefun, [somearg, rejected, [McOut]]}] = Fun([Msg1]),

    ?assertEqual(1, mc:get_annotation(acquired_count, McOut)),
    ?assertEqual(1, mc:get_annotation(delivery_count, McOut)),
    ok.

discard_repeated_msg_id_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    State00 = init(#{name => ?FUNCTION_NAME,
                     queue_resource => rabbit_misc:r("/", queue,
                                                     ?FUNCTION_NAME_B),
                     dead_letter_handler =>
                     {at_most_once, {somemod, somefun, [somearg]}}}),
    Mc = mk_mc(<<"first">>),
    {State0, _} = enq(Config, 1, 1, Mc, State00),
    {State1, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, ?LINE, Cid, 10, State0),
    {State2, _, Effects} =
        apply(meta(Config, ?LINE),
              rabbit_fifo:make_discard(CKey, [MsgId, MsgId]), State1),
    ?assertMatch([{log, [1], _}],
                 [E || E <- Effects, element(1, E) == log]),
    ?assertEqual(0, rabbit_fifo:query_messages_total(State2)),
    ok.

%% rabbitmq/rabbitmq-server#18534
dead_letter_missing_log_entry_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    State00 = init(#{name => test,
                     queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>),
                     dead_letter_handler =>
                     {at_most_once, {somemod, somefun, [somearg]}}}),
    Mc = mk_mc(<<"first">>),
    {State0, _} = enq(Config, 1, 1, Mc, State00),
    {State1, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, ?LINE, Cid, 10, State0),
    {_State2, _, Effects2} = apply(meta(Config, 2),
                                   rabbit_fifo:make_discard(CKey, [MsgId]), State1),
    {log, [1], Fun} = get_log_eff(Effects2),
    ?assertError({missing_log_entries, #{requested := [1], read := 0}}, Fun([])),
    ok.

exec_read_missing_log_entry_test(_Config) ->
    ReadPlan = {read_plan, "dir", #{}, []},
    ?assertError({missing_log_entries, #{missing := [7]}},
                 rabbit_fifo:exec_read(undefined, ReadPlan,
                                       [{0, ?MSG(7, #{size => 1})}])),
    ok.

discard_after_cancel_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    {State1, #{key := _CKey,
               next_msg_id := MsgId}, _Effects1} =
        checkout(Config, ?LINE, Cid, 10, State0),
    {State2, _, _} = apply(meta(Config, ?LINE),
                           rabbit_fifo:make_checkout(Cid, cancel, #{}), State1),
    {State, _, _} = apply(meta(Config, ?LINE),
                          rabbit_fifo:make_discard(Cid, [MsgId]), State2),
    ct:pal("State ~p", [State]),
    ok.

enqueued_msg_with_delivery_count_test(Config) ->
    State00 = init(#{name => test,
                     queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>),
                     max_in_memory_length => 0,
                     dead_letter_handler =>
                     {at_most_once, {somemod, somefun, [somearg]}}}),
    Mc = mc:set_annotation(delivery_count, 2, mk_mc(<<"first">>)),
    {#rabbit_fifo{messages = Msgs}, _} = enq(Config, 1, 1, Mc, State00),
    ?assertMatch(?MSG(_, #{delivery_count := 2}), rabbit_fifo_pq:get(Msgs)),
    ok.

get_log_eff(Effs) ->
    {value, Log} = lists:search(fun (E) -> element(1, E) == log end, Effs),
    Log.

get_log_ext_eff(Effs) ->
    {value, Log} = lists:search(fun (E) -> element(1, E) == log_ext end, Effs),
    Log.

mixed_send_msg_and_log_effects_are_correctly_ordered_test(Config) ->
    Cid = {cid(?FUNCTION_NAME), self()},
    State00 = init(#{name => test,
                     queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>),
                     max_in_memory_length =>1,
                     dead_letter_handler =>
                     {at_most_once,
                      {somemod, somefun, [somearg]}}}),
    %% enqueue two messages
    {State0, _} = enq(Config, 1, 1, first, State00),
    {State1, _} = enq(Config, 2, 2, snd, State0),

    {State2, _, Effects1} = checkout(Config, ?LINE, Cid, 10, State1),
    {log_ext, [1, 2], _Fun, _} = get_log_ext_eff(Effects1),

    [{0,{_, 0}},{1,{_, 0}}] = rabbit_fifo:get_checked_out(Cid, 0, 1, State2),
    %% in this case we expect no send_msg effect as any in memory messages
    %% should be weaved into the send_msg effect emitted by the log effect
    %% later. hence this is all we can assert on
    %% as we need to send message is in the correct order to the consuming
    %% channel or the channel may think a message has been lost in transit
    ?ASSERT_NO_EFF({send_msg, _, _, _}, Effects1),
    ok.

tick_test(Config) ->
    Cid = {<<"c">>, self()},
    Cid2 = {<<"c2">>, self()},

    Msg1 = rabbit_fifo:make_enqueue(self(), 1, <<"fst">>),
    Msg2 = rabbit_fifo:make_enqueue(self(), 2, <<"snd">>),
    {S0, _} = enq(Config, 1, 1, <<"fst">>, test_init(?FUNCTION_NAME)),
    {S1, _} = enq(Config, 2, 2, <<"snd">>, S0),
    {S2, {MsgId, _}} = deq(Config, 3, Cid, unsettled, Msg1, S1),
    {S3, {_, _}} = deq(Config, 4, Cid2, unsettled, Msg2, S2),
    {S4, _, _} = apply(meta(Config, 5), rabbit_fifo:make_return(Cid, [MsgId]), S3),

    [{aux, {handle_tick,
            [#resource{},
             #{config := #{name := ?FUNCTION_NAME},
               num_consumers := 1,
               num_checked_out := 1,
               num_ready_messages := 1,
               num_messages := 2,
               enqueue_message_bytes := 3,
               checkout_message_bytes := 3,
               num_discarded := 0},
             [_Node]
            ]}}] = rabbit_fifo:tick(1, S4),
    ok.


delivery_query_returns_deliveries_test(Config) ->
    Tag = atom_to_binary(?FUNCTION_NAME, utf8),
    Cid = {Tag, self()},
    CKey = ?LINE,
    Entries = [
                {CKey, make_checkout(Cid, {auto, {simple_prefetch, 5}}, #{})},
                {?LINE, rabbit_fifo:make_enqueue(self(), 1, one)},
                {?LINE, rabbit_fifo:make_enqueue(self(), 2, two)},
                {?LINE, rabbit_fifo:make_enqueue(self(), 3, tre)},
                {?LINE, rabbit_fifo:make_enqueue(self(), 4, for)}
              ],
    {State, _Effects} = run_log(Config, test_init(help), Entries),
    % 3 deliveries are returned
    [{0, {_, _}}] = rabbit_fifo:get_checked_out(CKey, 0, 0, State),
    [_, _, _] = rabbit_fifo:get_checked_out(Cid, 1, 3, State),
    ok.

duplicate_delivery_test(Config) ->
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    {#rabbit_fifo{messages = Messages} = State, _} =
        enq(Config, 2, 1, first, State0),
    ?assertEqual(1, rabbit_fifo:query_messages_total(State)),
    ?assertEqual(1, rabbit_fifo_pq:len(Messages)),
    ok.

state_enter_monitors_and_notifications_test(Config) ->
    Oth = spawn(fun () -> ok end),
    {State0, _} = enq(Config, 1, 1, first, test_init(test)),
    Cid = {<<"adf">>, self()},
    OthCid = {<<"oth">>, Oth},
    {State1, _, _} = checkout(Config, ?LINE, Cid, 1, State0),
    {State, _, _} = checkout(Config, ?LINE, OthCid, 1, State1),
    Self = self(),
    Effects = rabbit_fifo:state_enter(leader, State),

    %% monitor all enqueuers and consumers
    [{monitor, process, Self},
     {monitor, process, Oth}] =
        lists:filter(fun ({monitor, process, _}) -> true;
                         (_) -> false
                     end, Effects),
    [{send_msg, Self, leader_change, ra_event},
     {send_msg, Oth, leader_change, ra_event}] =
        lists:filter(fun ({send_msg, _, leader_change, ra_event}) -> true;
                         (_) -> false
                     end, Effects),
    ?ASSERT_EFF({monitor, process, _}, Effects),
    ok.

purge_test(Config) ->
    Cid = {<<"purge_test">>, self()},
    {State1, _} = enq(Config, 1, 1, first, test_init(test)),
    {State2, {purge, 1}, _} = apply(meta(Config, 2), rabbit_fifo:make_purge(), State1),
    {State3, _} = enq(Config, 3, 2, second, State2),
    % get returns a reply value
    {_State4, _, Effs} =
        apply(meta(Config, 4), make_checkout(Cid, {dequeue, unsettled}, #{}), State3),
    ?ASSERT_EFF({log, [3], _}, Effs),
    ok.

purge_with_checkout_test(Config) ->
    Cid = {<<"purge_test">>, self()},
    {State0, #{key := CKey}, _} = checkout(Config, ?LINE, Cid, 1,
                                           test_init(?FUNCTION_NAME)),
    {State1, _} = enq(Config, 2, 1, <<"first">>, State0),
    {State2, _} = enq(Config, 3, 2, <<"second">>, State1),
    %% assert message bytes are non zero
    ?assert(State2#rabbit_fifo.msg_bytes_checkout > 0),
    ?assert(State2#rabbit_fifo.msg_bytes_enqueue > 0),
    {State3, {purge, 1}, _} = apply(meta(Config, 2), rabbit_fifo:make_purge(), State2),
    ?assert(State2#rabbit_fifo.msg_bytes_checkout > 0),
    ?assertEqual(0, State3#rabbit_fifo.msg_bytes_enqueue),
    ?assertEqual(1, rabbit_fifo:query_messages_total(State3)),
    #consumer{checked_out = Checked} = maps:get(CKey, State3#rabbit_fifo.consumers),
    ?assertEqual(1, maps:size(Checked)),
    ok.

purge_dlx_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    dead_letter_handler => at_least_once,
                    max_in_memory_length => 0}),
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    {State3, #{key := CKey}, _} =
        checkout(Config, 3, Cid, {auto, {simple_prefetch, 2}}, State2),
    %% Discard one message to dead-letter it (at-least-once).
    %% Message IDs 0 and 1 are checked out; discard message 0.
    {State4, _, _} = apply(meta(Config, 4),
                           rabbit_fifo:make_discard(CKey, [0]),
                           State3),
    ?assertMatch(#{num_discarded := 1},
                 rabbit_fifo_dlx:overview(State4#rabbit_fifo.dlx)),
    %% Purge should clear the DLX discards queue too.
    %% 1 DLX message purged, 0 ready messages (the other is checked out).
    {State5, {purge, NumPurged}, _} =
        apply(meta(Config, 5), rabbit_fifo:make_purge(), State4),
    ?assertEqual(1, NumPurged),
    ?assertMatch(#{num_discarded := 0,
                   num_discard_checked_out := 0,
                   discard_message_bytes := 0,
                   discard_checkout_message_bytes := 0},
                 rabbit_fifo_dlx:overview(State5#rabbit_fifo.dlx)),
    ok.

cancelled_consumer_comes_back_after_noconnection_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => false}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     {?LINE , rabbit_fifo:make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = cancelled,
                                                         checked_out = Ch}}}
       when map_size(Ch) == 1),
     {?LINE, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, cancelled},
                                             checked_out = Ch}}}
       when map_size(Ch) == 1),
     %% node comes back
     {?LINE, {nodeup, n1@banana}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = cancelled,
                                             checked_out = Ch}}}
       when map_size(Ch) == 1)
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun (_) -> true end),

    ok.

down_noproc_returns_checked_out_in_order_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    %% enqueue 100
    S1 = lists:foldl(fun (Num, FS0) ->
                         {FS, _} = enq(Config, Num, Num, Num, FS0),
                         FS
                     end, S0, lists:seq(1, 100)),
    ?assertEqual(100, rabbit_fifo_pq:len(S1#rabbit_fifo.messages)),
    Cid = {<<"cid">>, self()},
    {S2, #{key := CKey}, _} = checkout(Config, ?LINE, Cid, 1000, S1),
    #consumer{checked_out = Checked} = maps:get(CKey, S2#rabbit_fifo.consumers),
    ?assertEqual(100, maps:size(Checked)),
    %% simulate down
    {S, _, _} = apply(meta(Config, 102), {down, self(), noproc}, S2),
    Returns = lqueue:to_list(S#rabbit_fifo.returns),
    ?assertEqual(100, length(Returns)),
    ?assertEqual(0, maps:size(S#rabbit_fifo.consumers)),
    %% validate returns are in order
    ?assertEqual(lists:sort(Returns), Returns),
    ok.

single_active_consumer_basic_get_test(Config) ->
    Cid = {?FUNCTION_NAME, self()},
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                        atom_to_binary(?FUNCTION_NAME, utf8)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    ?assertEqual(single_active, State0#rabbit_fifo.cfg#cfg.consumer_strategy),
    ?assertEqual(0, map_size(State0#rabbit_fifo.consumers)),
    {State1, _} = enq(Config, 1, 1, first, State0),
    {_State, {error, {unsupported, single_active_consumer}}} =
        apply(meta(Config, 2), make_checkout(Cid, {dequeue, unsettled}, #{}),
              State1),

    ok.

single_active_consumer_revive_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    Cid1 = {<<"one">>, self()},
    Cid2 = {<<"two">>, self()},
    {S1, #{key := CKey1}, _} = checkout(Config, ?LINE, Cid1, 1, S0),
    {S2, #{key := _CKey2}, _} = checkout(Config, ?LINE, Cid2, 1, S1),
    {S3, _} = enq(Config, 3, 1, first, S2),
    %% cancel the active consumer whilst it has a message pending
    {S4, _, _} = rabbit_fifo:apply(meta(Config, ?LINE),
                                   make_checkout(Cid1, cancel, #{}), S3),
    %% the revived consumer should have the original key
    {S5, #{key := CKey1}, _} = checkout(Config, ?LINE, Cid1, 1, S4),

    ?assertEqual(1, rabbit_fifo:query_messages_checked_out(S5)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S5)),
    Consumers = S5#rabbit_fifo.consumers,
    ?assertEqual(2, map_size(Consumers)),
    Up = maps:filter(fun (_, #consumer{status = Status}) ->
                             Status == up
                     end, Consumers),
    ?assertEqual(1, map_size(Up)),

    %% settle message and ensure it is handled correctly
    {S6, _} = settle(Config, CKey1, 6, 0, S5),
    ?assertEqual(0, rabbit_fifo:query_messages_checked_out(S6)),
    ?assertEqual(0, rabbit_fifo:query_messages_total(S6)),

    %% requeue message and check that is handled
    {S6b, _} = return(Config, CKey1, 6, 0, S5),
    ?assertEqual(1, rabbit_fifo:query_messages_checked_out(S6b)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S6b)),
    %%
    %% TOOD: test this but without the fallback consumer
    %%
    %%
    %%
    %% MULTI checkout should not result in multiple waiting
    ok.

single_active_consumer_revive_2_test(C) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    Cid1 = {<<"one">>, self()},
    {S1, #{key := CKey}, _} = checkout(C, ?LINE, Cid1, 1, S0),
    {S2, _} = enq(C, 3, 1, first, S1),
    %% cancel the active consumer whilst it has a message pending
    {S3, _, _} = rabbit_fifo:apply(meta(C, 4), make_checkout(Cid1, cancel, #{}), S2),
    {S4, #{key := CKey}, _} = checkout(C, ?LINE, Cid1, 5, S3),
    ?assertEqual(1, rabbit_fifo:query_consumer_count(S4)),
    ?assertEqual(0, length(rabbit_fifo:query_waiting_consumers(S4))),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S4)),
    ?assertEqual(1, rabbit_fifo:query_messages_checked_out(S4)),
    ok.

single_active_consumer_revive_higher_priority_test(C) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    Pid1 = test_util:fake_pid(node()),
    Cid1 = {<<"one">>, Pid1},
    Cid2 = {<<"two">>, self()},
    Checkout1 = make_checkout(Cid1, {auto, {simple_prefetch, 2}},
                              #{priority => 1}),
    {S1, {ok, #{key := CKey1}}, _} = apply(meta(C, ?LINE), Checkout1, S0),
    {S2, #{key := CKey2}, _} = checkout(C, ?LINE, Cid2, 2, S1),
    {S3, _} = enq(C, ?LINE, 1, first, S2),
    {S4, _, _} = apply(meta(C, ?LINE), make_checkout(Cid1, cancel, #{}), S3),
    ?assertMatch(#{CKey1 := #consumer{status = cancelled},
                   CKey2 := #consumer{status = up}},
                 S4#rabbit_fifo.consumers),
    {S5, {ok, #{key := CKey1,
                is_active := true,
                next_msg_id := 1,
                num_checked_out := 1}}, _} =
        apply(meta(C, ?LINE), Checkout1, S4),
    ?assertMatch(#{CKey1 := #consumer{status = up,
                                      cfg = #consumer_cfg{lifetime = auto},
                                      next_msg_id = 1,
                                      credit = 1,
                                      checked_out = #{0 := _}}} = Cons
                   when map_size(Cons) == 1,
                 S5#rabbit_fifo.consumers),
    ?assertMatch([{CKey2, _}], rabbit_fifo:query_waiting_consumers(S5)),
    ?assertEqual(1, rabbit_fifo:query_messages_checked_out(S5)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S5)),
    {S6, _} = enq(C, ?LINE, 2, second, S5),
    ?assertMatch(#{CKey1 := #consumer{next_msg_id = 2,
                                      credit = 0,
                                      checked_out = #{0 := _, 1 := _}}},
                 S6#rabbit_fifo.consumers),
    {S7, _} = settle(C, CKey1, ?LINE, 0, S6),
    ?assertEqual(1, rabbit_fifo:query_messages_checked_out(S7)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(S7)),
    {S7b, _, _} = apply(meta(C, ?LINE), {down, Pid1, shutdown}, S6),
    ?assertMatch(#{CKey2 := #consumer{status = up,
                                      checked_out = #{0 := _, 1 := _}}} = Cons
                   when map_size(Cons) == 1,
                 S7b#rabbit_fifo.consumers),
    ?assertEqual(2, rabbit_fifo:query_messages_total(S7b)),
    ok.

single_active_consumer_revive_waiting_test(C) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    Cid1 = {<<"one">>, self()},
    Cid2 = {<<"two">>, self()},
    {S1, #{key := CKey1}, _} = checkout(C, ?LINE, Cid1, 2, S0),
    {S2, #{key := CKey2}, _} = checkout(C, ?LINE, Cid2, 2, S1),
    {S3, _} = enq(C, ?LINE, 1, first, S2),
    {S4, _, _} = apply(meta(C, ?LINE), make_checkout(Cid1, cancel, #{}), S3),
    {S5, #{key := CKey1,
           is_active := false,
           next_msg_id := 1,
           num_checked_out := 1}, _} = checkout(C, ?LINE, Cid1, 2, S4),
    ?assertMatch(#{CKey1 := #consumer{status = cancelled,
                                      checked_out = #{0 := _}},
                   CKey2 := #consumer{status = up}},
                 S5#rabbit_fifo.consumers),
    ?assertMatch([{CKey1, #consumer{status = up,
                                    next_msg_id = 1}}],
                 rabbit_fifo:query_waiting_consumers(S5)),
    {S6, _, _} = apply(meta(C, ?LINE), make_checkout(Cid2, cancel, #{}), S5),
    ?assertMatch(#{CKey1 := #consumer{status = up,
                                      cfg = #consumer_cfg{lifetime = auto},
                                      next_msg_id = 1,
                                      credit = 1,
                                      checked_out = #{0 := _}}} = Cons
                   when map_size(Cons) == 1,
                 S6#rabbit_fifo.consumers),
    ?assertEqual([], rabbit_fifo:query_waiting_consumers(S6)),
    {S7, _} = enq(C, ?LINE, 2, second, S6),
    ?assertMatch(#{CKey1 := #consumer{next_msg_id = 2,
                                      checked_out = #{0 := _, 1 := _}}},
                 S7#rabbit_fifo.consumers),
    ?assertEqual(2, rabbit_fifo:query_messages_checked_out(S7)),
    {S6b, _} = settle(C, CKey1, ?LINE, 0, S5),
    ?assertMatch(#{CKey2 := #consumer{status = up}} = Cons
                   when map_size(Cons) == 1,
                 S6b#rabbit_fifo.consumers),
    {S7b, _, _} = apply(meta(C, ?LINE), make_checkout(Cid2, cancel, #{}), S6b),
    {S8b, _} = enq(C, ?LINE, 2, second, S7b),
    ?assertMatch(#{CKey1 := #consumer{status = up,
                                      next_msg_id = 2,
                                      checked_out = #{1 := _}}} = Cons
                   when map_size(Cons) == 1,
                 S8b#rabbit_fifo.consumers),
    ok.

single_active_consumer_revive_after_timeout_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    C1 = {<<"one">>, self()},
    C2 = {<<"two">>, self()},
    CK1 = 1,
    Spec = {auto, {simple_prefetch, 2}},
    Entries =
    [
     {CK1, make_checkout(C1, Spec, #{timeout => 1000})},
     {2, make_checkout(C2, Spec, #{})},
     {10, rabbit_fifo:make_enqueue(self(), 1, one)},
     {100, rabbit_fifo:make_enqueue(self(), 2, two)},
     {200, make_checkout(C1, cancel, #{})},
     {1011, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, cancelled},
                                             timed_out_msg_ids = [0],
                                             checked_out = #{1 := _}}}}),
     {1020, make_checkout(C1, Spec, #{timeout => 1000})},
     {1030, make_checkout(C2, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = up,
                                             timed_out_msg_ids = [],
                                             checked_out = #{1 := _}}}})
    ],
    {_, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.

single_active_consumer_revive_cancel_test(C) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),
    Cid1 = {<<"one">>, self()},
    Cid2 = {<<"two">>, self()},
    {S1, #{key := CKey1}, _} = checkout(C, ?LINE, Cid1, 2, S0),
    {S2, #{key := CKey2}, _} = checkout(C, ?LINE, Cid2, 2, S1),
    {S3, _} = enq(C, ?LINE, 1, first, S2),
    {S4, _, _} = apply(meta(C, ?LINE), make_checkout(Cid1, cancel, #{}), S3),
    {S5, #{key := CKey1}, _} = checkout(C, ?LINE, Cid1, 2, S4),
    ?assertMatch([{CKey1, _}], rabbit_fifo:query_waiting_consumers(S5)),
    {S6, {ok, #{num_checked_out := 1}}, _} =
        apply(meta(C, ?LINE), make_checkout(Cid1, cancel, #{}), S5),
    ?assertMatch(#{CKey1 := #consumer{status = cancelled,
                                      checked_out = #{0 := _}},
                   CKey2 := #consumer{status = up}},
                 S6#rabbit_fifo.consumers),
    ?assertEqual([], rabbit_fifo:query_waiting_consumers(S6)),
    {S6b, _, _} = apply(meta(C, ?LINE), make_checkout(Cid1, remove, #{}), S5),
    ?assertMatch(#{CKey2 := #consumer{status = up,
                                      checked_out = #{0 := _}}} = Cons
                   when map_size(Cons) == 1,
                 S6b#rabbit_fifo.consumers),
    ?assertEqual([], rabbit_fifo:query_waiting_consumers(S6b)),
    ok.

single_active_consumer_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                        atom_to_binary(?FUNCTION_NAME, utf8)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    ?assertEqual(single_active, State0#rabbit_fifo.cfg#cfg.consumer_strategy),
    ?assertEqual(0, map_size(State0#rabbit_fifo.consumers)),

    % adding some consumers
    C1 = {<<"ctag1">>, self()},
    C2 = {<<"ctag2">>, self()},
    C3 = {<<"ctag3">>, self()},
    C4 = {<<"ctag4">>, self()},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    CK4 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {once, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {once, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {once, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {once, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    % the first registered consumer is the active one, the others are waiting
    ?assertEqual(1, map_size(State1#rabbit_fifo.consumers)),
    ?assertMatch(#{CK1 := _}, State1#rabbit_fifo.consumers),

    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 3},
                 rabbit_fifo:overview(State1)),
    ?assertEqual(3, length(rabbit_fifo:query_waiting_consumers(State1))),
    ?assertNotEqual(false, lists:keyfind(CK2, 1, rabbit_fifo:query_waiting_consumers(State1))),
    ?assertNotEqual(false, lists:keyfind(CK3, 1, rabbit_fifo:query_waiting_consumers(State1))),
    ?assertNotEqual(false, lists:keyfind(CK4, 1, rabbit_fifo:query_waiting_consumers(State1))),

    % cancelling a waiting consumer
    {State2, _, Effects1} = apply(meta(Config, ?LINE),
                                  make_checkout(C3, cancel, #{}),
                                  State1),
    % the active consumer should still be in place
    ?assertEqual(1, map_size(State2#rabbit_fifo.consumers)),
    ?assertMatch(#{CK1 := _}, State2#rabbit_fifo.consumers),
    % the cancelled consumer has been removed from waiting consumers
    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 2},
                 rabbit_fifo:overview(State2)),
    ?assertEqual(2, length(rabbit_fifo:query_waiting_consumers(State2))),
    ?assertNotEqual(false, lists:keyfind(CK2, 1, rabbit_fifo:query_waiting_consumers(State2))),
    ?assertNotEqual(false, lists:keyfind(CK4, 1, rabbit_fifo:query_waiting_consumers(State2))),
    % there are some effects to unregister the consumer
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C3, Effects1),

    % cancelling the active consumer
    {State3, _, Effects2} = apply(meta(Config, ?LINE),
                                  make_checkout(C1, cancel, #{}),
                                  State2),
    % the second registered consumer is now the active one
    ?assertEqual(1, map_size(State3#rabbit_fifo.consumers)),
    ?assertMatch(#{CK2 := _}, State3#rabbit_fifo.consumers),
    % the new active consumer is no longer in the waiting list
    ?assertEqual(1, length(rabbit_fifo:query_waiting_consumers(State3))),
    ?assertNotEqual(false, lists:keyfind(CK4, 1,
                                         rabbit_fifo:query_waiting_consumers(State3))),
    %% should have a cancel consumer handler mod_call effect and
    %% an active new consumer effect
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C1, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 update_consumer_handler, _}, Effects2),

    % cancelling the active consumer
    {State4, _, Effects3} = apply(meta(Config, ?LINE),
                                  make_checkout(C2, cancel, #{}),
                                  State3),
    % the last waiting consumer became the active one
    ?assertEqual(1, map_size(State4#rabbit_fifo.consumers)),
    ?assertMatch(#{CK4 := _}, State4#rabbit_fifo.consumers),
    % the waiting consumer list is now empty
    ?assertEqual(0, length(rabbit_fifo:query_waiting_consumers(State4))),
    % there are some effects to unregister the consumer and
    % to update the new active one (metrics)
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C2, Effects3),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 update_consumer_handler, _}, Effects3),

    % cancelling the last consumer
    {State5, _, Effects4} = apply(meta(Config, ?LINE),
                                  make_checkout(C4, cancel, #{}),
                                  State4),
    % no active consumer anymore
    ?assertEqual(0, map_size(State5#rabbit_fifo.consumers)),
    % still nothing in the waiting list
    ?assertEqual(0, length(rabbit_fifo:query_waiting_consumers(State5))),
    % there is an effect to unregister the consumer + queue inactive effect
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, _}, Effects4),

    ok.

single_active_consumer_cancel_consumer_when_channel_is_down_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    single_active_consumer_on => true}),

    Pid1 = spawn(fun() -> ok end),
    Pid2 = spawn(fun() -> ok end),
    Pid3 = spawn(fun() -> ok end),
    C1 = {<<"ctag1">>, Pid1},
    C2 = {<<"ctag2">>, Pid2},
    C3 = {<<"ctag3">>, Pid2},
    C4 = {<<"ctag4">>, Pid3},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    CK4 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})},
               ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}}}),
               % the channel of the active consumer goes down
               {?LINE, {down, Pid1, noproc}}
              ],
    {State2, Effects} = run_log(Config, State0, Entries),

    % {State2, _, Effects} = apply(meta(Config, 2), {down, Pid1, noproc}, State1),
    % fell back to another consumer
    ?assertEqual(1, map_size(State2#rabbit_fifo.consumers)),
    % there are still waiting consumers
    ?assertEqual(2, length(rabbit_fifo:query_waiting_consumers(State2))),
    % effects to unregister the consumer and
    % to update the new active one (metrics) are there
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C1, Effects),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 update_consumer_handler, _}, Effects),

    ct:pal("STate2 ~p", [State2]),
    % the channel of the active consumer and a waiting consumer goes down
    {State3, _, Effects2} = apply(meta(Config, ?LINE), {down, Pid2, noproc}, State2),
    ct:pal("STate3 ~p", [State3]),
    ct:pal("Effects2 ~p", [Effects2]),
    % fell back to another consumer
    ?assertEqual(1, map_size(State3#rabbit_fifo.consumers)),
    % no more waiting consumer
    ?assertEqual(0, length(rabbit_fifo:query_waiting_consumers(State3))),
    % effects to cancel both consumers of this channel + effect to update the new active one (metrics)
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C2, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C3, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 update_consumer_handler, _}, Effects2),

    % the last channel goes down
    {State4, _, Effects3} = apply(meta(Config, ?LINE),
                                  {down, Pid3, doesnotmatter}, State3),
    % no more consumers
    ?assertEqual(0, map_size(State4#rabbit_fifo.consumers)),
    ?assertEqual(0, length(rabbit_fifo:query_waiting_consumers(State4))),
    % there is an effect to unregister the consumer + queue inactive effect
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue,
                 cancel_consumer_handler, [_, Con]}, Con == C4, Effects3),

    ok.

single_active_returns_messages_on_noconnection_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),
    % adding some consumers
    {CK1, {_, DownPid} = C1} = {?LINE, {?LINE_B, test_util:fake_pid(n1)}},
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     {?LINE, rabbit_fifo:make_enqueue(self(), 1, msg)},
     {?LINE, {down, DownPid, noconnection}},
     {?LINE, {timeout, {consumer_disconnected_timeout, CK1}}},
     ?ASSERT(#rabbit_fifo{consumers = Cons,
                          waiting_consumers =
                          [{CK1, #consumer{status = {suspected_down, up}}}]}
               when map_size(Cons) == 0),
     ?ASSERT(#rabbit_fifo{}, fun (#rabbit_fifo{returns = Rtns}) ->
                        lqueue:len(Rtns) == 1
                end)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

single_active_consumer_replaces_consumer_when_down_noconnection_test(Config) ->
    R = rabbit_misc:r("/", queue, atom_to_binary(?FUNCTION_NAME, utf8)),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, DownPid} = C1} = {?LINE, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, C2} = {?LINE, {?LINE_B, test_util:fake_pid(n2)}},
    {CK3, C3} = {?LINE, {?LINE_B, test_util:fake_pid(n3)}},
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
     {?LINE, rabbit_fifo:make_enqueue(self(), 1, msg)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}}}),
     {?LINE, {down, DownPid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {suspected_down, up}}}}),
     {?LINE, {timeout, {consumer_disconnected_timeout, CK1}}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up,
                                                         checked_out = Ch2}},
                          waiting_consumers =
                          [_, {CK1, #consumer{checked_out = Ch1}}]}
               when map_size(Ch2) == 1 andalso
                    map_size(Ch1) == 0),
     {?LINE, {nodeup, node(DownPid)}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                          waiting_consumers =
                          [
                           {CK1, #consumer{status = up}},
                           {CK3, #consumer{status = up}}
                          ]})
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

single_active_consumer_all_disconnected_test(Config) ->
    R = rabbit_misc:r("/", queue, atom_to_binary(?FUNCTION_NAME, utf8)),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, C1Pid} = C1} = {?LINE, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, {_, C2Pid} = C2} = {?LINE, {?LINE_B, test_util:fake_pid(n2)}},
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [{CK2, #consumer{status = up}}]}),
     {?LINE, {down, C1Pid, noconnection}},
     {?LINE, {down, C2Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {suspected_down, up}}},
                          waiting_consumers =
                          [{CK2, #consumer{status = {suspected_down, up}}}]}),
     {?LINE, {nodeup, node(C2Pid)}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {suspected_down, up}}},
                          waiting_consumers = [{CK2, #consumer{status = up}}]}),
     drop_effects,
     {?LINE, {nodeup, node(C1Pid)}},
     {assert_effs,
      fun (Effs) ->
              ?ASSERT_EFF({timer, {consumer_disconnected_timeout, K}, infinity},
                          K == CK1, Effs)
      end},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         credit = 1}}})
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

single_active_consumer_state_enter_leader_include_waiting_consumers_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),

    Pid1 = spawn(fun() -> ok end),
    Pid2 = spawn(fun() -> ok end),
    Pid3 = spawn(fun() -> ok end),
    C1 = {<<"ctag1">>, Pid1},
    C2 = {<<"ctag2">>, Pid2},
    C3 = {<<"ctag3">>, Pid2},
    C4 = {<<"ctag4">>, Pid3},
    CK1 = ?LINE,
    CK2 = ?LINE,
    CK3 = ?LINE,
    CK4 = ?LINE,
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    Effects = rabbit_fifo:state_enter(leader, State1),
    ct:pal("Efx ~p", [Effects]),
    %% 2 effects for each consumer process (channel process),
    %% 1 effect for the node,
    %% 1 for decorators
    ?assertEqual(2 * 3 + 1 + 1, length(Effects)).

single_active_consumer_state_enter_eol_include_waiting_consumers_test(Config) ->
    Resource = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => Resource,
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),

    Pid1 = spawn(fun() -> ok end),
    Pid2 = spawn(fun() -> ok end),
    Pid3 = spawn(fun() -> ok end),
    {CK1, C1} = {?LINE, {?LINE_B, Pid1}},
    {CK2, C2} = {?LINE, {?LINE_B, Pid2}},
    {CK3, C3} = {?LINE, {?LINE_B, Pid2}},
    {CK4, C4} = {?LINE, {?LINE_B, Pid3}},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    Effects = rabbit_fifo:state_enter(eol, State1),
    %% 1 effect for each consumer process (channel process),
    %% 1 effect for eol to handle rabbit_fifo_usage entries
    ?assertEqual(4, length(Effects)),
    ok.

query_consumers_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                        atom_to_binary(?FUNCTION_NAME, utf8)),
                    release_cursor_interval => 0,
                    single_active_consumer_on => false}),

    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    {CK3, C3} = {?LINE, {?LINE_B, self()}},
    {CK4, C4} = {?LINE, {?LINE_B, self()}},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    Consumers0 = State1#rabbit_fifo.consumers,
    Consumer = maps:get(CK2, Consumers0),
    Consumers1 = maps:put(CK2, Consumer#consumer{status = {suspected_down, up}},
                          Consumers0),
    State2 = State1#rabbit_fifo{consumers = Consumers1},

    ?assertEqual(3, rabbit_fifo:query_consumer_count(State2)),
    Consumers2 = rabbit_fifo:query_consumers(State2),
    ?assertEqual(4, maps:size(Consumers2)),
    maps:fold(fun(Key, {Pid, _Tag, _, _, Active, ActivityStatus, _, _}, _Acc) ->
                      ?assertEqual(self(), Pid),
                      case Key of
                          CK2 ->
                              ?assertNot(Active),
                              ?assertEqual(suspected_down, ActivityStatus);
                          _ ->
                              ?assert(Active),
                              ?assertEqual(up, ActivityStatus)
                      end
              end, [], Consumers2),
    ok.

query_consumers_when_single_active_consumer_is_on_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),

    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    {CK3, C3} = {?LINE, {?LINE_B, self()}},
    {CK4, C4} = {?LINE, {?LINE_B, self()}},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),
    ?assertEqual(4, rabbit_fifo:query_consumer_count(State1)),
    Consumers = rabbit_fifo:query_consumers(State1),
    ?assertEqual(4, maps:size(Consumers)),
    maps:fold(fun(Key, {Pid, _Tag, _, _, Active, ActivityStatus, _, _}, _Acc) ->
                  ?assertEqual(self(), Pid),
                  case Key of
                     CK1 ->
                         ?assert(Active),
                         ?assertEqual(single_active, ActivityStatus);
                     _ ->
                         ?assertNot(Active),
                         ?assertEqual(waiting, ActivityStatus)
                  end
              end, [], Consumers),
    ok.

active_flag_updated_when_consumer_suspected_unsuspected_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                                                    ?FUNCTION_NAME_B),
                    release_cursor_interval => 0,
                    single_active_consumer_on => false}),

    DummyFunction = fun() -> ok  end,
    Pid1 = spawn(DummyFunction),
    Pid2 = spawn(DummyFunction),
    Pid3 = spawn(DummyFunction),

    % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, Pid1}},
    {CK2, C2} = {?LINE, {?LINE_B, Pid2}},
    {CK3, C3} = {?LINE, {?LINE_B, Pid2}},
    {CK4, C4} = {?LINE, {?LINE_B, Pid3}},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
               {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
               {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})},
               {?LINE, {down, Pid1, noconnection}},
               {?LINE, {down, Pid2, noconnection}},
               {?LINE, {down, Pid3, noconnection}}
              ],
    {State2, Effects2} = run_log(Config, State0, Entries),

    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, suspected_down, []]},
                C == C1, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, suspected_down, []]},
                C == C2, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, suspected_down, []]},
                C == C3, Effects2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, suspected_down, []]},
                C == C4, Effects2),

    {_, _, Effects3} = apply(meta(Config, 4), {nodeup, node(self())}, State2),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, up, []]},
                C == C1, Effects3),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, up, []]},
                C == C2, Effects3),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, up, []]},
                C == C3, Effects3),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                 [_QueueName, C, _, _, _, _, up, []]},
                C == C4, Effects3),
    ok.

active_flag_not_updated_when_consumer_suspected_unsuspected_and_single_active_consumer_is_on_test(Config) ->
    CustomTimeout = 30_000,
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    single_active_consumer_on => true,
                    consumer_disconnected_timeout => CustomTimeout}),

    DummyFunction = fun() -> ok  end,
    Pid1 = spawn(DummyFunction),
    Pid2 = spawn(DummyFunction),
    Pid3 = spawn(DummyFunction),

    % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, Pid1}},
    {CK2, C2} = {?LINE, {?LINE_B, Pid2}},
    {CK3, C3} = {?LINE, {?LINE_B, Pid2}},
    {CK4, C4} = {?LINE, {?LINE_B, Pid3}},
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{})},
     {CK4, make_checkout(C4, {auto, {simple_prefetch, 1}}, #{})},
     drop_effects,
     {?LINE, {down, Pid1, noconnection}},
     {assert_effs,
      fun (Effs) ->
              ?ASSERT_EFF({timer, {consumer_disconnected_timeout, K}, T},
                          K == CK1 andalso T == CustomTimeout, Effs)
      end},
     drop_effects,
     {?LINE, {nodeup, node()}},
     {assert_effs,
      fun (Effs) ->
              ?ASSERT_EFF({monitor, process, P}, P == Pid1, Effs),
              ?ASSERT_EFF({timer, {consumer_disconnected_timeout, K}, infinity},
                          K == CK1, Effs),
              ?ASSERT_NO_EFF({monitor, process, P}, P == Pid2, Effs),
              ?ASSERT_NO_EFF({monitor, process, P}, P == Pid3, Effs)
      end}
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

single_active_cancelled_with_unacked_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),

    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    Entries = [
               {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
               {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})}
              ],
    {State1, _} = run_log(Config, State0, Entries),

    %% enqueue 2 messages
    {State2, _Effects2} = enq(Config, 3, 1, msg1, State1),
    {State3, _Effects3} = enq(Config, 4, 2, msg2, State2),
    %% one should be checked ou to C1
    %% cancel C1
    {State4, _, _} = apply(meta(Config, ?LINE),
                           make_checkout(C1, cancel, #{}),
                           State3),
    %% C2 should be the active consumer
    ?assertMatch(#{CK2 := #consumer{status = up,
                                    checked_out = #{0 := _}}},
                 State4#rabbit_fifo.consumers),
    %% C1 should be a cancelled consumer
    ?assertMatch(#{CK1 := #consumer{status = cancelled,
                                    cfg = #consumer_cfg{lifetime = once},
                                    checked_out = #{0 := _}}},
                 State4#rabbit_fifo.consumers),
    ?assertMatch([], rabbit_fifo:query_waiting_consumers(State4)),

    %% Ack both messages
    {State5, _Effects5} = settle(Config, CK1, ?LINE, 0, State4),
    %% C1 should now be cancelled
    {State6, _Effects6} = settle(Config, CK2, ?LINE, 0, State5),

    %% C2 should remain
    ?assertMatch(#{CK2 := #consumer{status = up}},
                 State6#rabbit_fifo.consumers),
    %% C1 should be gone
    ?assertNotMatch(#{CK1 := _},
                    State6#rabbit_fifo.consumers),
    ?assertMatch([], rabbit_fifo:query_waiting_consumers(State6)),
    ok.


single_active_with_credited_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                                                    ?FUNCTION_NAME_B),
                    release_cursor_interval => 0,
                    single_active_consumer_on => true}),
    C1 = {<<"ctag1">>, self()},
    {State1, {ok, #{key := CKey1}}, _} =
        apply(meta(Config, 1),
              make_checkout(C1, {auto, {credited, 0}}, #{}), State0),
    C2 = {<<"ctag2">>, self()},
    {State2, {ok, #{key := CKey2}}, _} =
        apply(meta(Config, 2),
              make_checkout(C2, {auto, {credited, 0}}, #{}), State1),
    %% add some credit
    C1Cred = rabbit_fifo:make_credit(CKey1, 5, 0, false),
    {State3, ok, Effects1} = apply(meta(Config, 3), C1Cred, State2),
    ?assertEqual([{send_msg, self(),
                   {credit_reply, <<"ctag1">>, _DeliveryCount = 0, _Credit = 5,
                    _Available = 0, _Drain = false},
                   ?DELIVERY_SEND_MSG_OPTS}],
                 Effects1),

    C2Cred = rabbit_fifo:make_credit(CKey2, 4, 0, false),
    {State, ok, Effects2} = apply(meta(Config, 4), C2Cred, State3),
    ?assertEqual({send_msg, self(),
                  {credit_reply, <<"ctag2">>, _DeliveryCount = 0, _Credit = 4,
                   _Available = 0, _Drain = false},
                  ?DELIVERY_SEND_MSG_OPTS},
                 Effects2),

    %% both consumers should have credit
    ?assertMatch(#{CKey1 := #consumer{credit = 5}},
                 State#rabbit_fifo.consumers),
    ?assertMatch([{CKey2, #consumer{credit = 4}}],
                 rabbit_fifo:query_waiting_consumers(State)),
    ok.

single_active_settle_after_cancel_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    % % adding some consumers
    E1Idx = ?LINE,
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     {E1Idx , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{next_msg_id = 1,
                                                         status = up,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 1),
     %% add another consumer
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [{CK2, _}]}),

     %% cancel C1
     {?LINE, make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = cancelled},
                                        CK2 := #consumer{status = up}},
                          waiting_consumers = []}),
     %% settle the message, C1 one should be completely removed
     {?LINE, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}} = C,
                          waiting_consumers = []}
               when map_size(C) == 1)

    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_priority_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    E1Idx = ?LINE,
    {CK3, C3} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% add a consumer with a higher priority, assert it becomes active
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                          waiting_consumers = [{CK1, _}]}),
     %% enqueue a message
     {E1Idx , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{next_msg_id = 1,
                                                         status = up,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 1),

     %% add en even higher consumer, but the current active has a message pending
     %% so can't be immedately replaced
     {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{priority => 3})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = quiescing}},
                          waiting_consumers = [_, _]}),
     %% settle the message, the higher priority should become the active,
     %% completing the replacement
     {?LINE, rabbit_fifo:make_settle(CK2, [0])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK3 := #consumer{status = up,
                                                         checked_out = Ch}},
                          waiting_consumers = [_, _]}
               when map_size(Ch) == 0)

    ],
    {#rabbit_fifo{ cfg = #cfg{resource = Resource}}, StateMachineEvents} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ModCalls = [ S || S = {mod_call, rabbit_quorum_queue, update_consumer_handler, _} <- StateMachineEvents ],

    %% C1 should be added as single_active
    assert_update_consumer_handler_state_transition(C1, Resource, true, single_active, lists:nth(1, ModCalls)),
    %% C2 should become single_active
    assert_update_consumer_handler_state_transition(C2, Resource, true, single_active, lists:nth(2, ModCalls)),
    %% C1 should transition to waiting
    assert_update_consumer_handler_state_transition(C1, Resource, false, waiting, lists:nth(3, ModCalls)),
    %% C3 is added as single_active
    assert_update_consumer_handler_state_transition(C3, Resource, true, single_active, lists:nth(4, ModCalls)),
    %% C2 should transition as waiting
    assert_update_consumer_handler_state_transition(C2, Resource, false, waiting, lists:nth(5, ModCalls)),

    ok.

assert_update_consumer_handler_state_transition(ConsumerId, Resource, IsActive, UpdatedState, ModCall) ->
    {mod_call,rabbit_quorum_queue,update_consumer_handler,
        [Resource,
        ConsumerId,
        _,_,_,IsActive,UpdatedState,[]]} = ModCall.

sac_quiescing_init(Name) ->
    init(#{name => Name,
           queue_resource => rabbit_misc:r("/", queue, atom_to_binary(Name)),
           single_active_consumer_on => true}).

%% rabbitmq/rabbitmq-server#18701
single_active_consumer_priority_quiescing_down_test(Config) ->
    S0 = sac_quiescing_init(?FUNCTION_NAME),
    Pid1 = test_util:fake_pid(node()),
    PidA = test_util:fake_pid(node()),
    PidB = test_util:fake_pid(node()),
    PidC = test_util:fake_pid(node()),
    {CKA, CA} = {?LINE, {?LINE_B, PidA}},
    {CKB, CB} = {?LINE, {?LINE_B, PidB}},
    {CKC, CC} = {?LINE, {?LINE_B, PidC}},
    DownIdx = ?LINE,
    Entries =
    [
     {CKA, make_checkout(CA, {auto, {simple_prefetch, 2}}, #{priority => 1})},
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 2, msg2)},
     ?ASSERT(#rabbit_fifo{consumers = #{CKA := #consumer{checked_out = Ch}}}
               when map_size(Ch) == 2),
     {CKC, make_checkout(CC, {auto, {simple_prefetch, 2}}, #{priority => 0})},
     {CKB, make_checkout(CB, {auto, {simple_prefetch, 2}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CKA := #consumer{status = quiescing}},
                          waiting_consumers = [{CKB, _}, {CKC, _}]}),
     {DownIdx, {down, PidA, noproc}},
     ?ASSERT(#rabbit_fifo{consumers = #{CKB := #consumer{status = up,
                                                         checked_out = Ch}},
                          waiting_consumers = [{CKC, _}]}
               when map_size(Ch) == 2),
     {?LINE, {down, PidB, noproc}},
     ?ASSERT(#rabbit_fifo{consumers = #{CKC := #consumer{status = up,
                                                         checked_out = Ch}},
                          waiting_consumers = []}
               when map_size(Ch) == 2)
    ],
    {_, Effects} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ?ASSERT_EFF({mod_call, rabbit_quorum_queue, cancel_consumer_handler,
                 [_, C]}, C == CA, Effects),
    ok.

single_active_consumer_priority_quiescing_remove_test(Config) ->
    S0 = sac_quiescing_init(?FUNCTION_NAME),
    Pid1 = test_util:fake_pid(node()),
    {CKA, CA} = {?LINE, {?LINE_B, self()}},
    {CKB, CB} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     {CKA, make_checkout(CA, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     {CKB, make_checkout(CB, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CKA := #consumer{status = quiescing}}}),
     %% an AMQP 1.0 detach removes the consumer while the session stays up
     {?LINE, make_checkout(CA, remove, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CKB := #consumer{status = up,
                                                         checked_out = Ch}},
                          waiting_consumers = []}
               when map_size(Ch) == 1)
    ],
    {_, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.

single_active_consumer_priority_quiescing_down_delivery_limit_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true,
                delivery_limit => 0}),
    Pid1 = test_util:fake_pid(node()),
    PidA = test_util:fake_pid(node()),
    {CKA, CA} = {?LINE, {?LINE_B, PidA}},
    {CKB, CB} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     {CKA, make_checkout(CA, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     {CKB, make_checkout(CB, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CKA := #consumer{status = quiescing}}}),
     %% the message is over the delivery limit, so it is not returned
     {?LINE, {down, PidA, noproc}},
     ?ASSERT(#rabbit_fifo{consumers = #{CKB := #consumer{status = up,
                                                         checked_out = Ch}},
                          waiting_consumers = []}
               when map_size(Ch) == 0)
    ],
    {_, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.

service_queue_requeue_after_delivery_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    Pid1 = test_util:fake_pid(node()),
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    SQKeys = fun(#rabbit_fifo{service_queue = SQ}) ->
                     [K || {_, K} <- priority_queue:to_list(SQ)]
             end,
    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}}, #{})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{}, fun(St) -> ?assertEqual([CK1, CK2], SQKeys(St)) end),
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     ?ASSERT(#rabbit_fifo{}, fun(St) -> ?assertEqual([CK2, CK1], SQKeys(St)) end),
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 2, msg2)},
     ?ASSERT(#rabbit_fifo{}, fun(St) -> ?assertEqual([CK1], SQKeys(St)) end),
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 3, msg3)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{credit = 0},
                                        CK2 := #consumer{credit = 0}}},
             fun(St) -> ?assertEqual([], SQKeys(St)) end)
    ],
    {_, _} = run_log(Config, S0, Entries),
    ok.

single_active_consumer_priority_cancel_active_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    {CK3, C3} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% add two consumers each with a lower priority
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     {CK3, make_checkout(C3, {auto, {simple_prefetch, 1}}, #{priority => 0})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [_, _]}),

     {?LINE, make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                          waiting_consumers = [{CK3, _}]})
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_update_priority_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),
     %% add abother consumer with lower priority
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     %% update the current active consumer to lower priority
     {?LINE, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 0})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                          waiting_consumers = [_]}),
     %% back to original priority
     {?LINE, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [_]}),
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{checked_out = Ch}},
                          waiting_consumers = [{CK2, _}]}
               when map_size(Ch) == 1),
     %% update priority for C2
     {?LINE, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 3})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{checked_out = Ch}},
                          waiting_consumers = [{CK2, _}]}
               when map_size(Ch) == 1),
     %% settle should cause the existing active to be replaced
     {?LINE, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                          waiting_consumers = [{CK1, _}]})
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.

single_active_consumer_quiescing_resumes_after_cancel_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    {CK2, C2} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),

     %% C2 cancels
     {?LINE, make_checkout(C2, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing,
                                                         checked_out = Ch}},
                          waiting_consumers = []}
               when map_size(Ch) == 1),

     %% settle
     {?LINE, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         credit = 1}},
                          waiting_consumers = []})
    ],

    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_higher_waiting_disconnected_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),
     %% C2 is disconnected,
     {?LINE, {down, C2Pid, noconnection}},
     ?ASSERT(
        #rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                     waiting_consumers =
                     [{CK2, #consumer{status = {suspected_down, up}}}]}),
     %% settle
     {?LINE, rabbit_fifo:make_settle(CK1, [0])},
     %% C1 should be reactivated
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         credit = 1}},
                          waiting_consumers = [_]}),
     %% C2 comes back up and takes over
     {?LINE, {nodeup, n2@banana}},
     ?ASSERT(
        #rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                     waiting_consumers = [{CK1, #consumer{status = up}}]})
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_higher_waiting_return_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),
     %% C1 returns message
     {?LINE, rabbit_fifo:make_return(CK1, [0])},
     %% C2 should activated
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up,
                                                         checked_out = Ch,
                                                         credit = 0}},
                          waiting_consumers = [_]} when map_size(Ch) == 1)
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_higher_waiting_requeue_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    EnqIdx = ?LINE,
    RequeueIdx = ?LINE,
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {EnqIdx , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),
     %% C1 returns message
     % {?LINE, rabbit_fifo:make_requeue(CK1, [0])},
     {RequeueIdx , element(2, hd(rabbit_fifo:make_requeue(CK1, {notify, 1, self()},
                                               [{0, EnqIdx, 0, msg1}], [])))},
     %% C2 should activated
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{status = up,
                                                         checked_out = Ch,
                                                         credit = 0}},
                          waiting_consumers = [_]} when map_size(Ch) == 1)
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_quiescing_disconnected_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),
     %% C1 is disconnected and times out
     {?LINE, {down, C1Pid, noconnection}},
     {?LINE, {timeout, {consumer_disconnected_timeout, CK1}}},
     ?ASSERT(
        #rabbit_fifo{consumers = #{CK2 := #consumer{status = up,
                                                    checked_out = Ch2}},
                     waiting_consumers =
                         [{CK1, #consumer{status = {suspected_down, up},
                                          checked_out = Ch1}}]}
          when map_size(Ch2) == 1 andalso
               map_size(Ch1) == 0),
     %% C1 settles which will be ignored
     {?LINE, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(
        #rabbit_fifo{consumers = #{CK2 := #consumer{status = up,
                                                    checked_out = Ch2}},
                     waiting_consumers =
                         [{CK1, #consumer{status = {suspected_down, up},
                                          checked_out = Ch1}}]}
          when map_size(Ch2) == 1 andalso
               map_size(Ch1) == 0),
     % %% C1 comes back up
     {?LINE, {nodeup, n1@banana}},
     ?ASSERT(
        #rabbit_fifo{consumers = #{CK2 := #consumer{status = up}},
                     waiting_consumers = [{CK1, #consumer{status = up}}]})
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_quiescing_cancelled_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing}},
                          waiting_consumers = [{CK2, _}]}),
     %% C1 is cancelled
     {?LINE, make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = cancelled},
                                        CK2 := #consumer{status = up}},
                          waiting_consumers = []})
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_cancelled_with_pending_disconnected_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     %% cancel with messages pending
     {?LINE, make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = cancelled},
                                        CK2 := #consumer{status = up}},
                          waiting_consumers = []}),
     %% C1 is disconnected and times out
     {?LINE, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, cancelled}},
                            CK2 := #consumer{status = up}},
                          waiting_consumers = []}),
     {?LINE, {timeout, {consumer_disconnected_timeout, CK1}}},
     %% cancelled consumer should have been removed
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK2 := #consumer{status = up}} = Cons,
                          waiting_consumers = []}
               when map_size(Cons) == 1)
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

single_active_consumer_quiescing_receives_no_further_messages_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    Pid1 = test_util:fake_pid(node()),
    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    Entries =
    [
     %% add a consumer, with plenty of prefetch
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 10}}, #{priority => 1})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = []}),

     %% enqueue a message
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 1, msg1)},

     %% add a consumer with a higher priority, current is quiescing
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 10}}, #{priority => 2})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing,
                                                         checked_out = Ch}},
                          waiting_consumers = [{CK2, _}]}
               when map_size(Ch) == 1),

     %% enqueue another message
     {?LINE, rabbit_fifo:make_enqueue(Pid1, 2, msg2)},
     %% message should not be assinged to quiescing consumer
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = quiescing,
                                                         checked_out = Ch}},
                          waiting_consumers = [{CK2, _}]}
               when map_size(Ch) == 1)

    ],

    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.

single_active_consumer_credited_favour_with_credit_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                single_active_consumer_on => true}),

    C1Pid = test_util:fake_pid(n1@banana),
    C2Pid = test_util:fake_pid(n2@banana),
    C3Pid = test_util:fake_pid(n3@banana),
    % % adding some consumers
    {CK1, C1} = {?LINE, {?LINE_B, C1Pid}},
    {CK2, C2} = {?LINE, {?LINE_B, C2Pid}},
    {CK3, C3} = {?LINE, {?LINE_B, C3Pid}},
    Entries =
    [
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {credited, 0}}, #{priority => 3})},
     {CK2, make_checkout(C2, {auto, {credited, 0}}, #{priority => 1})},
     {CK3, make_checkout(C3, {auto, {credited, 0}}, #{priority => 1})},
     %% waiting are sorted by arrival order
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [{CK2, _}, {CK3, _}]}),

     %% give credit to C3
     {?LINE , rabbit_fifo:make_credit(CK3, 1, 0, false)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up}},
                          waiting_consumers = [{CK3, _}, {CK2, _}]}),
     %% cancel the current active consumer
     {CK1, make_checkout(C1, cancel, #{})},
     %% C3 should become active due having credits
     ?ASSERT(#rabbit_fifo{consumers = #{CK3 := #consumer{status = up,
                                                         credit = 1}},
                          waiting_consumers = [{CK2, _}]})
    ],

    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),
    ok.



register_enqueuer_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    max_length => 2,
                    max_in_memory_length => 0,
                    overflow_strategy => reject_publish}),
    %% simply registering should be ok when we're below limit
    Pid1 = test_util:fake_pid(node()),
    {State1, ok, [_]} = apply(meta(Config, 1, ?LINE, {notify, 1, Pid1}),
                              make_register_enqueuer(Pid1), State0),

    {State2, ok, _} = apply(meta(Config, 2, ?LINE, {notify, 2, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 1, one), State1),
    %% register another enqueuer shoudl be ok
    Pid2 = test_util:fake_pid(node()),
    {State3, ok, [_]} = apply(meta(Config, 3, ?LINE, {notify, 3, Pid2}),
                              make_register_enqueuer(Pid2), State2),

    {State4, ok, _} = apply(meta(Config, 4, ?LINE, {notify, 4, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 2, two), State3),
    {State5, ok, Efx} = apply(meta(Config, 5, ?LINE, {notify, 4, Pid1}),
                              rabbit_fifo:make_enqueue(Pid1, 3, three), State4),
    %% validate all registered enqueuers are notified of overflow state
    ?ASSERT_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]},
                P == Pid1, Efx),
    ?ASSERT_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]},
                P == Pid2, Efx),

    %% this time, registry should return reject_publish
    {State6, reject_publish, [_]} =
        apply(meta(Config, 6), make_register_enqueuer(
                                 test_util:fake_pid(node())), State5),
    ?assertMatch(#{num_enqueuers := 3}, rabbit_fifo:overview(State6)),

    Pid3 = test_util:fake_pid(node()),
    %% remove two messages this should make the queue fall below the 0.8 limit
    {State7, _, Efx7} =
        apply(meta(Config, 7),
              rabbit_fifo:make_checkout({<<"a">>, Pid3}, {dequeue, settled}, #{}),
              State6),
    ?ASSERT_EFF({log, [_], _}, Efx7),
    {State8, _, Efx8} =
        apply(meta(Config, 8),
              rabbit_fifo:make_checkout({<<"a">>, Pid3}, {dequeue, settled}, #{}),
              State7),
    ?ASSERT_EFF({log, [_], _}, Efx8),
    %% validate all registered enqueuers are notified of overflow state
    ?ASSERT_EFF({send_msg, P, {queue_status, go}, [ra_event]}, P == Pid1, Efx8),
    ?ASSERT_EFF({send_msg, P, {queue_status, go}, [ra_event]}, P == Pid2, Efx8),
    {_State9, _, Efx9} =
        apply(meta(Config, 9),
              rabbit_fifo:make_checkout({<<"a">>, Pid3}, {dequeue, settled}, #{}),
              State8),
    ?ASSERT_EFF({log, [_], _}, Efx9),
    ?ASSERT_NO_EFF({send_msg, P, go, [ra_event]}, P == Pid1, Efx9),
    ?ASSERT_NO_EFF({send_msg, P, go, [ra_event]}, P == Pid2, Efx9),
    ok.

reject_publish_purge_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    max_length => 2,
                    max_in_memory_length => 0,
                    overflow_strategy => reject_publish}),
    %% simply registering should be ok when we're below limit
    Pid1 = test_util:fake_pid(node()),
    {State1, ok, [_]} = apply(meta(Config, 1), make_register_enqueuer(Pid1), State0),
    {State2, ok, _} = apply(meta(Config, 2, ?LINE, {notify, 2, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 1, one), State1),
    {State3, ok, _} = apply(meta(Config, 3, ?LINE, {notify, 2, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 2, two), State2),
    {State4, ok, Efx} = apply(meta(Config, 4, ?LINE, {notify, 2, Pid1}),
                              rabbit_fifo:make_enqueue(Pid1, 3, three), State3),
    ?ASSERT_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]}, P == Pid1, Efx),
    {_State5, {purge, 3}, Efx1} = apply(meta(Config, 5), rabbit_fifo:make_purge(), State4),
    ?ASSERT_EFF({send_msg, P, {queue_status, go}, [ra_event]}, P == Pid1, Efx1),
    ok.

reject_publish_to_drop_head_test(Config) ->
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 2,
             overflow_strategy => reject_publish},
    State0 = init(Conf),
    Pid1 = test_util:fake_pid(node()),
    {State1, ok, [_]} = apply(meta(Config, 1), make_register_enqueuer(Pid1), State0),
    {State2, ok, _} = apply(meta(Config, 2, ?LINE, {notify, 1, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 1, one), State1),
    {State3, ok, _} = apply(meta(Config, 3, ?LINE, {notify, 2, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 2, two), State2),
    {State4, ok, Efx} = apply(meta(Config, 4, ?LINE, {notify, 3, Pid1}),
                              rabbit_fifo:make_enqueue(Pid1, 3, three), State3),
    ?ASSERT_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]}, P == Pid1, Efx),
    {State5, ok, Efx1} =
        apply(meta(Config, 5),
              rabbit_fifo:make_update_config(Conf#{overflow_strategy => drop_head}),
              State4),
    ?assertMatch([_], [go || {send_msg, P, {queue_status, go}, [ra_event]} <- Efx1,
                             P == Pid1]),
    ?assertMatch(#{num_ready_messages := 2}, rabbit_fifo:overview(State5)),
    ok.

reject_publish_applied_after_limit_test(Config) ->
    QName = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    InitConf = #{name => ?FUNCTION_NAME,
                 max_in_memory_length => 0,
                 queue_resource => QName
                },
    State0 = init(InitConf),
    %% simply registering should be ok when we're below limit
    Pid1 = test_util:fake_pid(node()),
    {State1, ok, [_]} = apply(meta(Config, 1, ?LINE, {notify, 1, Pid1}),
                              make_register_enqueuer(Pid1), State0),
    {State2, ok, _} = apply(meta(Config, 2, ?LINE, {notify, 1, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 1, one), State1),
    {State3, ok, _} = apply(meta(Config, 3, ?LINE, {notify, 1, Pid1}),
                            rabbit_fifo:make_enqueue(Pid1, 2, two), State2),
    {State4, ok, Efx} = apply(meta(Config, 4, ?LINE, {notify, 1, Pid1}),
                              rabbit_fifo:make_enqueue(Pid1, 3, three), State3),
    ?ASSERT_NO_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]},
                   P == Pid1, Efx),
    %% apply new config
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => QName,
             max_length => 2,
             overflow_strategy => reject_publish,
             dead_letter_handler => undefined
            },
    {State5, ok, Efx1} = apply(meta(Config, 5),
                               rabbit_fifo:make_update_config(Conf), State4),
    ?ASSERT_EFF({send_msg, P, {queue_status, reject_publish}, [ra_event]},
                P == Pid1, Efx1),
    Pid2 = test_util:fake_pid(node()),
    {_State6, reject_publish, _} =
        apply(meta(Config, 1), make_register_enqueuer(Pid2), State5),
    ok.

update_config_delivery_limit_test(Config) ->
    QName = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    InitConf = #{name => ?FUNCTION_NAME,
                 queue_resource => QName,
                 delivery_limit => 20
                },
    State0 = init(InitConf),
    ?assertMatch(#{config := #{delivery_limit := 20}},
                 rabbit_fifo:overview(State0)),

    %% A delivery limit of -1 (or any negative value) turns the delivery_limit
    %% off
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => QName,
             delivery_limit => -1,
             dead_letter_handler => undefined
            },
    {State1, ok, _} = apply(meta(Config, ?LINE),
                            rabbit_fifo:make_update_config(Conf), State0),

    ?assertMatch(#{config := #{delivery_limit := undefined}},
                 rabbit_fifo:overview(State1)),

    ok.

update_config_max_length_test(Config) ->
    QName = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    InitConf = #{name => ?FUNCTION_NAME,
                 queue_resource => QName,
                 delivery_limit => 20
                },
    State0 = init(InitConf),
    ?assertMatch(#{config := #{delivery_limit := 20}},
                 rabbit_fifo:overview(State0)),

    State1 = lists:foldl(fun (Num, FS0) ->
                         {FS, _} = enq(Config, Num, Num, Num, FS0),
                         FS
                     end, State0, lists:seq(1, 100)),
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => QName,
             max_length => 2,
             dead_letter_handler => undefined},
    %% assert only one global counter effect is generated rather than 1 per
    %% dropped message
    {State, ok, Effects} = apply(meta(Config, ?LINE),
                                 rabbit_fifo:make_update_config(Conf), State1),
    ?assertMatch([{mod_call, rabbit_global_counters, messages_dead_lettered,
                   [maxlen, rabbit_quorum_queue,disabled, 98]}], Effects),
    ?assertMatch(#{config := #{max_length := 2},
                   num_ready_messages := 2}, rabbit_fifo:overview(State)),
    ok.

purge_nodes_test(Config) ->
    Node = purged@node,
    ThisNode = node(),
    EnqPid = test_util:fake_pid(Node),
    EnqPid2 = test_util:fake_pid(node()),
    ConPid = test_util:fake_pid(Node),
    Cid = {<<"tag">>, ConPid},

    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    single_active_consumer_on => false}),
    {State1, _, _} = apply(meta(Config, 1, ?LINE, {notify, 1, EnqPid}),
                           rabbit_fifo:make_enqueue(EnqPid, 1, msg1),
                           State0),
    {State2, _, _} = apply(meta(Config, 2, ?LINE, {notify, 2, EnqPid2}),
                           rabbit_fifo:make_enqueue(EnqPid2, 1, msg2),
                           State1),
    {State3, _} = check(Config, Cid, 3, 1000, State2),
    {State4, _, _} = apply(meta(Config, ?LINE),
                           {down, EnqPid, noconnection},
                           State3),
    ?assertMatch([{aux, {handle_tick,
                         [#resource{}, _Metrics,
                          [ThisNode, Node]]}}],
                 rabbit_fifo:tick(1, State4)),
    %% assert there are both enqueuers and consumers
    {State, _, _} = apply(meta(Config, ?LINE),
                          rabbit_fifo:make_purge_nodes([Node]),
                          State4),

    %% assert there are no enqueuers nor consumers
    ?assertMatch(#rabbit_fifo{enqueuers = Enqs}
                   when map_size(Enqs) == 1, State),
    ?assertMatch(#rabbit_fifo{consumers = Cons}
                   when map_size(Cons) == 0, State),
    ?assertMatch([{aux, {handle_tick, [#resource{}, _Metrics, [ThisNode]]}}],
                 rabbit_fifo:tick(1, State)),
    ok.

ingress_only_node_purge_test(Config) ->
    %% A node that only ever published, and whose enqueuer has since gone
    %% down for good (as opposed to merely being disconnected), no longer
    %% appears in consumers/enqueuers/waiting_consumers. all_nodes/1 must
    %% still surface it via ingress_bytes_by_node, otherwise it can never
    %% be detected as stale and its entry there leaks forever.
    Node = ingress_only@node,
    EnqPid = test_util:fake_pid(Node),

    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                    single_active_consumer_on => false}),
    {State1, _, _} = apply(meta(Config, 1, ?LINE, {notify, 1, EnqPid}),
                           rabbit_fifo:make_enqueue(EnqPid, 1, msg1),
                           State0),
    %% the enqueuer's process is gone for good, not just network-partitioned
    {State2, _, _} = apply(meta(Config, ?LINE), {down, EnqPid, noproc},
                           State1),
    ?assertMatch(#rabbit_fifo{enqueuers = Enqs} when map_size(Enqs) == 0,
                 State2),
    ?assertMatch(#{Node := _}, State2#rabbit_fifo.ingress_bytes_by_node),

    %% no live consumer/enqueuer/waiting entry is left anywhere in the
    %% state, yet the node must still surface via ingress_bytes_by_node
    ?assertMatch([{aux, {handle_tick, [#resource{}, _Metrics, [Node]]}}],
                 rabbit_fifo:tick(1, State2)),

    {State, _, _} = apply(meta(Config, ?LINE),
                          rabbit_fifo:make_purge_nodes([Node]),
                          State2),
    ?assertNot(maps:is_key(Node, State#rabbit_fifo.ingress_bytes_by_node)),
    ?assertMatch([{aux, {handle_tick, [#resource{}, _Metrics, []]}}],
                 rabbit_fifo:tick(1, State)),
    ok.

meta(Config, Idx) ->
    meta(Config, Idx, 0).

meta(Config, Idx, Timestamp) ->
    meta(Config, Idx, Timestamp, no_reply).

meta(Config, Idx, Timestamp, ReplyMode) ->
    #{machine_version => ?config(machine_version, Config),
      index => Idx,
      term => 1,
      system_time => Timestamp,
      reply_mode => ReplyMode,
      from => {make_ref(), self()}}.

enq(Config, Idx, MsgSeq, Msg, State) ->
    strip_reply(
      apply(meta(Config, Idx, 0, {notify, MsgSeq, self()}),
            rabbit_fifo:make_enqueue(self(), MsgSeq, Msg),
            State)).

enq_ts(Config, Idx, MsgSeq, Msg, Ts, State) ->
    strip_reply(
      apply(meta(Config, Idx, Ts, {notify, MsgSeq, self()}),
            rabbit_fifo:make_enqueue(self(), MsgSeq, Msg),
            State)).

deq(Config, Idx, Cid, Settlement, Msg, State0) ->
    {State, _, Effs} =
        apply(meta(Config, Idx),
              rabbit_fifo:make_checkout(Cid, {dequeue, Settlement}, #{}),
              State0),
        {value, {log, [_Idx], Fun}} = lists:search(fun(E) ->
                                                           element(1, E) == log
                                                   end, Effs),
    [{reply, _From,
      {wrap_reply, {dequeue, {MsgId, _}, _}}}] = Fun([Msg]),

    {State, {MsgId, Msg}}.

check_n(Config, Cid, Idx, N, State) ->
    strip_reply(
      apply(meta(Config, Idx),
            rabbit_fifo:make_checkout(Cid, {auto, N, simple_prefetch}, #{}),
            State)).

check(Config, Cid, Idx, State) ->
    strip_reply(
      apply(meta(Config, Idx),
            rabbit_fifo:make_checkout(Cid, {once, 1, simple_prefetch}, #{}),
            State)).

check_auto(Config, Cid, Idx, State) ->
    strip_reply(
      apply(meta(Config, Idx),
            rabbit_fifo:make_checkout(Cid, {auto, 1, simple_prefetch}, #{}),
            State)).

check(Config, Cid, Idx, Num, State) ->
    strip_reply(
      apply(meta(Config, Idx),
            rabbit_fifo:make_checkout(Cid, {auto, Num, simple_prefetch}, #{}),
            State)).

checkout(Config, Idx, Cid, Credit, State)
  when is_integer(Credit) ->
    checkout(Config, Idx, Cid, {auto, {simple_prefetch, Credit}}, State);
checkout(Config, Idx, Cid, Spec, State) ->
    checkout_reply(
      apply(meta(Config, Idx),
            rabbit_fifo:make_checkout(Cid, Spec, #{}),
            State)).

checkout_ts(Config, Idx, Ts, Cid, Credit, State)
  when is_integer(Credit) ->
    checkout_ts(Config, Idx, Ts, Cid, {auto, {simple_prefetch, Credit}}, State);
checkout_ts(Config, Idx, Ts, Cid, Spec, State) ->
    checkout_reply(
      apply(meta(Config, Idx, Ts),
            rabbit_fifo:make_checkout(Cid, Spec, #{}),
            State)).

settle(Config, Cid, Idx, MsgId, State) when is_integer(MsgId) ->
    settle(Config, Cid, Idx, [MsgId], State);
settle(Config, Cid, Idx, MsgIds, State) when is_list(MsgIds) ->
    strip_reply(apply(meta(Config, Idx),
                      rabbit_fifo:make_settle(Cid, MsgIds), State)).

return(Config, Cid, Idx, MsgId, State) ->
    strip_reply(apply(meta(Config, Idx), rabbit_fifo:make_return(Cid, [MsgId]), State)).

credit(Config, Cid, Idx, Credit, DelCnt, Drain, State) ->
    strip_reply(apply(meta(Config, Idx), rabbit_fifo:make_credit(Cid, Credit, DelCnt, Drain),
                      State)).

strip_reply({State, _, Effects}) ->
    {State, Effects}.

checkout_reply({State, {ok, CInfo}, Effects}) when is_map(CInfo) ->
    {State, CInfo, Effects};
checkout_reply(Oth) ->
    Oth.

%% Delayed retry tests

delayed_retry_disabled_test(Config) ->
    %% When delayed_retry is disabled, returned messages go directly to returns queue.
    %% The consumer still has credit, so the message gets immediately re-checked-out.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => disabled},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _} = return(Config, CKey, 3, MsgId, State2),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_all_test(Config) ->
    %% When delayed_retry is {all, Min, Max}, all returned messages are delayed
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Return the message (delivery_failed = false for simple return)
    {State3, _} = return(Config, CKey, 3, MsgId, State2),
    %% Message should be in delayed, not returns
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_failed_only_test(Config) ->
    %% When delayed_retry is {failed, Min, Max}, only failed deliveries are delayed.
    %% A simple return (delivery_failed = false) should NOT be delayed.
    %% The consumer still has credit, so the message gets immediately re-checked-out.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {failed, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _} = return(Config, CKey, 3, MsgId, State2),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_modify_failed_test(Config) ->
    %% When using modify with delivery_failed=true, message should be delayed
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {failed, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Modify with delivery_failed=true should be delayed
    {State3, _, _} = apply(meta(Config, 3),
                           rabbit_fifo:make_modify(CKey, [MsgId], true, false, #{}),
                           State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_returned_test(Config) ->
    %% When delayed_retry is {returned, Min, Max}, only non-failed returns are delayed
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {returned, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Simple return (delivery_failed = false) SHOULD be delayed
    {State3, _} = return(Config, CKey, 3, MsgId, State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_returned_with_failure_test(Config) ->
    %% When delayed_retry is {returned, Min, Max}, failed deliveries are NOT delayed
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {returned, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Modify with delivery_failed=true should NOT be delayed
    {State3, _, _} = apply(meta(Config, 3),
                           rabbit_fifo:make_modify(CKey, [MsgId], true, false, #{}),
                           State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_becomes_ready_test(Config) ->
    %% Delayed message becomes ready after the delay period when the
    %% expire_msgs timeout fires.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Return at timestamp 100, message delayed until 1100
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_return(CKey, [MsgId]),
                           State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1,
                   next_delayed_at := 1100}, rabbit_fifo:overview(State3)),
    %% At timestamp 1099, expire_msgs does not promote the delayed message
    {State4, _, _} = apply(meta(Config, 4, 1099),
                           {timeout, {expire_msgs, shallow}},
                           State3),
    ?assertMatch(#{num_checked_out := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State4)),
    %% At timestamp 1100, expire_msgs promotes the delayed message to returns
    %% and checkout delivers it to the consumer.
    {State5, _, _} = apply(meta(Config, 5, 1100),
                           {timeout, {expire_msgs, shallow}},
                           State4),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State5)),
    ok.

delayed_retry_timer_effect_test(Config) ->
    %% The aux handler generates timer effects based on the delayed state.
    %% Verify that after delaying a message, the state records the correct
    %% next_delayed_at timestamp which the aux handler uses to schedule
    %% the expire_msgs timer.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Return at timestamp 100
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_return(CKey, [MsgId]),
                           State2),
    %% The delayed message should be scheduled for 1100 (100 + 1000).
    %% The aux handler will emit {timer, expire_msgs, 1100, {abs, true}}
    %% based on this state.
    ?assertMatch(#{num_delayed_messages := 1,
                   next_delayed_at := 1100}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_purge_test(Config) ->
    %% Purge should clear delayed messages
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _} = return(Config, CKey, 3, MsgId, State2),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    %% Purge
    {State4, {purge, 1}, _} = apply(meta(Config, 4), rabbit_fifo:make_purge(), State3),
    ?assertMatch(#{num_messages := 0,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State4)),
    ok.

delayed_retry_backoff_test(Config) ->
    %% Delay should increase with delivery_count (linear backoff).
    %% delivery_count is only incremented when delivery_failed=true,
    %% so we use make_modify with delivery_failed=true.
    %% Each iteration: expire_msgs promotes delayed -> returns -> checkout,
    %% then modify puts it back in delayed with increasing delay.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 5000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 0, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% First modify at ts=100, delivery_count becomes 1, delay=1000*1=1000
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], true, false, #{}),
                           State2),
    ?assertMatch(#{next_delayed_at := 1100}, rabbit_fifo:overview(State3)),
    %% expire_msgs at ts=1100 promotes delayed -> returns -> checkout
    {State4, _, _} = apply(meta(Config, 4, 1100),
                           {timeout, {expire_msgs, shallow}}, State3),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State4)),
    %% Second modify at ts=1200, delivery_count becomes 2, delay=1000*2=2000
    {State5, _, _} = apply(meta(Config, 5, 1200),
                           rabbit_fifo:make_modify(CKey, [MsgId + 1], true, false, #{}),
                           State4),
    ?assertMatch(#{next_delayed_at := 3200}, rabbit_fifo:overview(State5)),
    %% expire_msgs at ts=3200
    {State6, _, _} = apply(meta(Config, 6, 3200),
                           {timeout, {expire_msgs, shallow}}, State5),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State6)),
    %% Third modify at ts=3300, delivery_count becomes 3, delay=1000*3=3000
    {State7, _, _} = apply(meta(Config, 7, 3300),
                           rabbit_fifo:make_modify(CKey, [MsgId + 2], true, false, #{}),
                           State6),
    ?assertMatch(#{next_delayed_at := 6300}, rabbit_fifo:overview(State7)),
    %% expire_msgs at ts=6300
    {State8, _, _} = apply(meta(Config, 8, 6300),
                           {timeout, {expire_msgs, shallow}}, State7),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State8)),
    %% Fourth modify at ts=6400, delivery_count becomes 4, delay=1000*4=4000
    {State9, _, _} = apply(meta(Config, 9, 6400),
                           rabbit_fifo:make_modify(CKey, [MsgId + 3], true, false, #{}),
                           State8),
    ?assertMatch(#{next_delayed_at := 10400}, rabbit_fifo:overview(State9)),
    %% expire_msgs at ts=10400
    {State10, _, _} = apply(meta(Config, 10, 10400),
                            {timeout, {expire_msgs, shallow}}, State9),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State10)),
    %% Fifth modify at ts=10500, delivery_count becomes 5, delay=1000*5=5000 (clamped)
    {State11, _, _} = apply(meta(Config, 11, 10500),
                            rabbit_fifo:make_modify(CKey, [MsgId + 4], true, false, #{}),
                            State10),
    ?assertMatch(#{next_delayed_at := 15500}, rabbit_fifo:overview(State11)),
    %% expire_msgs at ts=15500
    {State12, _, _} = apply(meta(Config, 12, 15500),
                            {timeout, {expire_msgs, shallow}}, State11),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State12)),
    %% Sixth modify at ts=15600, delivery_count becomes 6, delay=1000*6=6000 clamped to 5000
    {State13, _, _} = apply(meta(Config, 13, 15600),
                            rabbit_fifo:make_modify(CKey, [MsgId + 5], true, false, #{}),
                            State12),
    ?assertMatch(#{next_delayed_at := 20600}, rabbit_fifo:overview(State13)),
    ok.

delayed_retry_explicit_delivery_time_test(Config) ->
    %% x-opt-delivery-time annotation should delay message regardless of config
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => disabled},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Modify with x-opt-delivery-time in the future should be delayed
    %% even though delayed_retry is disabled
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], false, false,
                                                   #{<<"x-opt-delivery-time">> => 5000}),
                           State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1,
                   next_delayed_at := 5000}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_explicit_delivery_time_past_test(Config) ->
    %% x-opt-delivery-time in the past should NOT delay.
    %% The consumer still has credit, so the message gets immediately re-checked-out.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => disabled},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], false, false,
                                                   #{<<"x-opt-delivery-time">> => 50}),
                           State2),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_explicit_overrides_config_test(Config) ->
    %% x-opt-delivery-time should override delayed_retry config calculation
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Config would calculate delay as 100 + 1000 = 1100
    %% But explicit x-opt-delivery-time of 9999 should take precedence
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], false, false,
                                                   #{<<"x-opt-delivery-time">> => 9999}),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1,
                   next_delayed_at := 9999}, rabbit_fifo:overview(State3)),
    ok.

delivery_time_on_enqueue_test(Config) ->
    %% A message enqueued with a `dt` annotation (set by rabbit_quorum_queue
    %% when a client provides x-opt-delivery-time in the future) should be
    %% delayed on its very first delivery, not just on redelivery/return.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Msg = mc:set_annotation(dt, 5000, mk_mc(<<"m1">>)),
    {State1, _} = enq_ts(Config, 1, 1, Msg, 100, State0),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1,
                   next_delayed_at := 5000}, rabbit_fifo:overview(State1)),
    ok.

delivery_time_on_enqueue_past_test(Config) ->
    %% A `dt` annotation that has already elapsed by enqueue time should not
    %% delay the message - it should be ready for delivery straight away.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Msg = mc:set_annotation(dt, 50, mk_mc(<<"m1">>)),
    {State1, _} = enq_ts(Config, 1, 1, Msg, 100, State0),
    ?assertMatch(#{num_ready_messages := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State1)),
    ok.

delivery_time_on_untracked_enqueue_test(Config) ->
    %% Untracked enqueues (used for stateless deliveries such as
    %% at-most-once dead-lettering) must also honour a future `dt`
    %% annotation instead of enqueueing straight into the ready queue.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Msg = mc:set_annotation(dt, 5000, mk_mc(<<"m1">>)),
    {State1, _, _} = apply(meta(Config, 1, 100),
                           rabbit_fifo:make_enqueue(undefined, undefined, Msg),
                           State0),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1,
                   next_delayed_at := 5000}, rabbit_fifo:overview(State1)),
    ok.

delayed_retry_counts_towards_limit_test(Config) ->
    %% Delayed messages should count towards max_length limit.
    %% The limit check uses messages_ready + delayed (not checked_out).
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 10000, 10000},
             max_length => 2},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue first message and put it in delayed state
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_return(CKey, [MsgId]),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_ready_messages := 0}, rabbit_fifo:overview(State3)),
    %% Cancel the consumer so new messages stay in ready (not checked out).
    %% This ensures messages_ready_plus_delayed reflects the real count.
    {State4, _, _} = apply(meta(Config, 4, 100),
                           rabbit_fifo:make_checkout(Cid, cancel, #{}),
                           State3),
    %% Enqueue second message (1 delayed + 1 ready = 2, at limit)
    {State5, _} = enq(Config, 5, 2, msg2, State4),
    ?assertEqual(2, rabbit_fifo:query_messages_total(State5)),
    %% Enqueue third message - triggers drop_head since 1 delayed + 2 ready > 2
    {State6, _} = enq(Config, 6, 3, msg3, State5),
    %% Total should still be 2 (one ready message was dropped)
    ?assertEqual(2, rabbit_fifo:query_messages_total(State6)),
    ok.

max_length_drops_delayed_when_nothing_ready_test(Config) ->
    %% Delayed messages count towards max_length but cannot be reached by
    %% take_next_msg, so an overshoot made up entirely of delayed messages
    %% used to leave drop_head with nothing to drop and evaluate_limit0
    %% looping forever inside apply/3.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 1,
             overflow_strategy => drop_head},
    State0 = init(Conf),
    Msg1 = mc:set_annotation(dt, 5000, mk_mc(<<"m1">>)),
    Msg2 = mc:set_annotation(dt, 6000, mk_mc(<<"m2">>)),
    {State1, _} = enq_ts(Config, 1, 1, Msg1, 100, State0),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State1)),
    %% 2 delayed > max_length 1, and there is nothing ready to drop
    {State2, _} = enq_ts(Config, 2, 2, Msg2, 100, State1),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State2)),
    ?assertEqual(1, rabbit_fifo:query_messages_total(State2)),
    ok.

max_length_prefers_ready_over_delayed_test(Config) ->
    %% Ready messages remain the preferred drop_head victims: the delayed
    %% tree is only touched once there is nothing ready or returned left.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 3,
             overflow_strategy => drop_head},
    State0 = init(Conf),
    Delayed = mc:set_annotation(dt, 5000, mk_mc(<<"delayed">>)),
    {State1, _} = enq_ts(Config, 1, 1, Delayed, 100, State0),
    {State2, _} = enq_ts(Config, 2, 2, mk_mc(<<"r1">>), 100, State1),
    {State3, _} = enq_ts(Config, 3, 3, mk_mc(<<"r2">>), 100, State2),
    %% at the limit, nothing dropped yet
    ?assertMatch(#{num_ready_messages := 2,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    %% over the limit: a ready message goes, the delayed one stays
    {State4, _} = enq_ts(Config, 4, 4, mk_mc(<<"r3">>), 100, State3),
    ?assertMatch(#{num_ready_messages := 2,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State4)),
    ?assertEqual(3, rabbit_fifo:query_messages_total(State4)),
    ok.

max_length_drops_soonest_delayed_first_test(Config) ->
    %% Among delayed messages the one with the soonest delivery time is
    %% dropped first.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 2,
             overflow_strategy => drop_head},
    State0 = init(Conf),
    {State1, _} = enq_ts(Config, 1, 1,
                         mc:set_annotation(dt, 1000, mk_mc(<<"soon">>)),
                         100, State0),
    {State2, _} = enq_ts(Config, 2, 2,
                         mc:set_annotation(dt, 10000, mk_mc(<<"later">>)),
                         100, State1),
    ?assertMatch(#{num_delayed_messages := 2,
                   next_delayed_at := 1000}, rabbit_fifo:overview(State2)),
    {State3, _} = enq_ts(Config, 3, 3,
                         mc:set_annotation(dt, 3600000, mk_mc(<<"far">>)),
                         100, State2),
    ?assertMatch(#{num_ready_messages := 0,
                   num_delayed_messages := 2,
                   next_delayed_at := 10000}, rabbit_fifo:overview(State3)),
    ok.

max_length_delayed_drop_accounting_test(Config) ->
    %% A delayed message dropped for max_length is accounted for exactly as
    %% a ready one: it leaves messages_total and the enqueue byte count, and
    %% it is dead lettered with reason maxlen.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 1,
             overflow_strategy => drop_head,
             dead_letter_handler => undefined},
    State0 = init(Conf),
    {State1, _} = enq_ts(Config, 1, 1,
                         mc:set_annotation(dt, 5000, mk_mc(<<"m1">>)),
                         100, State0),
    #{enqueue_message_bytes := Bytes1} = rabbit_fifo:overview(State1),
    {State2, _, Effects} =
        apply(meta(Config, 2, 100, {notify, 2, self()}),
              rabbit_fifo:make_enqueue(
                self(), 2, mc:set_annotation(dt, 6000, mk_mc(<<"m2">>))),
              State1),
    ?assertEqual(1, rabbit_fifo:query_messages_total(State2)),
    #{enqueue_message_bytes := Bytes2} = rabbit_fifo:overview(State2),
    ?assertEqual(Bytes1, Bytes2),
    ?ASSERT_EFF({mod_call, rabbit_global_counters, messages_dead_lettered,
                 [maxlen, rabbit_quorum_queue, disabled, 1]}, Effects),
    ok.

max_length_delayed_drop_removes_deferral_token_test(Config) ->
    %% Dropping a parked message for max_length must take its deferral token
    %% with it, otherwise a later claim resolves a token whose message is
    %% gone.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             max_length => 1,
             overflow_strategy => drop_head},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq_ts(Config, 1, 1, mk_mc(<<"m1">>), 100, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 2}}, State1),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], false, false,
                                                   Anns),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    %% push over the limit with a second delayed message so the parked one
    %% is dropped
    {State4, _} = enq_ts(Config, 4, 2,
                         mc:set_annotation(dt, 20000, mk_mc(<<"m2">>)),
                         100, State3),
    ?assertMatch(#{num_delayed_messages := 1,
                   next_delayed_at := 20000}, rabbit_fifo:overview(State4)),
    %% the token no longer resolves to anything
    {State5, ok, _} = apply(meta(Config, 5, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey, [Token]}),
                            State4),
    ?assertMatch(#{num_checked_out := 0,
                   num_delayed_messages := 1}, rabbit_fifo:overview(State5)),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{
                                                      deferred_claims = #{}}}},
                 State5),
    ok.

delayed_retry_all_command_test(Config) ->
    %% Test that #delayed{op = {retry, all}} moves all delayed messages to returns
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 10000, 10000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue and checkout 3 messages
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    {State3, _} = enq(Config, 3, 3, msg3, State2),
    {State4, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 4, 100, Cid, {auto, {simple_prefetch, 3}}, State3),
    %% Return all 3 messages to put them in delayed state
    {State5, _, _} = apply(meta(Config, 5, 100),
                           rabbit_fifo:make_return(CKey, [MsgId, MsgId+1, MsgId+2]),
                           State4),
    ?assertMatch(#{num_delayed_messages := 3,
                   num_ready_messages := 0}, rabbit_fifo:overview(State5)),
    %% Retry all delayed messages - they get checked out immediately to the consumer
    {State6, {ok, 3}, _} = apply(meta(Config, 6, 100),
                                 rabbit_fifo:make_delayed({retry, all}),
                                 State5),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 3}, rabbit_fifo:overview(State6)),
    ok.

delayed_retry_count_command_test(Config) ->
    %% Test that #delayed{op = {retry, N}} moves only that many messages
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 10000, 10000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue and checkout 3 messages
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    {State3, _} = enq(Config, 3, 3, msg3, State2),
    {State4, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 4, 100, Cid, {auto, {simple_prefetch, 3}}, State3),
    %% Return all 3 messages to put them in delayed state
    {State5, _, _} = apply(meta(Config, 5, 100),
                           rabbit_fifo:make_return(CKey, [MsgId, MsgId+1, MsgId+2]),
                           State4),
    ?assertMatch(#{num_delayed_messages := 3,
                   num_ready_messages := 0}, rabbit_fifo:overview(State5)),
    %% Retry only 2 delayed messages - they get checked out immediately
    {State6, {ok, 2}, _} = apply(meta(Config, 6, 100),
                                 rabbit_fifo:make_delayed({retry, 2}),
                                 State5),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_checked_out := 2}, rabbit_fifo:overview(State6)),
    %% Retry remaining 1 message
    {State7, {ok, 1}, _} = apply(meta(Config, 7, 100),
                                 rabbit_fifo:make_delayed({retry, all}),
                                 State6),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 3}, rabbit_fifo:overview(State7)),
    ok.

delayed_retry_zero_command_test(Config) ->
    %% Test that #delayed{op = {retry, 0}} does nothing
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 10000, 10000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_return(CKey, [MsgId]),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State3)),
    %% Retry 0 messages - should do nothing
    {State4, {ok, 0}, _} = apply(meta(Config, 4, 100),
                                 rabbit_fifo:make_delayed({retry, 0}),
                                 State3),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_ready_messages := 0}, rabbit_fifo:overview(State4)),
    ok.

delayed_retry_empty_command_test(Config) ->
    %% Test that #delayed{op = {retry, _}} on empty delayed queue returns 0
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 10000, 10000}},
    State0 = init(Conf),
    ?assertMatch(#{num_delayed_messages := 0}, rabbit_fifo:overview(State0)),
    {State1, {ok, 0}, _} = apply(meta(Config, 1, 100),
                                 rabbit_fifo:make_delayed({retry, all}),
                                 State0),
    ?assertMatch(#{num_delayed_messages := 0}, rabbit_fifo:overview(State1)),
    {State2, {ok, 0}, _} = apply(meta(Config, 2, 100),
                                 rabbit_fifo:make_delayed({retry, 10}),
                                 State1),
    ?assertMatch(#{num_delayed_messages := 0}, rabbit_fifo:overview(State2)),
    ok.

delayed_assign_deferred_test(Config) ->
    %% Test claiming a deferred message by token for a specific consumer.
    %% A deferral token only parks a message when x-opt-delivery-time is also set.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue a message
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    %% Checkout the message
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 2}}, State1),
    %% Return with deferral token and explicit delivery time via modify
    Token1 = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token1,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey, [MsgId], false, false, Anns),
    {State3, _, _} = apply(meta(Config, 3, 100), Modify, State2),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_checked_out := 0}, rabbit_fifo:overview(State3)),
    %% Claim the deferred message. The consumer has credit, so the claim is
    %% drained straight away.
    Cmd = rabbit_fifo:make_delayed({assign_deferred, CKey, [Token1]}),
    {State4, ok, _} = apply(meta(Config, 4, 100), Cmd, State3),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State4)),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{
                                                      deferred_claims = #{}}}},
                 State4),
    ok.

delayed_assign_deferred_multiple_messages_test(Config) ->
    %% A single deferral token may address more than one message,
    %% e.g. as a result of a ranged DISPOSITION (first =/= last) settling
    %% several deliveries with the same MODIFIED annotations.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue 2 messages.
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    %% Checkout both messages with prefetch 2.
    {State3, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 3, 100, Cid, {auto, {simple_prefetch, 2}}, State2),
    %% Return both in a single modify command under the same token, as a
    %% ranged DISPOSITION would.
    Token = <<"token-shared">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey, [MsgId, MsgId + 1], false, false, Anns),
    {State4, _, _} = apply(meta(Config, 4, 100), Modify, State3),
    ?assertMatch(#{num_delayed_messages := 2,
                   num_checked_out := 0}, rabbit_fifo:overview(State4)),
    %% Claiming the shared token returns both messages.
    Cmd = rabbit_fifo:make_delayed({assign_deferred, CKey, [Token]}),
    {State5, ok, _} = apply(meta(Config, 5, 100), Cmd, State4),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 2}, rabbit_fifo:overview(State5)),
    %% The token is now fully consumed: claiming it again finds nothing.
    Cmd2 = rabbit_fifo:make_delayed({assign_deferred, CKey, [Token]}),
    {State6, ok, _} = apply(meta(Config, 6, 100), Cmd2, State5),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 2}, rabbit_fifo:overview(State6)),
    ok.

delayed_assign_deferred_insufficient_credit_test(Config) ->
    %% Claiming does not depend on link credit: the messages stay parked and
    %% claimed until enough credit arrives, over as many credit top-ups as it
    %% takes, and the client does not have to submit the token again.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    %% A credited consumer never replenishes its own credit, so the test
    %% controls exactly how much is available.
    {State3, #{key := CKey}, _} =
        checkout_ts(Config, 3, 100, Cid, {auto, {credited, 0}}, State2),
    {State4, _} = credit(Config, CKey, 4, 2, 0, false, State3),
    ?assertMatch(#{num_checked_out := 2}, rabbit_fifo:overview(State4)),
    %% Park both under one token.
    Token = <<"token-shared">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey, [0, 1], false, false, Anns),
    {State5, _, _} = apply(meta(Config, 5, 100), Modify, State4),
    ?assertMatch(#{num_delayed_messages := 2,
                   num_checked_out := 0}, rabbit_fifo:overview(State5)),
    %% Claim with no credit at all: nothing is delivered, both stay parked.
    Cmd = rabbit_fifo:make_delayed({assign_deferred, CKey, [Token]}),
    {State6, ok, _} = apply(meta(Config, 6, 100), Cmd, State5),
    ?assertMatch(#{num_delayed_messages := 2,
                   num_checked_out := 0}, rabbit_fifo:overview(State6)),
    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey := #consumer{
                                           deferred_claims = #{Token := [_, _]}}}},
                 State6),
    %% One credit delivers one of them, the other stays parked and claimed.
    {State7, _} = credit(Config, CKey, 7, 1, 2, false, State6),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_checked_out := 1}, rabbit_fifo:overview(State7)),
    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey := #consumer{
                                           deferred_claims = #{Token := [_]}}}},
                 State7),
    %% More credit drains the rest without the token being submitted again.
    {State8, _} = credit(Config, CKey, 8, 1, 3, false, State7),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 2}, rabbit_fifo:overview(State8)),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{
                                                      deferred_claims = #{}}}},
                 State8),
    ok.

delayed_assign_deferred_released_on_consumer_disconnect_timeout_test(Config) ->
    %% A competing consumer that claims a token and then never comes back
    %% (its node partitions and the client reconnects as a different
    %% consumer instead) must not strand the token on the dead entry: once
    %% its disconnected timeout returns its other messages, the claim must
    %% go back to the shared map so another consumer can claim it.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    CPid1 = test_util:fake_pid(n1@banana),
    Cid1 = {?FUNCTION_NAME_B, CPid1},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey1, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid1, {auto, {credited, 0}}, State1),
    {State3, _} = credit(Config, CKey1, 3, 1, 0, false, State2),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey1, [MsgId], false, false, Anns),
    {State4, _, _} = apply(meta(Config, 4, 100), Modify, State3),
    %% consumer 1 has no credit, so the claim just parks on it
    Cmd1 = rabbit_fifo:make_delayed({assign_deferred, CKey1, [Token]}),
    {State5, ok, _} = apply(meta(Config, 5, 100), Cmd1, State4),
    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey1 := #consumer{
                                           deferred_claims = #{Token := [_]}}}},
                 State5),
    %% consumer 1's node disconnects, and the disconnected timeout fires
    {State6, _, _} = apply(meta(Config, 6, 100),
                           {down, CPid1, noconnection}, State5),
    {State7, _, _} = apply(meta(Config, 7, 200),
                           {timeout, {consumer_disconnected_timeout, CKey1}},
                           State6),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey1 := #consumer{
                                                      deferred_claims = #{}}}},
                 State7),
    %% a different consumer can now claim the same token
    CPid2 = test_util:fake_pid(n2@banana),
    Cid2 = {?FUNCTION_NAME_B, CPid2},
    {State8, #{key := CKey2}, _} =
        checkout_ts(Config, 8, 300, Cid2, {auto, {simple_prefetch, 1}}, State7),
    Cmd2 = rabbit_fifo:make_delayed({assign_deferred, CKey2, [Token]}),
    {State9, ok, _} = apply(meta(Config, 9, 300), Cmd2, State8),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State9)),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey2 := #consumer{
                                                      deferred_claims = #{}}}},
                 State9),
    ok.

delayed_assign_deferred_precedence_test(Config) ->
    %% A claimed message is delivered ahead of the ready backlog: the credit
    %% granted alongside a claim must reach the messages the client asked for,
    %% not whatever else happens to be queued.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    {State3, #{key := CKey}, _} =
        checkout_ts(Config, 3, 100, Cid, {auto, {credited, 0}}, State2),
    %% Take msg1 only, leaving msg2 ready.
    {State4, _} = credit(Config, CKey, 4, 1, 0, false, State3),
    ?assertMatch(#{num_checked_out := 1,
                   num_ready_messages := 1}, rabbit_fifo:overview(State4)),
    %% Park msg1 under a token.
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey, [0], false, false, Anns),
    {State5, _, _} = apply(meta(Config, 5, 100), Modify, State4),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_ready_messages := 1}, rabbit_fifo:overview(State5)),
    %% Claim it while there is no credit, then grant exactly one credit.
    Cmd = rabbit_fifo:make_delayed({assign_deferred, CKey, [Token]}),
    {State6, ok, _} = apply(meta(Config, 6, 100), Cmd, State5),
    {State7, _} = credit(Config, CKey, 7, 1, 1, false, State6),
    %% The parked message went out and msg2 is still waiting its turn.
    ?assertMatch(#{num_delayed_messages := 0,
                   num_ready_messages := 1,
                   num_checked_out := 1}, rabbit_fifo:overview(State7)),
    ok.

delayed_assign_deferred_exclusive_test(Config) ->
    %% Claiming takes the token out of the shared deferred map, so two
    %% consumers can never be assigned the same parked message.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    C1 = {<<"ctag-1">>, self()},
    C2 = {<<"ctag-2">>, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey1}, _} =
        checkout_ts(Config, 2, 100, C1, {auto, {credited, 0}}, State1),
    {State3, _} = credit(Config, CKey1, 3, 1, 0, false, State2),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    {State4, _, _} = apply(meta(Config, 4, 100),
                           rabbit_fifo:make_modify(CKey1, [0], false, false, Anns),
                           State3),
    %% The first consumer claims the token while it has no credit.
    {State5, ok, _} = apply(meta(Config, 5, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey1, [Token]}),
                            State4),
    %% A second, credited consumer claims the very same token.
    {State6, #{key := CKey2}, _} =
        checkout_ts(Config, 6, 100, C2, {auto, {credited, 0}}, State5),
    {State7, _} = credit(Config, CKey2, 7, 1, 0, false, State6),
    {State8, ok, _} = apply(meta(Config, 8, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey2, [Token]}),
                            State7),
    %% It gets nothing: the message is still parked, still the first
    %% consumer's, even though the second one is the one with credit.
    ?assertMatch(#{num_delayed_messages := 1,
                   num_checked_out := 0}, rabbit_fifo:overview(State8)),
    ?assertMatch(#rabbit_fifo{consumers =
                              #{CKey1 := #consumer{
                                            deferred_claims = #{Token := [_]}},
                                CKey2 := #consumer{deferred_claims = #{}}}},
                 State8),
    %% Crediting the first consumer delivers it.
    {State9, _} = credit(Config, CKey1, 9, 1, 1, false, State8),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State9)),
    ok.

delayed_assign_deferred_released_on_cancel_test(Config) ->
    %% A claim is a lease, not a destructive take: when the consumer holding
    %% it goes away the still-parked messages become claimable again instead
    %% of being reachable only by their delivery time.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    C1 = {<<"ctag-1">>, self()},
    C2 = {<<"ctag-2">>, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey1}, _} =
        checkout_ts(Config, 2, 100, C1, {auto, {credited, 0}}, State1),
    {State3, _} = credit(Config, CKey1, 3, 1, 0, false, State2),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    {State4, _, _} = apply(meta(Config, 4, 100),
                           rabbit_fifo:make_modify(CKey1, [0], false, false, Anns),
                           State3),
    {State5, ok, _} = apply(meta(Config, 5, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey1, [Token]}),
                            State4),
    %% Cancel the claiming consumer while the message is still parked.
    {State6, _, _} = apply(meta(Config, 6, 100),
                           rabbit_fifo:make_checkout(C1, cancel, #{}), State5),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State6)),
    %% Another consumer can now claim the same token and receive the message.
    {State7, #{key := CKey2}, _} =
        checkout_ts(Config, 7, 100, C2, {auto, {credited, 0}}, State6),
    {State8, _} = credit(Config, CKey2, 8, 1, 0, false, State7),
    {State9, ok, _} = apply(meta(Config, 9, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey2, [Token]}),
                            State8),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State9)),
    ok.

delayed_assign_deferred_released_on_waiting_consumer_down_test(Config) ->
    %% A claim held by a waiting (non-active) single-active-consumer backup
    %% must also be released back to the shared deferred map when that
    %% consumer's channel goes down, the same as when it's cancelled
    %% explicitly.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             single_active_consumer_on => true},
    State0 = init(Conf),
    Pid2 = spawn(fun() -> ok end),
    C1 = {<<"ctag-1">>, self()},
    C2 = {<<"ctag-2">>, Pid2},
    CK1 = ?LINE,
    CK2 = ?LINE,
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    Entries = [
               {CK1, make_checkout(C1, {auto, {credited, 0}}, #{})},
               {CK2, make_checkout(C2, {auto, {credited, 0}}, #{})}
              ],
    {State2, _} = run_log(Config, State1, Entries),
    ?assertMatch(#{single_active_consumer_id := C1,
                   single_active_num_waiting_consumers := 1},
                 rabbit_fifo:overview(State2)),
    %% The active consumer parks the message under a token.
    {State3, _} = credit(Config, CK1, 3, 1, 0, false, State2),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    {State4, _, _} = apply(meta(Config, 4, 100),
                           rabbit_fifo:make_modify(CK1, [0], false, false, Anns),
                           State3),
    %% The waiting backup consumer claims it while it's still inactive.
    {State5, ok, _} = apply(meta(Config, 5, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CK2, [Token]}),
                            State4),
    ?assertMatch(#rabbit_fifo{waiting_consumers =
                              [{CK2, #consumer{
                                        deferred_claims = #{Token := [_]}}}]},
                 State5),
    %% Its channel goes down while it's still waiting, without ever having
    %% been credited enough to collect the claim.
    {State6, _, _} = apply(meta(Config, 6, 100), {down, Pid2, noproc}, State5),
    ?assertMatch(#{single_active_num_waiting_consumers := 0}, rabbit_fifo:overview(State6)),
    %% The token was released, not lost: it is claimable again.
    ?assertMatch(#rabbit_fifo{waiting_consumers = [],
                              delayed = #delayed{deferred = #{Token := [_]}}},
                 State6),
    ok.

delayed_assign_deferred_delivery_time_still_fires_test(Config) ->
    %% A claim does not pin a message: if the client never grants the credit
    %% to collect it, the delivery time still promotes it into normal
    %% circulation and the stale claim is dropped.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {credited, 0}}, State1),
    {State3, _} = credit(Config, CKey, 3, 1, 0, false, State2),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 5000},
    {State4, _, _} = apply(meta(Config, 4, 100),
                           rabbit_fifo:make_modify(CKey, [0], false, false, Anns),
                           State3),
    {State5, ok, _} = apply(meta(Config, 5, 100),
                            rabbit_fifo:make_delayed(
                              {assign_deferred, CKey, [Token]}),
                            State4),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State5)),
    %% The delivery time passes with the consumer still out of credit.
    {State6, _, _} = apply(meta(Config, 6, 5000),
                           {timeout, {expire_msgs, shallow}}, State5),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_ready_messages := 1}, rabbit_fifo:overview(State6)),
    %% The message is delivered by the ordinary path. The claim now points at
    %% nothing; it is dropped the next time it is consulted.
    {State7, _} = credit(Config, CKey, 7, 1, 1, false, State6),
    ?assertMatch(#{num_ready_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State7)),
    ok.

delayed_assign_deferred_not_found_test(Config) ->
    %% A token that was never issued is silently skipped, alongside one that
    %% resolves.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    %% Enqueue a message
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    %% Checkout the message
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 2}}, State1),
    %% Return with deferral token and explicit delivery time
    Token1 = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token1,
             <<"x-opt-delivery-time">> => 10000},
    Mod = rabbit_fifo:make_modify(CKey, [MsgId], false, false, Anns),
    {State3, _, _} = apply(meta(Config, 3, 100), Mod, State2),
    %% Claim one valid and one unknown token
    Tokens = [Token1, <<"invalid-token">>],
    Cmd = rabbit_fifo:make_delayed({assign_deferred, CKey, Tokens}),
    {State4, ok, _} = apply(meta(Config, 4, 100), Cmd, State3),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State4)),
    ?assertMatch(#rabbit_fifo{consumers = #{CKey := #consumer{
                                                      deferred_claims = #{}}}},
                 State4),
    ok.

delayed_assign_deferred_consumer_not_found_test(Config) ->
    %% A claim for a consumer that does not exist is ignored
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    {State, ok, []} =
        apply(meta(Config, 1, 100),
              rabbit_fifo:make_delayed({assign_deferred, 999, [<<"token">>]}),
              State0),
    ?assertMatch(#{num_consumers := 0,
                   num_delayed_messages := 0,
                   num_checked_out := 0}, rabbit_fifo:overview(State)),
    ok.

delayed_retry_monotonic_timestamp_test(Config) ->
    %% Verify that the delay is calculated from the command timestamp.
    %% return_one uses max(last_command_time, Ts) to guard against
    %% non-monotonic Ra timestamps. Since apply/3 sets
    %% last_command_time = Ts before calling apply_/3, the effective
    %% baseline is always the return command's own timestamp.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Return at timestamp 300. Delay = 1000, so ready_at = 1300.
    {State3, _, _} = apply(meta(Config, 3, 300),
                           rabbit_fifo:make_return(CKey, [MsgId]),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1,
                   next_delayed_at := 1300}, rabbit_fifo:overview(State3)),
    %% expire_msgs at 1299 should not promote the message
    {State4, _, _} = apply(meta(Config, 4, 1299),
                           {timeout, {expire_msgs, shallow}},
                           State3),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo:overview(State4)),
    %% expire_msgs at 1300 should promote and deliver the message
    {State5, _, _} = apply(meta(Config, 5, 1300),
                           {timeout, {expire_msgs, shallow}},
                           State4),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State5)),
    ok.

delayed_retry_consumer_down_test(Config) ->
    %% When a consumer process dies, return_all is called with
    %% DeliveryFailed = true (Reason == down). With delayed_retry
    %% configured for failed deliveries, messages should be delayed.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {failed, 1000, 1000}},
    State0 = init(Conf),
    CPid = test_util:fake_pid(n1),
    Cid = {?FUNCTION_NAME_B, CPid},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, _} = enq(Config, 2, 2, msg2, State1),
    {State3, #{}, _} =
        checkout_ts(Config, 3, 100, Cid, {auto, {simple_prefetch, 2}}, State2),
    ?assertMatch(#{num_checked_out := 2}, rabbit_fifo:overview(State3)),
    %% Consumer process dies. return_all passes DeliveryFailed = true
    %% because Reason == down, so both messages should be delayed.
    {State4, _, _} = apply(meta(Config, 4, 100), {down, CPid, noproc}, State3),
    ?assertMatch(#{num_checked_out := 0,
                   num_delayed_messages := 2,
                   num_ready_messages := 0}, rabbit_fifo:overview(State4)),
    ok.

delayed_retry_consumer_disconnect_timeout_test(Config) ->
    %% When a consumer is suspected down and the disconnected timeout
    %% fires, return_all is called with DeliveryFailed = false.
    %% With delayed_retry = {failed, ...}, messages should NOT be
    %% delayed (only failed deliveries are delayed in this mode).
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {failed, 1000, 1000}},
    State0 = init(Conf),
    CPid = test_util:fake_pid(n1@banana),
    Cid = {?FUNCTION_NAME_B, CPid},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State2)),
    %% Node disconnects — consumer is marked as suspected_down
    {State3, _, _} = apply(meta(Config, 3, 100),
                           {down, CPid, noconnection}, State2),
    %% Disconnected timeout fires — return_all with DeliveryFailed = false.
    %% With {failed, ...} mode, non-failed returns are not delayed.
    {State4, _, _} = apply(meta(Config, 4, 200),
                           {timeout, {consumer_disconnected_timeout, CKey}},
                           State3),
    ?assertMatch(#{num_delayed_messages := 0}, rabbit_fifo:overview(State4)),
    ok.

delayed_retry_consumer_down_returned_mode_test(Config) ->
    %% With delayed_retry = {returned, ...}, consumer death (down)
    %% passes DeliveryFailed = true, so messages should NOT be delayed
    %% (returned mode only delays non-failed returns).
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {returned, 1000, 1000}},
    State0 = init(Conf),
    CPid = test_util:fake_pid(n1),
    Cid = {?FUNCTION_NAME_B, CPid},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State2)),
    %% Consumer dies — DeliveryFailed = true.
    %% With {returned, ...} mode, failed deliveries are not delayed.
    {State3, _, _} = apply(meta(Config, 3, 100), {down, CPid, noproc}, State2),
    ?assertMatch(#{num_delayed_messages := 0}, rabbit_fifo:overview(State3)),
    ok.

delayed_retry_consumer_disconnect_all_mode_test(Config) ->
    %% With delayed_retry = {all, ...}, the disconnected timeout
    %% fires with DeliveryFailed = false, and all returns are delayed.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000}},
    State0 = init(Conf),
    CPid = test_util:fake_pid(n1@banana),
    Cid = {?FUNCTION_NAME_B, CPid},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    ?assertMatch(#{num_checked_out := 1}, rabbit_fifo:overview(State2)),
    %% Node disconnects
    {State3, _, _} = apply(meta(Config, 3, 100),
                           {down, CPid, noconnection}, State2),
    %% Disconnected timeout fires — return_all with DeliveryFailed = false.
    %% With {all, ...} mode, all returns are delayed.
    {State4, _, _} = apply(meta(Config, 4, 200),
                           {timeout, {consumer_disconnected_timeout, CKey}},
                           State3),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_ready_messages := 0}, rabbit_fifo:overview(State4)),
    ok.

delayed_retry_delivery_limit_takes_precedence_test(Config) ->
    %% When a message exceeds the delivery_limit, it should be
    %% dead-lettered rather than delayed, even when delayed_retry
    %% is configured.
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delayed_retry => {all, 1000, 1000},
             delivery_limit => 1},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% First modify with delivery_failed=true: delivery_count becomes 1.
    %% delivery_count (1) <= delivery_limit (1), so the message is delayed.
    {State3, _, _} = apply(meta(Config, 3, 100),
                           rabbit_fifo:make_modify(CKey, [MsgId], true, false, #{}),
                           State2),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_messages := 1}, rabbit_fifo:overview(State3)),
    %% Promote the delayed message and deliver it
    {State4, _, _} = apply(meta(Config, 4, 1200),
                           {timeout, {expire_msgs, shallow}},
                           State3),
    ?assertMatch(#{num_checked_out := 1,
                   num_delayed_messages := 0}, rabbit_fifo:overview(State4)),
    %% Second modify with delivery_failed=true: delivery_count becomes 2.
    %% delivery_count (2) > delivery_limit (1), so the message is
    %% dead-lettered (discarded), not delayed.
    {State5, _, _} = apply(meta(Config, 5, 1200),
                           rabbit_fifo:make_modify(CKey, [MsgId + 1], true, false, #{}),
                           State4),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 0,
                   num_messages := 0}, rabbit_fifo:overview(State5)),
    ok.

run_log(Config, InitState, Entries) ->
    run_log(rabbit_fifo, Config, InitState, Entries, fun (_) -> true end).

run_log(Config, InitState, Entries, Invariant) ->
    run_log(rabbit_fifo, Config, InitState, Entries, Invariant).

run_log(Module, Config, InitState, Entries, Invariant) ->
    lists:foldl(
      fun
          ({assert, Fun}, {Acc0, Efx0}) ->
              _ = Fun(Acc0),
              {Acc0, Efx0};
          (drop_effects,{Acc, _}) ->
              {Acc, []};
          (dump_state,{Acc, _}) ->
              ct:pal("State ~p", [Acc]),
              {Acc, []};
          ({assert_effs, Fun}, {Acc0, Efx0}) ->
              _ = Fun(Efx0),
              {Acc0, Efx0};
          ({Idx, E}, {Acc0, Efx0}) ->
              case Module:apply(meta(Config, Idx, Idx, {notify, Idx, self()}),
                                E, Acc0) of
                  {Acc, _, Efx} when is_list(Efx) ->
                      ?assert(Invariant(Acc)),
                      {Acc, Efx0 ++ Efx};
                  {Acc, _, Efx}  ->
                      ?assert(Invariant(Acc)),
                      {Acc, Efx0 ++ [Efx]};
                  {Acc, _}  ->
                      ?assert(Invariant(Acc)),
                      {Acc, Efx0}
              end
      end, {InitState, []}, Entries).


%% AUX Tests

aux_test(_) ->
    _ = ra_machine_ets:start_link(),
    Aux = init_aux(aux_test),
    LastApplied = 0,
    State0 = #{machine_state =>
               init(#{name => ?FUNCTION_NAME,
                      queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                      single_active_consumer_on => false}),
               log => mock_log,
               cfg => #cfg{},
               last_applied => LastApplied},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    {no_reply, _Aux, _, []} = handle_aux(leader, cast, tick, Aux, State0),
    meck:unload(),
    ok.

aux_return_test(_) ->
    _ = ra_machine_ets:start_link(),
    Aux = init_aux(?FUNCTION_NAME),
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
             delivery_limit => -1},
    Ret = rabbit_fifo:make_return(?LINE, [0]),
    Cmd = {Ret, 1, self()},
    %% Without a limit the return becomes a requeue, which needs the consumer.
    RaAux0 = #{machine_state => init(Conf)},
    ?assertMatch({no_reply, _, _}, handle_aux(leader, cast, Cmd, Aux, RaAux0)),
    RaAux1 = #{machine_state => init(Conf#{acquired_limit => 1})},
    ?assertMatch({no_reply, _, _, [{append, Ret, {notify, 1, _}}]},
                 handle_aux(leader, cast, Cmd, Aux, RaAux1)),
    ok.

aux_decorators_test(_) ->
    _ = ra_machine_ets:start_link(),
    Aux0 = init_aux(?FUNCTION_NAME),
    RaAux = #{machine_state =>
              init(#{name => ?FUNCTION_NAME,
                     queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                     single_active_consumer_on => false}),
              log => mock_log,
              cfg => #cfg{},
              last_applied => 0},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    ok = meck:new(ra_aux, [passthrough]),
    meck:expect(ra_aux, effective_machine_version,
                fun (_) -> rabbit_fifo:version() end),
    meck:expect(ra_aux, wal_fill_ratio, fun (_) -> 0.0 end),
    ok = meck:new(rabbit_quorum_queue, [passthrough]),
    meck:expect(rabbit_quorum_queue, has_decorators, fun (_) -> false end),
    {no_reply, Aux1, _, Effects1} = handle_aux(leader, cast, eval, Aux0, RaAux),
    ?assertNot(has_notify_decorators(Effects1)),
    {no_reply, Aux2, _, Effects2} = handle_aux(leader, cast, eval, Aux1, RaAux),
    ?assertNot(has_notify_decorators(Effects2)),
    ?assertEqual(1, meck:num_calls(rabbit_quorum_queue, has_decorators, '_')),

    meck:expect(rabbit_quorum_queue, has_decorators, fun (_) -> true end),
    {no_reply, Aux3, _, Effects3} = handle_aux(leader, cast, eval, Aux2, RaAux),
    ?assertNot(has_notify_decorators(Effects3)),
    ?assertEqual(1, meck:num_calls(rabbit_quorum_queue, has_decorators, '_')),
    meck:expect(rabbit_quorum_queue, handle_tick, fun (_, _, _) -> undefined end),
    Tick = {handle_tick, [rabbit_misc:r("/", queue, ?FUNCTION_NAME_B), #{}, []]},
    {no_reply, Aux4, _, Effects4} = handle_aux(leader, cast, Tick, Aux3, RaAux),
    ?assert(has_notify_decorators(Effects4)),
    {no_reply, Aux5, _, Effects5} = handle_aux(leader, cast, eval, Aux4, RaAux),
    ?assertNot(has_notify_decorators(Effects5)),
    ?assertEqual(2, meck:num_calls(rabbit_quorum_queue, has_decorators, '_')),

    meck:expect(rabbit_quorum_queue, has_decorators, fun (_) -> false end),
    {no_reply, Aux6, _, Effects6} = handle_aux(leader, cast, Tick, Aux5, RaAux),
    ?assertNot(has_notify_decorators(Effects6)),
    meck:expect(rabbit_quorum_queue, has_decorators, fun (_) -> true end),
    {no_reply, Aux7, _, Effects7} = handle_aux(leader, cast, Tick, Aux6, RaAux),
    ?assert(has_notify_decorators(Effects7)),
    {no_reply, Aux8, _, Effects8} = handle_aux(leader, cast, Tick, Aux7, RaAux),
    ?assertNot(has_notify_decorators(Effects8)),

    {no_reply, Aux9, _, []} = handle_aux(follower, cast, Tick, Aux8, RaAux),
    {no_reply, _, _, _} = handle_aux(leader, cast, eval, Aux9, RaAux),
    ?assertEqual(6, meck:num_calls(rabbit_quorum_queue, has_decorators, '_')),
    meck:unload(),
    ok.

aux_delayed_timer_capped_test(Config) ->
    _ = ra_machine_ets:start_link(),
    Aux0 = init_aux(?FUNCTION_NAME),
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    Far = erlang:system_time(nanosecond),
    Msg = mc:set_annotation(dt, Far, mk_mc(<<"m1">>)),
    {State, _} = enq_ts(Config, 1, 1, Msg, 100, init(Conf)),
    RaAux = #{machine_state => State,
              log => mock_log,
              cfg => #cfg{},
              last_applied => 0},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    ok = meck:new(ra_aux, [passthrough]),
    meck:expect(ra_aux, effective_machine_version,
                fun (_) -> rabbit_fifo:version() end),
    meck:expect(ra_aux, wal_fill_ratio, fun (_) -> 0.0 end),
    ok = meck:new(rabbit_quorum_queue, [passthrough]),
    meck:expect(rabbit_quorum_queue, has_decorators, fun (_) -> false end),
    {no_reply, _, _, Effects} = handle_aux(leader, cast, eval, Aux0, RaAux),
    meck:unload(),
    [{timer, expire_msgs, Timeout, {abs, true}}] =
        [E || {timer, expire_msgs, _, _} = E <- Effects],
    ?assert(Timeout - erlang:system_time(millisecond) < 365 * 86_400_000 + 1000),
    ok.

has_notify_decorators(Effects) ->
    lists:any(fun ({mod_call, rabbit_quorum_queue, spawn_notify_decorators, _}) ->
                      true;
                  (_) ->
                      false
              end, Effects).

%% covers upgrades from aux states as old as 3.13, e.g. 3.13 -> 4.2 -> 4.3
aux_upgrade_from_v1_test(_) ->
    _ = ra_machine_ets:start_link(),
    Name = ?FUNCTION_NAME,
    %% shape of the aux state as used by rabbit_fifo_v0 / rabbit_fifo_v1
    AuxV1 = {aux, Name, unused_capacity, unused_gc},
    LastApplied = 0,
    State0 = #{machine_state =>
               init(#{name => Name,
                      queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                      single_active_consumer_on => false}),
               log => mock_log,
               cfg => #cfg{},
               last_applied => LastApplied},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    {no_reply, Aux, _, []} = handle_aux(leader, cast, tick, AuxV1, State0),
    ?assertEqual(aux_v5, element(1, Aux)),
    ?assertEqual(Name, element(2, Aux)),
    meck:unload(),
    ok.

aux_upgrade_from_v2_test(_) ->
    _ = ra_machine_ets:start_link(),
    Name = ?FUNCTION_NAME,
    %% shape of the aux state as used by an earlier version of rabbit_fifo
    AuxV2 = {aux_v2, Name, unused_last_decorators_state, unused_capacity,
              unused_gc, unused_tick_pid, unused_cache},
    LastApplied = 0,
    State0 = #{machine_state =>
               init(#{name => Name,
                      queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                      single_active_consumer_on => false}),
               log => mock_log,
               cfg => #cfg{},
               last_applied => LastApplied},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    {no_reply, Aux, _, []} = handle_aux(leader, cast, tick, AuxV2, State0),
    ?assertEqual(aux_v5, element(1, Aux)),
    ?assertEqual(Name, element(2, Aux)),
    meck:unload(),
    ok.

aux_upgrade_from_v3_test(_) ->
    _ = ra_machine_ets:start_link(),
    Name = ?FUNCTION_NAME,
    %% shape of the aux state as used by an earlier version of rabbit_fifo
    AuxV3 = {aux_v3, Name, unused_last_decorators_state, unused_capacity,
             {aux_gc, 0}, unused_tick_pid, unused_cache, unused_last_checkpoint,
             unused_bytes_in, unused_bytes_out},
    LastApplied = 0,
    State0 = #{machine_state =>
               init(#{name => Name,
                      queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                      single_active_consumer_on => false}),
               log => mock_log,
               cfg => #cfg{},
               last_applied => LastApplied},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    {no_reply, Aux, _, []} = handle_aux(leader, cast, tick, AuxV3, State0),
    ?assertEqual(aux_v5, element(1, Aux)),
    ?assertEqual(Name, element(2, Aux)),
    meck:unload(),
    ok.

aux_upgrade_from_v4_test(_) ->
    _ = ra_machine_ets:start_link(),
    Name = ?FUNCTION_NAME,
    %% shape of the aux state as used by an earlier version of rabbit_fifo,
    %% before per-node ingress tracking was added
    AuxV4 = {aux_v4, Name, unused_last_decorators_state, unused_consumer_timeout,
             {aux_gc, 0}, unused_tick_pid, unused_cache, unused_last_checkpoint},
    LastApplied = 0,
    State0 = #{machine_state =>
               init(#{name => Name,
                      queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                      single_active_consumer_on => false}),
               log => mock_log,
               cfg => #cfg{},
               last_applied => LastApplied},
    ok = meck:new(ra_log, []),
    meck:expect(ra_log, last_index_term, fun (_) -> {0, 0} end),
    {no_reply, Aux, _, []} = handle_aux(leader, cast, tick, AuxV4, State0),
    ?assertEqual(aux_v5, element(1, Aux)),
    ?assertEqual(Name, element(2, Aux)),
    meck:unload(),
    ok.

%% machine version conversion test

machine_version_test(Config) ->
    ModV7 = rabbit_fifo_v7,
    S0 = ModV7:init(#{name => ?FUNCTION_NAME,
                      queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>)}),
    Idx = 1,

    Cid = {atom_to_binary(?FUNCTION_NAME, utf8), self()},
    Entries = [
               {1, rabbit_fifo_v7:make_enqueue(self(), 1, banana)},
               {2, rabbit_fifo_v7:make_enqueue(self(), 2, apple)},
               {3, rabbit_fifo_v7:make_checkout(Cid,
                                                {auto, {simple_prefetch, 1}},
                                                #{})}
              ],
    {S1, _Effects} = run_log(rabbit_fifo_v7, Config, S0, Entries,
                             fun (_) -> true end),
    Self = self(),
    {#rabbit_fifo{enqueuers = #{Self := #enqueuer{}},
                  consumers = #{3 := #consumer{cfg = #consumer_cfg{priority = 0}}},
                  service_queue = S,
                  messages = Msgs}, ok,
     [_|_]} = apply(meta(Config, Idx), {machine_version, 7, 10}, S1),

    ?assertEqual(1, rabbit_fifo_pq:len(Msgs)),
    ?assert(priority_queue:is_queue(S)),
    ok.

machine_version_waiting_consumer_test(Config) ->
    V0 = rabbit_fifo_v7,
    S0 = V0:init(#{name => ?FUNCTION_NAME,
                   queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>)}),
    Idx = 1,

    Cid = {atom_to_binary(?FUNCTION_NAME, utf8), self()},
    Entries = [
               {1, rabbit_fifo_v7:make_enqueue(self(), 1, banana)},
               {2, rabbit_fifo_v7:make_enqueue(self(), 2, apple)},
               {3, rabbit_fifo_v7:make_checkout(Cid,
                                                {auto, {simple_prefetch, 5}},
                                                #{})}
              ],
    {S1, _Effects} = run_log(rabbit_fifo_v7, Config, S0, Entries,
                             fun (_) -> true end),
    Self = self(),
    {#rabbit_fifo{enqueuers = #{Self := #enqueuer{}},
                  consumers = #{3 := #consumer{cfg =
                                                 #consumer_cfg{priority = 0}}},
                  service_queue = S,
                  messages = Msgs}, ok, _} = apply(meta(Config, Idx),
                                                    {machine_version, 7, 10}, S1),
    %% validate message conversion to lqueue
    ?assertEqual(0, rabbit_fifo_pq:len(Msgs)),
    ?assert(priority_queue:is_queue(S)),
    ?assertEqual(1, priority_queue:len(S)),
    ok.

convert_v7_to_v10_test(Config) ->
    ConfigV7 = [{machine_version, 7} | Config],
    ConfigV10 = [{machine_version, 10} | Config],

    EPid = test_util:fake_pid(node()),
    Pid1 = test_util:fake_pid(node()),
    Cid1 = {ctag1, Pid1},
    Cid2 = {ctag2, self()},
    MaxCredits = 2,
    Entries = [
               {1, rabbit_fifo_v7:make_enqueue(EPid, 1, banana)},
               {2, rabbit_fifo_v7:make_enqueue(EPid, 2, apple)},
               {3, rabbit_fifo_v7:make_enqueue(EPid, 3, orange)},
               {4, make_checkout(Cid1, {auto, 10, credited}, #{})},
               {5, make_checkout(Cid2, {auto, MaxCredits, simple_prefetch},
                                 #{prefetch => MaxCredits})},
               {6, {down, Pid1, noconnection}}
              ],

    %% run log in v3
    Name = ?FUNCTION_NAME,
    Init = rabbit_fifo_v7:init(
             #{name => Name,
               queue_resource => rabbit_misc:r("/", queue, atom_to_binary(Name))}),
    {StateV7, _} = run_log(rabbit_fifo_v7, ConfigV7, Init, Entries,
                           fun (_) -> true end),
    {#rabbit_fifo{consumers = Consumers}, ok, _} =
        apply(meta(ConfigV10, ?LINE), {machine_version, 7, 10}, StateV7),

    ?assertMatch(#consumer{status = {suspected_down, up}},
                 maps:get(Cid1, Consumers)),
    ok.

versioned_query_resolves_frozen_module_test(Config) ->
    %% A queue whose effective machine version is still 8 holds a v8-shaped
    %% state, which the v9 query functions cannot match. local_query/3
    %% catches that and retries via versioned_query/3, which must resolve
    %% the frozen module from the version reported in the query context.
    ConfigV8 = [{machine_version, 8} | Config],
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    S0 = rabbit_fifo_v8:init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {S1, _, _} = rabbit_fifo_v8:apply(
                   meta(ConfigV8, 1, 0, {notify, 1, self()}),
                   rabbit_fifo_v8:make_enqueue(self(), 1, msg1), S0),
    {S2, {ok, _}, _} =
        rabbit_fifo_v8:apply(
          meta(ConfigV8, 2, 100),
          rabbit_fifo_v8:make_checkout(Cid, {auto, {simple_prefetch, 1}}, #{}),
          S1),

    %% the v9 module cannot read a v8 state, and neither can v7, which is
    %% what local_query/3 used to fall back to unconditionally
    ?assertError(function_clause, rabbit_fifo:query_consumers(S2)),
    ?assertError(function_clause, rabbit_fifo_v7:query_consumers(S2)),

    %% resolving the module from the context does read it
    Ctx = #{index => 2, term => 1, machine_version => 8},
    Consumers = rabbit_fifo_client:versioned_query(query_consumers, Ctx, S2),
    ?assertEqual(1, map_size(Consumers)),
    ok.

convert_v8_to_v9_deferred_test(Config) ->
    %% v8's #delayed.deferred map stored a single delayed_key() per token
    %% v9 allows a single token to address multiple messages.
    ConfigV8 = [{machine_version, 8} | Config],
    ConfigV9 = [{machine_version, 9} | Config],
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    S0 = rabbit_fifo_v8:init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},

    {S1, _, _} = rabbit_fifo_v8:apply(
                   meta(ConfigV8, 1, 0, {notify, 1, self()}),
                   rabbit_fifo_v8:make_enqueue(self(), 1, msg1), S0),
    {S2, {ok, #{key := CKey, next_msg_id := MsgId}}, _} =
        rabbit_fifo_v8:apply(
          meta(ConfigV8, 2, 100),
          rabbit_fifo_v8:make_checkout(Cid, {auto, {simple_prefetch, 1}}, #{}),
          S1),
    Token = <<"v8-token">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo_v8:make_modify(CKey, [MsgId], false, false, Anns),
    {StateV8, _, _} = rabbit_fifo_v8:apply(meta(ConfigV8, 3, 100), Modify, S2),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo_v8:overview(StateV8)),

    %% Upgrade to v9. Before the fix, the deferred entry stayed a bare key.
    {StateV9, ok, _} = rabbit_fifo_v9:apply(meta(ConfigV9, 4),
                                            {machine_version, 8, 9}, StateV8),
    ?assertMatch(#{num_delayed_messages := 1}, rabbit_fifo_v9:overview(StateV9)),

    %% Claiming the v8-deferred token must not crash, and must find the
    %% message (this failed with a function_clause before the fix).
    Cmd = rabbit_fifo_v9:make_delayed({assign_deferred, CKey, [Token]}),
    {StateV9b, ok, _} = rabbit_fifo_v9:apply(meta(ConfigV9, 5), Cmd, StateV9),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo_v9:overview(StateV9b)),
    ok.

queue_ttl_test(C) ->
    QName = rabbit_misc:r(<<"/">>, queue, <<"test">>),
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => QName,
             created => 1000,
             expires => 1000},
    S0 = rabbit_fifo:init(Conf),
    Now = 1500,
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now, S0),
    %% this should delete the queue
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 1000, S0),
    %% adding a consumer should not ever trigger deletion
    Cid = {<<"cid1">>, self()},
    {S1, _} = check_auto(C, Cid, 1, S0),
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now, S1),
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S1),
    %% cancelling the consumer should then
    {S2, _, _} = apply(meta(C, 2, Now),
                       make_checkout(Cid, cancel, #{}), S1),
    %% last_active should have been reset when consumer was cancelled
    %% last_active = 2500
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S2),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 2500, S2),

    %% Same for downs
    {S2D, _, _} = apply(meta(C, 2, Now),
                        {down, self(), noconnection}, S1),
    %% last_active should have been reset when consumer was cancelled
    %% last_active = 2500
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S2D),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 2500, S2D),

    %% dequeue should set last applied
    {S1Deq, {dequeue, empty}, _} =
        apply(meta(C, 2, Now),
              make_checkout(Cid, {dequeue, unsettled}, #{}),
              S0),

    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S1Deq),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 2500, S1Deq),
    %% Enqueue message,
    Msg = rabbit_fifo:make_enqueue(self(), 1, msg1),
    {E1, _, _} = apply(meta(C, 2, Now, {notify, 2, self()}), Msg, S0),
    Deq = {<<"deq1">>, self()},
    {E2, _, Effs2} =
        apply(meta(C, 3, Now),
              make_checkout(Deq, {dequeue, unsettled}, #{}),
              E1),

    {log, [2], Fun2} = get_log_eff(Effs2),
    [{reply, _From,
      {wrap_reply, {dequeue, {MsgId, _}, _}}}] = Fun2([Msg]),
    {E3, _, _} = apply(meta(C, 3, Now + 1000),
                       rabbit_fifo:make_settle(Deq, [MsgId]), E2),
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1500, E3),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 3000, E3),
    ok.

queue_ttl_with_pending_txn_test(Config) ->
    QName = rabbit_misc:r(<<"/">>, queue, <<"test">>),
    TxnId = <<"txn">>,
    S0 = rabbit_fifo:init(#{name => ?FUNCTION_NAME,
                            queue_resource => QName,
                            created => 1000,
                            expires => 1000}),
    {S1, ok, _} = txn_enq(Config, 1, 1000, 1, m1, TxnId, S0),
    {S2, ok, []} = txn_prepare(Config, 2, TxnId, S1),
    ?assertNotMatch([{mod_call, rabbit_quorum_queue, spawn_deleter, _}],
                    rabbit_fifo:tick(5000, S2)),
    [begin
         {S3, ok, _} = txn_discharge(Config, 3, 5000, TxnId, Outcome, S2),
         ?assertNotMatch([{mod_call, rabbit_quorum_queue, spawn_deleter, _}],
                         rabbit_fifo:tick(5000, S3)),
         [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}] =
             rabbit_fifo:tick(6001, S3)
     end || Outcome <- [commit, abort]],
    ok.

queue_ttl_with_single_active_consumer_test(Config) ->
    QName = rabbit_misc:r(<<"/">>, queue, <<"test">>),
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => QName,
             created => 1000,
             expires => 1000,
             single_active_consumer_on => true},
    S0 = rabbit_fifo:init(Conf),
    Now = 1500,
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now, S0),
    %% this should delete the queue
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 1000, S0),
    %% adding a consumer should not ever trigger deletion
    Cid = {<<"cid1">>, self()},
    {S1, _, _} = checkout(Config, ?LINE, Cid, 1, S0),
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now, S1),
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S1),
    %% cancelling the consumer should then
    {S2, _, _} = apply(meta(Config, ?LINE, Now),
                       make_checkout(Cid, cancel, #{}), S1),
    %% last_active should have been reset when consumer was cancelled
    %% last_active = 2500
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S2),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 2500, S2),
    %% Same for downs
    {S2D, _, _} = apply(meta(Config, ?LINE, Now),
                        {down, self(), noconnection}, S1),
    %% last_active should have been reset when consumer was cancelled
    %% last_active = 2500
    [{aux, {handle_tick, [_, _, _]}}] = rabbit_fifo:tick(Now + 1000, S2D),
    %% but now it should be deleted
    [{mod_call, rabbit_quorum_queue, spawn_deleter, [QName]}]
        = rabbit_fifo:tick(Now + 2500, S2D),
    ok.

query_peek_test(Config) ->
    State0 = test_init(test),
    ?assertEqual({error, no_message_at_pos}, rabbit_fifo:query_peek(1, State0)),

    {State1, _} = enq(Config, 1, 1, first, State0),
    ?assertMatch({ok, [1 | _]}, rabbit_fifo:query_peek(1, State1)),
    ?assertEqual({error, no_message_at_pos}, rabbit_fifo:query_peek(2, State1)),

    {State2, _} = enq(Config, 2, 2, second, State1),
    ?assertMatch({ok, [1 | _]}, rabbit_fifo:query_peek(1, State2)),
    ?assertMatch({ok, [2 | _]}, rabbit_fifo:query_peek(2, State2)),
    ?assertEqual({error, no_message_at_pos}, rabbit_fifo:query_peek(3, State2)),
    ok.

checkout_priority_test(Config) ->
    Cid = {<<"checkout_priority_test">>, self()},
    Pid = spawn(fun () -> ok end),
    Cid2 = {<<"checkout_priority_test2">>, Pid},
    Args = [{<<"x-priority">>, long, 1}],
    {S1, _, _} =
        apply(meta(Config, ?LINE),
              make_checkout(Cid, {auto, {simple_prefetch, 2}},
                            #{args => Args}),
              test_init(test)),
    {S2, _, _} =
        apply(meta(Config, ?LINE),
              make_checkout(Cid2, {auto, {simple_prefetch, 2}},
                            #{args => []}),
              S1),
    {S3, E3} = enq(Config, ?LINE, 1, first, S2),
    ?ASSERT_EFF({send_msg, P, {delivery, _, _}, _}, P == self(), E3),
    {S4, E4} = enq(Config, ?LINE, 2, second, S3),
    ?ASSERT_EFF({send_msg, P, {delivery, _, _}, _}, P == self(), E4),
    {_S5, E5} = enq(Config, ?LINE, 3, third, S4),
    ?ASSERT_EFF({send_msg, P, {delivery, _, _}, _}, P == Pid, E5),
    ok.

header_test(_) ->
    H0 = Size = 5,
    ?assertEqual(Size, rabbit_fifo:get_header(size, H0)),
    ?assertEqual(undefined, rabbit_fifo:get_header(expiry, H0)),
    ?assertEqual(undefined, rabbit_fifo:get_header(delivery_count, H0)),

    H1 = rabbit_fifo:update_header(delivery_count, fun(C) -> C+1 end, 1, H0),
    ?assertEqual(#{size => Size,
                   delivery_count => 1}, H1),
    ?assertEqual(Size, rabbit_fifo:get_header(size, H1)),
    ?assertEqual(undefined, rabbit_fifo:get_header(expiry, H1)),
    ?assertEqual(1, rabbit_fifo:get_header(delivery_count, H1)),

    Expiry = 1000,
    H2 = rabbit_fifo:update_header(expiry, fun(Ts) -> Ts end, Expiry, H0),
    ?assertEqual([Size | Expiry], H2),
    ?assertEqual(Size, rabbit_fifo:get_header(size, H2)),
    ?assertEqual(Expiry, rabbit_fifo:get_header(expiry, H2)),
    ?assertEqual(undefined, rabbit_fifo:get_header(delivery_count, H2)),

    H3 = rabbit_fifo:update_header(delivery_count, fun(C) -> C+1 end, 1, H2),
    ?assertEqual(#{size => Size,
                   expiry => Expiry,
                   delivery_count => 1}, H3),
    ?assertEqual(Size, rabbit_fifo:get_header(size, H3)),
    ?assertEqual(Expiry, rabbit_fifo:get_header(expiry, H3)),
    ?assertEqual(1, rabbit_fifo:get_header(delivery_count, H3)),

    H4 = rabbit_fifo:update_header(delivery_count, fun(C) -> C+1 end, 1, H3),
    ?assertEqual(#{size => Size,
                   expiry => Expiry,
                   delivery_count => 2}, H4),
    ?assertEqual(2, rabbit_fifo:get_header(delivery_count, H4)),

    H5 = rabbit_fifo:update_header(expiry, fun(Ts) -> Ts end, Expiry, H1),
    ?assertEqual(#{size => Size,
                   expiry => Expiry,
                   delivery_count => 1}, H5),
    ?assertEqual(Size, rabbit_fifo:get_header(size, H5)),
    ?assertEqual(Expiry, rabbit_fifo:get_header(expiry, H5)),
    ?assertEqual(1, rabbit_fifo:get_header(delivery_count, H5)),
    ?assertEqual(undefined, rabbit_fifo:get_header(blah, H5)),
    ok.

chunk_disk_msgs_test(_Config) ->
    %% NB: this does test an internal function
    %% input to this function is a reversed list of MSGs
    Input = [{I, ?MSG(I, 1000)} || I <- lists:seq(200, 1, -1)],
    Chunks = rabbit_fifo:chunk_disk_msgs(Input, 0, [[]]),
    ?assertMatch([_, _], Chunks),
    [Chunk1, Chunk2] = Chunks,
    ?assertMatch([{1, ?MSG(1, 1000)} | _], Chunk1),
    %% the chunks are worked out in backwards order, hence the first chunk
    %% will be a "remainder" chunk
    ?assertMatch([{73, ?MSG(73, 1000)} | _], Chunk2),
    ?assertEqual(128, length(Chunk2)),
    ?assertEqual(72, length(Chunk1)),

    TwoBigMsgs = [{124, ?MSG(124, 200_000)},
                  {123, ?MSG(123, 200_000)}],
    ?assertMatch([[{123, ?MSG(123, 200_000)}],
                  [{124, ?MSG(124, 200_000)}]],
                 rabbit_fifo:chunk_disk_msgs(TwoBigMsgs, 0, [[]])),
    ok.

checkout_metadata_test(Config) ->
    Cid = {<<"cid">>, self()},
    {State00, _} = enq(Config, 1, 1, first, test_init(test)),
    {State0, _} = enq(Config, 2, 2, second, State00),
    %% NB: the consumer meta data is taken _before_ it runs a checkout
    %% so in this case num_checked_out will be 0
    {State1, #{next_msg_id := 0,
               num_checked_out := 0}, _} =
        checkout(Config, ?LINE, Cid, 1, State0),
    {State2, _, _} = apply(meta(Config, ?LINE),
                           make_checkout(Cid, cancel, #{}), State1),
    {_State3, #{next_msg_id := 1,
                num_checked_out := 1}, _} =
        checkout(Config, ?LINE, Cid, 1, State2),
    ok.

modify_test(Config) ->
    S0 = init(#{name => ?FUNCTION_NAME,
                dead_letter_handler => at_least_once,
                queue_resource =>
                    rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)}),

    Pid1 = test_util:fake_pid(node()),
    % % adding some consumers
    E1Idx = ?LINE,
    {CK1, C1} = {?LINE, {?LINE_B, self()}},
    Entries =
    [
     {E1Idx , rabbit_fifo:make_enqueue(Pid1, 1, msg1)},
     %% add a consumer
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}}, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{next_msg_id = 1,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 1),
     %% delivery_failed = false, undeliverable_here = false|true
     %% this is the same as a requeue,
     %% this should not increment the delivery count
     {?LINE, rabbit_fifo:make_modify(CK1, [0], false, false,
                                     #{<<"x-opt-blah">> => <<"blah1">>})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{next_msg_id = 2,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 1,
               fun (#rabbit_fifo{consumers =
                                 #{CK1 := #consumer{checked_out = Ch}}}) ->
                       ?assertMatch(
                          ?C_MSG(?MSG(_, #{acquired_count := 1,
                                           anns := #{<<"x-opt-blah">> := <<"blah1">>}} = H))
                            when not is_map_key(delivery_count, H),
                                 maps:get(1, Ch))
               end),
     %% delivery_failed = true does increment delivery_count
     {?LINE, rabbit_fifo:make_modify(CK1, [1], true, false,
                                     #{<<"x-opt-blah">> => <<"blah2">>})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{next_msg_id = 3,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 1,
               fun (#rabbit_fifo{consumers =
                                 #{CK1 := #consumer{checked_out = Ch}}}) ->
                       ?assertMatch(
                          ?C_MSG(?MSG(_, #{delivery_count := 1,
                                           acquired_count := 2,
                                           anns := #{<<"x-opt-blah">> := <<"blah2">>}})),
                          maps:get(2, Ch))
               end),
     %% delivery_failed = true and undeliverable_here = true is the same as discard
     {?LINE, rabbit_fifo:make_modify(CK1, [2], true, true,
                                     #{<<"x-opt-blah">> => <<"blah3">>})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{next_msg_id = 3,
                                                         checked_out = Ch}}}
               when map_size(Ch) == 0,
                    fun (#rabbit_fifo{dlx = #rabbit_fifo_dlx{discards = Discards}}) ->
                            ?assertMatch([[_|
                                           ?MSG(_, #{delivery_count := 2,
                                                     acquired_count := 3,
                                                     anns := #{<<"x-opt-blah">> := <<"blah3">>}})]],
                                         lqueue:to_list(Discards))
                    end)
    ],
    {_S1, _} = run_log(Config, S0, Entries, fun single_active_invariant/1),

    ok.

%% A consumer settling the same message repeatedly with `modified' and
%% fresh annotation keys must not grow the message header's `anns' map
%% without bound, since that map is part of the replicated Ra machine state.
modify_anns_capped_test(Config) ->
    MaxAnnsSize = 32,
    S0 = init(#{name => ?FUNCTION_NAME,
                dead_letter_handler => at_least_once,
                queue_resource =>
                    rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)}),
    Cid = {?FUNCTION_NAME_B, self()},
    {S1, _} = enq(Config, 1, 1, msg1, S0),
    {S2, #{key := CK1}, _} = checkout(Config, 2, Cid, 1, S1),
    NumModifies = MaxAnnsSize * 2,
    {SFinal0, LastMsgId} =
        lists:foldl(
          fun (I, {StateIn, PrevMsgId}) ->
                  Key = integer_to_binary(I),
                  {StateOut, _, _} =
                      apply(meta(Config, 100 + I),
                            rabbit_fifo:make_modify(CK1, [PrevMsgId], false,
                                                    false, #{Key => <<"v">>}),
                            StateIn),
                  {StateOut, PrevMsgId + 1}
          end, {S2, 0}, lists:seq(1, NumModifies)),
    #consumer{checked_out = Checked0} = maps:get(CK1, SFinal0#rabbit_fifo.consumers),
    [?C_MSG(?MSG(_, #{anns := Anns0}))] = maps:values(Checked0),
    ?assertEqual(MaxAnnsSize, map_size(Anns0)),
    %% the first keys, sent before the cap was reached, were kept
    ?assert(maps:is_key(integer_to_binary(1), Anns0)),
    ?assert(maps:is_key(integer_to_binary(MaxAnnsSize), Anns0)),
    %% new keys sent after the cap was reached were dropped
    ?assertNot(maps:is_key(integer_to_binary(MaxAnnsSize + 1), Anns0)),
    ?assertNot(maps:is_key(integer_to_binary(NumModifies), Anns0)),
    %% an already-present key can still be updated once the cap is reached
    {SFinal, _, _} =
        apply(meta(Config, 100 + NumModifies + 1),
              rabbit_fifo:make_modify(CK1, [LastMsgId], false, false,
                                      #{integer_to_binary(1) => <<"updated">>}),
              SFinal0),
    #consumer{checked_out = Checked} = maps:get(CK1, SFinal#rabbit_fifo.consumers),
    [?C_MSG(?MSG(_, #{anns := Anns}))] = maps:values(Checked),
    ?assertEqual(MaxAnnsSize, map_size(Anns)),
    ?assertEqual(<<"updated">>, maps:get(integer_to_binary(1), Anns)),
    ok.

%% When a single `modified' command's annotations have more new keys than
%% there are cap slots left, which of those keys survive is itself part of
%% the resulting replicated state, so it must not depend on the unordered
%% traversal of a plain maps:fold/3 -- that could let replicas diverge on
%% the very same command. merge_msg_anns/2 must therefore pick
%% deterministically, in ascending term order of the new keys.
%% Below the flat/HAMT map size threshold, plain maps:fold/3 already
%% happens to iterate in ascending term order, so this needs more than
%% ?MAX_MSG_ANNS_SIZE new keys in the one command to actually exercise a
%% HAMT map's unordered traversal and tell the two implementations apart.
modify_anns_capped_deterministic_order_test(Config) ->
    MaxAnnsSize = 32,
    NumNewKeys = MaxAnnsSize + 8,
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource =>
                    rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)}),
    Cid = {?FUNCTION_NAME_B, self()},
    {S1, _} = enq(Config, 1, 1, msg1, S0),
    {S2, #{key := CK1, next_msg_id := MsgId}, _} =
        checkout(Config, 2, Cid, 1, S1),
    %% Zero-padded so lexicographic (term) order matches numeric order.
    Key = fun (N) -> iolist_to_binary(io_lib:format("~2..0B", [N])) end,
    NewAnns = maps:from_list([{Key(N), N} || N <- lists:seq(1, NumNewKeys)]),
    {SFinal, _, _} =
        apply(meta(Config, 3),
              rabbit_fifo:make_modify(CK1, [MsgId], false, false, NewAnns),
              S2),
    #consumer{checked_out = Checked} = maps:get(CK1, SFinal#rabbit_fifo.consumers),
    [?C_MSG(?MSG(_, #{anns := Anns}))] = maps:values(Checked),
    ?assertEqual(MaxAnnsSize, map_size(Anns)),
    %% The 32 smallest keys, in term order, are kept.
    [?assert(maps:is_key(Key(N), Anns)) || N <- lists:seq(1, MaxAnnsSize)],
    [?assertNot(maps:is_key(Key(N), Anns))
     || N <- lists:seq(MaxAnnsSize + 1, NumNewKeys)],
    ok.

%% The deferral token and its accompanying delivery time must survive the
%% ?MAX_MSG_ANNS_SIZE cap even when `anns' is already full of unrelated
%% keys. should_delay/5 records the token in #delayed.deferred straight
%% from the client-supplied Anns, regardless of the cap; if the cap then
%% dropped the token from the stored header, get_deferral_token/1 could
%% never find it again to clean the #delayed.deferred entry up, leaking it
%% forever.
modify_anns_capped_preserves_deferral_token_test(Config) ->
    MaxAnnsSize = 32,
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% Fill anns to the cap with unrelated keys before any deferral token
    %% is ever sent, so the token below is a "new" key to merge_msg_anns.
    {SFilled, LastMsgId} =
        lists:foldl(
          fun (I, {StateIn, PrevMsgId}) ->
                  Key = integer_to_binary(I),
                  Modify = rabbit_fifo:make_modify(CKey, [PrevMsgId], false,
                                                   false, #{Key => <<"v">>}),
                  {StateOut, _, _} = apply(meta(Config, 100 + I, 100),
                                           Modify, StateIn),
                  {StateOut, PrevMsgId + 1}
          end, {State2, 0}, lists:seq(1, MaxAnnsSize)),
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},
    Modify = rabbit_fifo:make_modify(CKey, [LastMsgId], false, false, Anns),
    {SFinal, _, _} = apply(meta(Config, 200, 100), Modify, SFilled),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_checked_out := 0}, rabbit_fifo:overview(SFinal)),
    #rabbit_fifo{delayed = #delayed{deferred = Deferred, tree = Tree}} = SFinal,
    ?assertMatch(#{Token := [_Key]}, Deferred),
    ?assertEqual(1, map_size(Deferred)),
    [Msg] = gb_trees:values(Tree),
    ?MSG(_, ParkedHeader) = Msg,
    #{anns := ParkedAnns} = ParkedHeader,
    %% 32 filler keys plus the two reserved keys
    ?assertEqual(MaxAnnsSize + 2, map_size(ParkedAnns)),
    ?assertEqual(Token, maps:get(<<"x-opt-deferral-token">>, ParkedAnns)),
    ?assertEqual(10000, maps:get(<<"x-opt-delivery-time">>, ParkedAnns)),
    ok.

%% The number of ordinary (non-reserved) keys that fit under
%% ?MAX_MSG_ANNS_SIZE must not depend on whether the reserved keys were
%% merged in before or after them: merge_msg_anns/2 must count only
%% non-reserved keys against the cap, since map_size/1 on the accumulator
%% also counts the (unlimited) reserved keys. This sends the reserved
%% keys first -- the opposite order of
%% modify_anns_capped_preserves_deferral_token_test -- and still expects
%% all 32 ordinary fillers plus both reserved keys to survive.
modify_anns_capped_order_independent_test(Config) ->
    MaxAnnsSize = 32,
    Conf = #{name => ?FUNCTION_NAME,
             queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)},
    State0 = init(Conf),
    Cid = {?FUNCTION_NAME_B, self()},
    {State1, _} = enq(Config, 1, 1, msg1, State0),
    {State2, #{key := CKey, next_msg_id := MsgId0}, _} =
        checkout_ts(Config, 2, 100, Cid, {auto, {simple_prefetch, 1}}, State1),
    %% x-opt-delivery-time is not in the future relative to Ts=100, so this
    %% does not park the message: it merges both reserved keys into anns
    %% and the message stays immediately available for redelivery, just
    %% like an ordinary return.
    ReservedAnns = #{<<"x-opt-deferral-token">> => <<"token-1">>,
                     <<"x-opt-delivery-time">> => 0},
    ModifyReserved = rabbit_fifo:make_modify(CKey, [MsgId0], false, false,
                                             ReservedAnns),
    {State3, _, _} = apply(meta(Config, 3, 100), ModifyReserved, State2),
    ?assertMatch(#{num_delayed_messages := 0,
                   num_checked_out := 1}, rabbit_fifo:overview(State3)),
    {SFinal, _LastMsgId} =
        lists:foldl(
          fun (I, {StateIn, PrevMsgId}) ->
                  Key = integer_to_binary(I),
                  Modify = rabbit_fifo:make_modify(CKey, [PrevMsgId], false,
                                                   false, #{Key => <<"v">>}),
                  {StateOut, _, _} = apply(meta(Config, 3 + I, 100),
                                           Modify, StateIn),
                  {StateOut, PrevMsgId + 1}
          end, {State3, MsgId0 + 1}, lists:seq(1, MaxAnnsSize)),
    #consumer{checked_out = Checked} = maps:get(CKey, SFinal#rabbit_fifo.consumers),
    [?C_MSG(?MSG(_, #{anns := Anns}))] = maps:values(Checked),
    %% 32 ordinary fillers plus the two reserved keys: none of the
    %% fillers were dropped just because the reserved keys went in first.
    ?assertEqual(MaxAnnsSize + 2, map_size(Anns)),
    [?assert(maps:is_key(integer_to_binary(N), Anns))
     || N <- lists:seq(1, MaxAnnsSize)],
    ?assertEqual(<<"token-1">>, maps:get(<<"x-opt-deferral-token">>, Anns)),
    ?assertEqual(0, maps:get(<<"x-opt-delivery-time">>, Anns)),
    ok.

priorities_expire_test(Config) ->
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => rabbit_misc:r("/", queue,
                                                    ?FUNCTION_NAME_B)}),
    Pid1 = spawn(fun() -> ok end),

    Entries =
    [
     {?LINE, make_enqueue(Pid1, 1,
                          mk_mc(<<"p1">>, #'P_basic'{priority = 9,
                                                     expiration = <<"100">>}))},
     {?LINE, make_enqueue(Pid1, 2,
                          mk_mc(<<"p1">>, #'P_basic'{priority = 9,
                                                     expiration = <<"100000">>}))},
     {?LINE, make_enqueue(Pid1, 3,
                          mk_mc(<<"p7">>, #'P_basic'{priority = 7,
                                                     expiration = <<"100">>}))},
     {?LINE, make_enqueue(Pid1, 4,
                          mk_mc(<<"p7">>, #'P_basic'{priority = 7,
                                                     expiration = <<"100000">>}))},
     {?LINE, make_enqueue(Pid1, 5,
                          mk_mc(<<"p7b">>, #'P_basic'{priority = 3}))},

     {?LINE + 101, {timeout, {expire_msgs, shallow}}},

     ?ASSERT(#rabbit_fifo{}, fun(State) ->
                                     ?assertMatch(#{num_messages := 3},
                                                  rabbit_fifo:overview(State))
                             end)
    ],
    {_State2, _} = run_log(Config, State0, Entries),
    ok.

consumer_timeout_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, _C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 1,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,
    Timeout2 = Enq2Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         credit = 0}},
                          next_consumer_timeout = Timeout}),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {timeout, up},
                                                         checked_out = Ch,
                                                         credit = 1}},
                          next_consumer_timeout = Timeout2}
               when map_size(Ch) == 1,
             fun (#rabbit_fifo{returns = Returns}) ->
                     ?assertMatch([?MSG(_, #{acquired_count := 1,
                                             delivery_count := 1})],
                                  lqueue:to_list(Returns))
             end),
     {Timeout2 + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {timeout, up},
                                                         checked_out = Ch,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when map_size(Ch) == 0),
     %% to revive a consumer all timed out messages need to be settled somehow
     %% typically a consumer would be cancelled, link removed etc but if this
     %% for srme reason does not happen we need to re-enable the consumer if
     %% it returns any activity, even if it is for a different message????
     {Timeout2 + 2, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {timeout, up},
                                                         checked_out = Ch,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when map_size(Ch) == 0),
     {Timeout2 + 3, rabbit_fifo:make_settle(CK1, [1])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = up,
                                                         checked_out = Ch,
                                                         credit = 0}},
                          next_consumer_timeout = T}
               when is_integer(T) andalso
                    map_size(Ch) == 2 andalso
                    is_map_key(2, Ch) andalso
                    is_map_key(3, Ch))
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

consumer_timeout_delivery_limit_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    delivery_limit => 1}),

    {CK1, C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, C2} = {1, {?LINE_B, test_util:fake_pid(n1)}},
    EnqIdx = 2,
    Timeout = EnqIdx + 1000,
    Timeout2 = Timeout + 1 + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 1}},
                         #{timeout => 1000})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}},
                         #{timeout => 1000})},
     {EnqIdx, rabbit_fifo:make_enqueue(self(), 1, one)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{checked_out = Ch}}}
               when map_size(Ch) == 1),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {timeout, up}},
                                        CK2 := #consumer{checked_out = Ch}}}
               when map_size(Ch) == 1),
     {Timeout2 + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{status = {timeout, up}},
                                        CK2 := #consumer{status = {timeout, up},
                                                         checked_out = Ch}}}
               when map_size(Ch) == 0,
             fun (State) ->
                     ?assertMatch(#{num_messages := 0},
                                  rabbit_fifo:overview(State))
             end)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

consumer_timeout_disconnected_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 1,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     ?ASSERT(#rabbit_fifo{next_consumer_timeout = Next}
               when is_integer(Next)),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     %% message has timed out
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = Next}
               when map_size(Ch) == 0 andalso
               Next == infinity),
     %% then we got disconnected
     {Enq2Idx, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 :=
                                        #consumer{status = {suspected_down, up}}},
                          next_consumer_timeout = _Timeout}),

     %% node comes back but we have timed out messages so we move to timeout
     %% stage
     {Timeout + 2, {nodeup, node(C1Pid)}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = _Timeout2}
               when map_size(Ch) == 0)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

consumer_disconnected_timeout_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 1,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, {down, C1Pid, noconnection}},
     % {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 :=
                                        #consumer{status = {suspected_down, up}}},
                          next_consumer_timeout = _Timeout}),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     %% message has timed out whilst disconnected
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = _Timeout2}
               when map_size(Ch) == 0),

     %% node comes back but we have timed out messages so we move to timeout
     %% stage
     {Timeout + 2, {nodeup, node(C1Pid)}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = _Timeout2}
               when map_size(Ch) == 0)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

%% a `once' lifetime consumer, such as an unsettled `basic.get', spends its
%% only credit on the message it is given, so `consumer_disconnected_timeout'
%% returns that message and removes the consumer in the same step
%%
%% this must not crash even though `update_or_remove_con/4' has already
%% dropped the consumer by the time `apply_/3' looks for it again
once_consumer_disconnected_timeout_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    EnqIdx = 1,
    DownIdx = 2,
    TimeoutIdx = 3,

    Entries =
    [
     {CK1, make_checkout(C1, {once, {simple_prefetch, 1}}, #{})},
     {EnqIdx, rabbit_fifo:make_enqueue(self(), 1, one)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{credit = 0,
                                                          checked_out = Ch}}}
               when map_size(Ch) == 1),
     {DownIdx, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, up}}}}),
     {TimeoutIdx, {timeout, {consumer_disconnected_timeout, CK1}}},
     %% the consumer's sole checked-out message is returned, and with no
     %% credit left, it is removed at the same time
     ?ASSERT(#rabbit_fifo{consumers = Cons} when map_size(Cons) == 0)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

%% same as above, but this `once' consumer still has one message's worth of
%% unspent credit, so `update_or_remove_con/4' keeps it instead of removing
%% it on timeout
%%
%% this exercises the other branch of the fix, where the consumer is still
%% present and `release_deferred_claims/3' is called on it directly
once_consumer_disconnected_timeout_with_remaining_credit_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    EnqIdx = 1,
    DownIdx = 2,
    TimeoutIdx = 3,

    Entries =
    [
     {CK1, make_checkout(C1, {once, {simple_prefetch, 2}}, #{})},
     {EnqIdx, rabbit_fifo:make_enqueue(self(), 1, one)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{credit = 1,
                                                          checked_out = Ch}}}
               when map_size(Ch) == 1),
     {DownIdx, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, up}}}}),
     {TimeoutIdx, {timeout, {consumer_disconnected_timeout, CK1}}},
     %% the checked-out message is returned, but the consumer still has
     %% unspent credit so it is kept around rather than removed
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{credit = 1,
                                             checked_out = Ch}}}
               when map_size(Ch) == 0)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

%% same as `once_consumer_disconnected_timeout_test/1' above, but this
%% consumer is given a second message to park under a deferred claim
%%
%% `release_deferred_claims/3' must hand that claim back to the shared
%% deferred map rather than lose it when `update_or_remove_con/4' removes
%% the consumer while returning its last checked-out message
once_consumer_disconnected_timeout_releases_claim_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 1,
    Enq2Idx = 2,
    ModifyIdx = 3,
    ClaimIdx = 4,
    DownIdx = 5,
    TimeoutIdx = 6,
    {CK2, C2} = {7, {?LINE_B, test_util:fake_pid(n2)}},
    Claim2Idx = 8,
    Token = <<"token-1">>,
    Anns = #{<<"x-opt-deferral-token">> => Token,
             <<"x-opt-delivery-time">> => 10000},

    Entries =
    [
     {CK1, make_checkout(C1, {once, {simple_prefetch, 2}}, #{})},
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{credit = 0,
                                                          checked_out = Ch}}}
               when map_size(Ch) == 2),
     %% park the second checked-out message under a token and immediately
     %% re-claim it: the consumer now holds a deferred claim while its
     %% credit is fully spent
     {ModifyIdx, rabbit_fifo:make_modify(CK1, [1], false, false, Anns)},
     {ClaimIdx, rabbit_fifo:make_delayed({assign_deferred, CK1, [Token]})},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{credit = 0,
                                             deferred_claims =
                                               #{Token := [_]}}},
                          claimed_consumers = #{CK1 := true}}),
     {DownIdx, {down, C1Pid, noconnection}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, up}}}}),
     {TimeoutIdx, {timeout, {consumer_disconnected_timeout, CK1}}},
     %% the consumer's last checked-out message is returned, and with no
     %% credit left, the consumer is removed
     %%
     %% its claim must survive in the shared deferred map rather than be
     %% dropped along with the consumer, and it must no longer be tracked
     %% as a claim holder
     ?ASSERT(#rabbit_fifo{consumers = Cons,
                          delayed = #delayed{deferred = #{Token := [_]}},
                          claimed_consumers = Claimed}
               when map_size(Cons) == 0 andalso map_size(Claimed) == 0),
     %% a different consumer can now claim and receive the same token,
     %% proving it is reachable rather than merely present in the map
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 1}}, #{})},
     {Claim2Idx, rabbit_fifo:make_delayed({assign_deferred, CK2, [Token]})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := #consumer{checked_out = Ch2}}}
               when map_size(Ch2) == 1)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

consumer_timeout_cancelled_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R}),

    {CK1, {_, _C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 1,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_checkout(C1, cancel, #{})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 :=
                                        #consumer{status = cancelled}},
                          next_consumer_timeout = _Timeout}),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     %% message has timed out whilst disconnected
     %% as the consumer was cancelled it got completely removed at this point
     ?ASSERT(#rabbit_fifo{consumers = Con}
               when map_size(Con) == 0),
     ?ASSERT(#rabbit_fifo{})
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

sac_consumer_timeout_2_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, _C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, {_, _C2Pid} = C2} = {1, {?LINE_B, test_util:fake_pid(n1)}},
    {CK3, {_, _C3Pid} = C3} = {2, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 3,
    Timeout = Enq1Idx + 1000,
    Timeout2 = Timeout + 3 + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     {CK3, make_checkout(C3, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity,
                          waiting_consumers = [_, _]}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK2 := _} = Con,
                          waiting_consumers =
                              [_,
                               {CK1, #consumer{status = {timeout, up},
                                               timed_out_msg_ids = [0]}}]}
               when map_size(Con) == 1),
     {Timeout + 3, rabbit_fifo:make_settle(CK1, [0])},
     drop_effects,
     {Timeout2 + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := _},
                          waiting_consumers = [_, _]})
    ],

    {_State1, _} = run_log(Config, State0, Entries),
    ok.

sac_consumer_timeout_3_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, _C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 3,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity,
                          waiting_consumers = []}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, one)},
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, up},
                                             checked_out = #{1 := _},
                                             timed_out_msg_ids = [0]}},
                          waiting_consumers = []}),
     {Timeout + 3, rabbit_fifo:make_settle(CK1, [0])},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = up,
                                             checked_out = #{1 := _,
                                                             2 := _},
                                             timed_out_msg_ids = []}},
                          waiting_consumers = []}),
     {Timeout + 5, rabbit_fifo:make_settle(CK1, [1])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := _} = Con,
                          waiting_consumers = []}
               when map_size(Con) == 1),
     {Timeout + 1005, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = _,
                          waiting_consumers =
                          [{CK1, #consumer{status = {timeout, up},
                                           checked_out = #{},
                                           timed_out_msg_ids = [2]}}]
                                           }),
     {Timeout + 1006, rabbit_fifo:make_settle(CK1, [2])},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := _} = Con,
                          waiting_consumers = []}
               when map_size(Con) == 1)
    ],

    {_State1, _} = run_log(Config, State0, Entries),
    ok.

sac_consumer_timeout_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, _C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, {_, _C2Pid} = C2} = {1, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 3,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,
    Timeout2 = Enq2Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 2}}, #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity,
                          waiting_consumers = [_]}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     ?ASSERT(#rabbit_fifo{next_consumer_timeout = Next}
               when is_integer(Next)),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     %%
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {timeout, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = _Timeout2}
               when map_size(Ch) == 1),
     {Timeout2 + 1, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers = Con,
                          waiting_consumers =
                              [{CK1, #consumer{status = {timeout, up},
                                               timed_out_msg_ids = [0, 1]}}]}
               when map_size(Con) == 1),
     {assert_effs,
      fun (Effs) ->
              %% Consumer1 should be marked as waiting
              ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                           [_, C, _, _, _, false, waiting, _]},
                          C == C1, Effs),
              %% Consumer2 should be marked as single_active
              ?ASSERT_EFF({mod_call, rabbit_quorum_queue, update_consumer_handler,
                           [_, C, _, _, _, true, single_active, _]},
                          C == C2, Effs)
      end},
     drop_effects,
     {Timeout + 3, rabbit_fifo:make_settle(CK1, [1])},
     ?ASSERT(#rabbit_fifo{consumers = Con,
                          waiting_consumers =
                              [{_, #consumer{status = {timeout, up},
                                             timed_out_msg_ids = [0]}}]}
               when map_size(Con) == 1),
     ?ASSERT(#rabbit_fifo{})
    ],
    {State1, _} = run_log(Config, State0, Entries),

    run_log(Config, State1,
            [{Timeout + 4, rabbit_fifo:make_settle(CK1, [0])},
             ?ASSERT(#rabbit_fifo{consumers =
                                  #{CK2 := #consumer{status = up}},
                                  waiting_consumers =
                                  [{CK1, #consumer{status = up,
                                                   timed_out_msg_ids = []}}]})]),

    run_log(Config, State1,
            [{Timeout + 4, rabbit_fifo:make_return(CK1, [0])},
             ?ASSERT(#rabbit_fifo{consumers =
                                  #{CK2 := #consumer{status = up}},
                                  waiting_consumers =
                                  [{CK1, #consumer{status = up,
                                                   timed_out_msg_ids = []}}]})]),

    run_log(Config, State1,
            [{Timeout + 4, rabbit_fifo:make_discard(CK1, [0])},
             ?ASSERT(#rabbit_fifo{consumers =
                                  #{CK2 := #consumer{status = up}},
                                  waiting_consumers =
                                  [{CK1, #consumer{status = up,
                                                   timed_out_msg_ids = []}}]})]),

    run_log(Config, State1,
            [{Timeout + 4, rabbit_fifo:make_modify(CK1, [0], true, true, #{})},
             ?ASSERT(#rabbit_fifo{consumers =
                                  #{CK2 := #consumer{status = up}},
                                  waiting_consumers =
                                  [{CK1, #consumer{status = up,
                                                   timed_out_msg_ids = []}}]})]),
    ok.

sac_consumer_timeout_noconnection_test(Config) ->
    R = rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
    State0 = init(#{name => ?FUNCTION_NAME,
                    queue_resource => R,
                    single_active_consumer_on => true}),

    {CK1, {_, C1Pid} = C1} = {0, {?LINE_B, test_util:fake_pid(n1)}},
    {CK2, {_, _C2Pid} = C2} = {1, {?LINE_B, test_util:fake_pid(n1)}},
    Enq1Idx = 3,
    Enq2Idx = 100,
    Timeout = Enq1Idx + 1000,
    Timeout2 = Enq2Idx + 1000,

    Entries =
    [
     {CK1, make_checkout(C1, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     {CK2, make_checkout(C2, {auto, {simple_prefetch, 2}},
                         #{timeout => 1000})},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 := #consumer{cfg = Cfg,
                                                         status = up,
                                                         credit = 2}},
                          next_consumer_timeout = infinity}
               when Cfg#consumer_cfg.timeout == 1000),
     {Enq1Idx, rabbit_fifo:make_enqueue(self(), 1, one)},
     {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     {Enq2Idx, {down, C1Pid, noconnection}},
     % {Enq2Idx, rabbit_fifo:make_enqueue(self(), 2, two)},
     ?ASSERT(#rabbit_fifo{consumers = #{CK1 :=
                                        #consumer{status = {suspected_down, up}}},
                          next_consumer_timeout = _Timeout,
                          waiting_consumers = [_]}),
     {Timeout + 1, {timeout, evaluate_consumer_timeout}},
     %% message has timed out whilst disconnected
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK1 := #consumer{status = {suspected_down, up},
                                             timed_out_msg_ids = [_],
                                             checked_out = Ch}},
                          next_consumer_timeout = _Timeout2}
               when map_size(Ch) == 1),
     {Timeout2 + 2, {timeout, evaluate_consumer_timeout}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK2 := #consumer{status = up,
                                             timed_out_msg_ids = [],
                                             checked_out = Ch}},
                          waiting_consumers =
                          [{CK1, #consumer{status = {suspected_down, up},
                                           timed_out_msg_ids = [0, 1]}}]}
       when map_size(Ch) == 2),
     {Timeout2 + 3, {nodeup, node(C1Pid)}},
     ?ASSERT(#rabbit_fifo{consumers =
                          #{CK2 := #consumer{status = up,
                                             timed_out_msg_ids = [],
                                             checked_out = Ch}},
                          waiting_consumers =
                          [{CK1, #consumer{status = {timeout, up},
                                           timed_out_msg_ids = [0, 1]}}]}
       when map_size(Ch) == 2)
    ],
    {_State1, _} = run_log(Config, State0, Entries),
    ok.

query_single_active_consumer_v7_test(Config) ->
    ModV7 = rabbit_fifo_v7,
    S0 = ModV7:init(#{name => ?FUNCTION_NAME,
                      single_active_consumer_on => true,
                      queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>)}),

    Cid = {atom_to_binary(?FUNCTION_NAME, utf8), self()},
    Entries = [
               {1, rabbit_fifo_v7:make_enqueue(self(), 1, banana)},
               {2, rabbit_fifo_v7:make_enqueue(self(), 2, apple)},
               {3, rabbit_fifo_v7:make_checkout(Cid,
                                                {auto, {simple_prefetch, 1}},
                                                #{})}
              ],
    {S1, _Effects} = run_log(rabbit_fifo_v7, Config, S0, Entries,
                             fun (_) -> true end),

    {value, _} = rabbit_fifo:query_single_active_consumer(S1),

    ok.

enqueue_negative_priority_test(Config) ->
    S0 = test_init(test),
    Msg = mk_mc(<<"msg">>, #'P_basic'{priority = -1}),
    {S1, _E1} = enq(Config, ?LINE, 1, Msg, S0),
    #{detail := Detail} = rabbit_fifo_pq:overview(S1#rabbit_fifo.messages),
    ?assertEqual(#{0 => 1}, Detail),
    ok.

query_single_active_consumer_consumer_info_test(Config) ->
    S0 = rabbit_fifo:init(#{name => ?FUNCTION_NAME,
                            single_active_consumer_on => true,
                            queue_resource => rabbit_misc:r(<<"/">>, queue, <<"test">>)}),
    Cid = {atom_to_binary(?FUNCTION_NAME, utf8), self()},
    Check = rabbit_fifo:make_checkout(Cid, {auto, {simple_prefetch, 1}}, #{}),
    RaftIdx1 = ?LINE,
    {S1, {ok, Info}, _} = rabbit_fifo:apply(meta(Config, RaftIdx1), Check, S0),
    ?assertMatch(#{is_active := true,
                   credit := 1,
                   next_msg_id := 0,
                   key := RaftIdx1,
                   delivery_count := 0,
                   consumer_strategy := single_active,
                   num_checked_out := 0}, Info),
    Cid2 = {atom_to_binary(?FUNCTION_NAME, utf8), spawn(fun() -> ok end)},
    Check2 = rabbit_fifo:make_checkout(Cid2, {auto, {simple_prefetch, 1}}, #{}),
    RaftIdx2 = ?LINE,
    {_, {ok, Info2}, _} = rabbit_fifo:apply(meta(Config, RaftIdx2), Check2,
                                            S1),
    ?assertMatch(#{is_active := false,
                   credit := 1,
                   next_msg_id := 0,
                   key := RaftIdx2,
                   delivery_count := 0,
                   consumer_strategy := single_active,
                   num_checked_out := 0}, Info2),
    ok.


%% Ingress tracking tests

ingress_bytes_by_node_accumulates_on_enqueue_test(Config) ->
    S0 = test_init(ingress_accumulates),
    Msg = mk_mc(<<"hello">>),
    Pid = self(),
    Enq = make_enqueue(Pid, 1, Msg),
    {S1, _, _} = apply(meta(Config, 1, 0, {notify, 1, Pid}), Enq, S0),
    Ingress = S1#rabbit_fifo.ingress_bytes_by_node,
    ?assert(maps:get(node(Pid), Ingress, 0) > 0),
    ok.

ingress_bytes_by_node_survives_snapshot_test(Config) ->
    S0 = test_init(ingress_snapshot),
    Msg = mk_mc(<<"test">>),
    {MetaSize, BodySize} = mc:size(Msg),
    ExpectedBytes = MetaSize + BodySize,
    Pid = self(),
    Enq = make_enqueue(Pid, 1, Msg),
    {S1, _, _} = apply(meta(Config, 1, 0, {notify, 1, Pid}), Enq, S0),
    Ingress = S1#rabbit_fifo.ingress_bytes_by_node,
    ?assertEqual(#{node(Pid) => ExpectedBytes}, Ingress),
    %% Simulate the generic term serialization Ra's default snapshot
    %% mechanism performs; the exact recorded byte count, not just the
    %% map's shape, must come through unchanged
    S2 = binary_to_term(term_to_binary(S1)),
    Ingress2 = S2#rabbit_fifo.ingress_bytes_by_node,
    ?assertEqual(#{node(Pid) => ExpectedBytes}, Ingress2),
    ok.


update_ingress_seeds_baseline_on_first_observation_test(_Config) ->
    %% ingress_bytes_by_node is cumulative since queue creation; the first
    %% time a node is observed (fresh aux, restart, or a first-time leader
    %% promotion) update_ingress/3 must seed a baseline rather than feed
    %% the whole lifetime total in as a single tick's delta
    _ = ra_machine_ets:start_link(),
    Node = node(),
    Aux0 = rabbit_fifo:init_aux(?FUNCTION_NAME),
    Ingress0 = element(9, Aux0),

    Overview1 = #{ingress_bytes_by_node => #{Node => 10_000_000}},
    Ingress1 = rabbit_fifo:update_ingress(Overview1, [Node], Ingress0),
    ?assertEqual(#{}, rabbit_fifo:compute_ingress_rates(Ingress1)),

    Overview2 = #{ingress_bytes_by_node => #{Node => 10_000_060}},
    Ingress2 = rabbit_fifo:update_ingress(Overview2, [Node], Ingress1),
    Rates2 = rabbit_fifo:compute_ingress_rates(Ingress2),
    Rate2 = maps:get(Node, Rates2),
    ?assert(Rate2 > 0),
    %% a spike from the whole ~10M cumulative total leaking through would
    %% be several orders of magnitude larger than this
    ?assert(Rate2 < 1000),
    ok.

%% Ingress tracking tests end


%% AMQP transactions

txn_commit_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, Effs1} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    %% Resolution of pending work depends on the monitor of the owner.
    ?ASSERT_EFF({monitor, process, P}, P == self(), Effs1),
    {S2, ok, _} = txn_enq(Config, 2, 2, m2, TxnId, S1),
    ?assertMatch(#{num_messages := 0,
                   num_ready_messages := 0,
                   num_pending_txns := 1,
                   num_pending_txn_posts := 2}, rabbit_fifo:overview(S2)),
    {S3, ok, _} = txn_discharge(Config, 3, 100, TxnId, commit, S2),
    ?assertMatch(#{num_messages := 2,
                   num_ready_messages := 2,
                   num_pending_txns := 0,
                   num_pending_txn_posts := 0}, rabbit_fifo:overview(S3)),
    {S4, 1} = deq_idx(Config, 4, 200, S3),
    {_, 2} = deq_idx(Config, 5, 200, S4),
    ok.

txn_abort_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, crypto:strong_rand_bytes(1000), TxnId, S0),
    #{reclaimable_bytes_count := Reclaimable1} = rabbit_fifo:overview(S1),
    {S2, ok, _} = txn_discharge(Config, 2, 0, TxnId, abort, S1),
    ?assertMatch(#{num_messages := 0,
                   num_pending_txns := 0,
                   num_pending_txn_posts := 0}, rabbit_fifo:overview(S2)),
    #{reclaimable_bytes_count := Reclaimable2} = rabbit_fifo:overview(S2),
    ?assert(Reclaimable2 - Reclaimable1 > 1000),
    %% A discharge for a transaction the queue holds nothing for is a no-op.
    {S3, ok, []} = txn_discharge(Config, 3, 0, TxnId, commit, S2),
    ?assertMatch(#{num_messages := 0}, rabbit_fifo:overview(S3)),
    ok.

%% Transactional and non-transactional enqueues of an owner share its
%% enqueue sequence.
txn_shares_enqueue_sequence_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, n1, S0),
    {S2, ok, _} = txn_enq(Config, 2, 2, t1, TxnId, S1),
    {S3, _} = enq(Config, 3, 3, n2, S2),
    %% A resend of a transactional enqueue that was applied before.
    {S4, ok, _} = txn_enq(Config, 4, 2, t1, TxnId, S3),
    %% A gap in the sequence.
    {S5, not_enqueued, _} = txn_enq(Config, 5, 5, t2, TxnId, S4),
    ?assertMatch(#{num_messages := 2,
                   num_pending_txn_posts := 1}, rabbit_fifo:overview(S5)),
    {S6, ok, _} = txn_discharge(Config, 6, 0, TxnId, commit, S5),
    %% Committed messages are appended to the ready messages.
    {S7, 1} = deq_idx(Config, 7, 0, S6),
    {S8, 3} = deq_idx(Config, 8, 0, S7),
    {_, 2} = deq_idx(Config, 9, 0, S8),
    ok.

%% An owner holds at most one pending transaction.
txn_conflict_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, <<"txn 1">>, S0),
    {S2, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 2, 2, m2, <<"txn 2">>, S1),
    ?assertMatch(#{num_pending_txns := 1,
                   num_pending_txn_posts := 1}, rabbit_fifo:overview(S2)),
    ok.

%% With reject-publish, pending enqueues count towards the limit,
%% because a committed enqueue cannot be refused.
txn_reject_publish_test(Config) ->
    TxnId = <<"txn">>,
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                max_length => 1,
                overflow_strategy => reject_publish}),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, ok, _} = txn_enq(Config, 2, 2, m2, TxnId, S1),
    {S3, {txn_rejected, maxlen}, _} = txn_enq(Config, 3, 3, m3, TxnId, S2),
    %% The transaction cannot commit any more.
    {S4, {txn_rejected, maxlen}, _} = txn_enq(Config, 4, 4, m4, TxnId, S3),
    %% A resend of the rejected enqueue is rejected again.
    {S5, {txn_rejected, maxlen}, _} = txn_enq(Config, 5, 3, m3, TxnId, S4),
    ?assertMatch(#{num_pending_txn_posts := 2}, rabbit_fifo:overview(S5)),
    {S6, ok, _} = txn_discharge(Config, 6, 0, TxnId, abort, S5),
    ?assertMatch(#{num_messages := 0,
                   num_pending_txns := 0}, rabbit_fifo:overview(S6)),
    ok.

%% With drop-head, pending enqueues do not drop ready messages
%% before the commit.
txn_drop_head_test(Config) ->
    TxnId = <<"txn">>,
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                max_length => 1,
                overflow_strategy => drop_head}),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, ok, _} = txn_enq(Config, 2, 2, m2, TxnId, S1),
    {S3, _} = enq(Config, 3, 3, n1, S2),
    ?assertMatch(#{num_messages := 1}, rabbit_fifo:overview(S3)),
    {S4, ok, _} = txn_discharge(Config, 4, 0, TxnId, commit, S3),
    ?assertMatch(#{num_messages := 1}, rabbit_fifo:overview(S4)),
    {_, 2} = deq_idx(Config, 5, 0, S4),
    ok.

%% Ra requires live_indexes/1 to be ordered by Raft index.
txn_live_indexes_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, _} = enq(Config, 2, 2, n1, S1),
    %% The body of a pending enqueue must survive log compaction.
    ?assertEqual({ra_seq, ra_seq:from_list([1, 2])}, rabbit_fifo:live_indexes(S2)),
    ?assertMatch(#{smallest_raft_index := 1}, rabbit_fifo:overview(S2)),
    {S3, _} = enq(Config, 3, 3, n2, S2),
    {S4, ok, _} = txn_discharge(Config, 4, 0, TxnId, commit, S3),
    %% The ready messages are at indexes 2, 3 and 1 in delivery order.
    ?assertMatch(#rabbit_fifo{txns = #txns{unsorted_pq = true}}, S4),
    ?assertEqual({ra_seq, ra_seq:from_list([1, 2, 3])}, rabbit_fifo:live_indexes(S4)),
    %% The overview estimates the smallest index from the heads of the buckets.
    ?assertMatch(#{smallest_raft_index := 2}, rabbit_fifo:overview(S4)),
    {S5, 2} = deq_idx(Config, 5, 0, S4),
    {S6, 3} = deq_idx(Config, 6, 0, S5),
    ?assertEqual({ra_seq, ra_seq:from_list([1])}, rabbit_fifo:live_indexes(S6)),
    {S7, 1} = deq_idx(Config, 7, 0, S6),
    %% The flag is cleared once the priority queue is empty.
    ?assertMatch(#rabbit_fifo{txns = #txns{unsorted_pq = false}}, S7),
    ?assertEqual({ra_seq, []}, rabbit_fifo:live_indexes(S7)),
    ok.

%% The message becomes available at commit, so its TTL starts then.
txn_ttl_starts_at_commit_test(Config) ->
    TxnId = <<"txn">>,
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B),
                msg_ttl => 1000}),
    {S1, ok, _} = txn_enq(Config, 1, 0, 1, m1, TxnId, S0),
    {S2, ok, _} = txn_discharge(Config, 2, 5000, TxnId, commit, S1),
    {_, 1} = deq_idx(Config, 3, 5500, S2),
    {S3, _, _} = apply(meta(Config, 4, 6500),
                       rabbit_fifo:make_checkout({<<"c">>, self()}, {dequeue, settled}, #{}),
                       S2),
    ?assertMatch(#{num_messages := 0}, rabbit_fifo:overview(S3)),
    ok.

%% A delivery time is evaluated with the time of the commit.
txn_delivery_time_test(Config) ->
    Msg = mc:set_annotation(?ANN_DELIVERY_TIME, 10_000, mk_mc(<<"m1">>)),
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, Msg, <<"txn 1">>, S0),
    {S2, ok, _} = txn_discharge(Config, 2, 5000, <<"txn 1">>, commit, S1),
    ?assertMatch(#{num_delayed_messages := 1,
                   num_ready_messages := 0}, rabbit_fifo:overview(S2)),
    {S3, ok, _} = txn_enq(Config, 3, 2, Msg, <<"txn 2">>, S2),
    {S4, ok, _} = txn_discharge(Config, 4, 20_000, <<"txn 2">>, commit, S3),
    ?assertMatch(#{num_ready_messages := 1}, rabbit_fifo:overview(S4)),
    ok.

%% A purge does not drop pending enqueues, because they are not in the
%% queue yet.
txn_purge_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, {purge, 0}, _} = apply(meta(Config, 2), rabbit_fifo:make_purge(), S1),
    {S3, ok, _} = txn_discharge(Config, 3, 0, TxnId, commit, S2),
    ?assertMatch(#{num_messages := 1}, rabbit_fifo:overview(S3)),
    ok.

%% A new leader monitors the owners of pending transactions.
txn_state_enter_monitors_owner_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, <<"txn">>, S0),
    {S2, _, _} = apply(meta(Config, 2), {down, self(), noproc}, S1),
    ?assertMatch(#{num_enqueuers := 0,
                   num_pending_txns := 1}, rabbit_fifo:overview(S2)),
    Effects = rabbit_fifo:state_enter(leader, S2),
    ?ASSERT_EFF({monitor, process, P}, P == self(), Effects),
    ok.

%% The log entry of a committed message is the transactional command.
txn_read_committed_message_test(Config) ->
    TxnId = <<"txn">>,
    Cmd = rabbit_fifo:make_tx(TxnId, rabbit_fifo:make_enqueue(self(), 1, m1)),
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = apply(meta(Config, 1, 0, {notify, 1, self()}), Cmd, S0),
    {S2, ok, _} = txn_discharge(Config, 2, 0, TxnId, commit, S1),
    {_, _, Effs} = apply(meta(Config, 3),
                         rabbit_fifo:make_checkout({<<"c">>, self()}, {dequeue, settled}, #{}),
                         S2),
    {value, {log, [1], Fun}} = lists:search(fun(E) -> element(1, E) == log end, Effs),
    ?assertMatch([{reply, _, {wrap_reply, {dequeue, {_, {_, m1}}, 0}}}], Fun([Cmd])),
    ok.

convert_v9_to_v10_test(Config) ->
    ConfigV9 = [{machine_version, 9} | Config],
    ConfigV10 = [{machine_version, 10} | Config],
    S0 = rabbit_fifo_v9:init(#{name => ?FUNCTION_NAME,
                               queue_resource => rabbit_misc:r("/", queue, ?FUNCTION_NAME_B)}),
    {S1, _, _} = rabbit_fifo_v9:apply(meta(ConfigV9, 1, 0, {notify, 1, self()}),
                                      rabbit_fifo_v9:make_enqueue(self(), 1, m1), S0),
    {S2, ok, _} = rabbit_fifo:apply(meta(ConfigV10, 2), {machine_version, 9, 10}, S1),
    ?assertMatch(#rabbit_fifo{cfg = #cfg{acquired_limit = undefined},
                              txns = #txns{}}, S2),
    ?assertMatch(#{num_messages := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S2)),
    {S3, ok, _} = txn_enq(ConfigV10, 3, 2, m2, <<"txn">>, S2),
    {S4, ok, _} = txn_discharge(ConfigV10, 4, 0, <<"txn">>, commit, S3),
    ?assertMatch(#{num_messages := 2}, rabbit_fifo:overview(S4)),
    ok.

txn_settle_commit_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, _} = enq(Config, 2, 2, m2, S1),
    {S3, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 3, Cid, 2, S2),
    {S4, ok, Effs4} = txn_settle(Config, 4, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S3),
    %% Resolution of pending work depends on the monitor of the owner.
    ?ASSERT_EFF({monitor, process, P}, P == self(), Effs4),
    %% The message stays checked out until the commit.
    ?assertMatch(#{num_messages := 2,
                   num_checked_out := 2,
                   num_pending_txns := 1,
                   num_pending_txn_retirements := 1}, rabbit_fifo:overview(S4)),
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 0,
                   num_pending_txn_retirements := 0}, rabbit_fifo:overview(S5)),
    ?assertEqual([], rabbit_fifo:get_checked_out(CKey, MsgId, MsgId, S5)),
    ok.

%% On abort, the messages stay checked out.
txn_settle_abort_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, _} = txn_discharge(Config, 4, 0, TxnId, abort, S3),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S4)),
    %% The client settles the message again.
    {S5, _} = settle(Config, CKey, 5, [MsgId], S4),
    ?assertMatch(#{num_messages := 0}, rabbit_fifo:overview(S5)),
    ok.

%% A prepared transaction no longer belongs to its owner, which can start
%% another transaction while the first one waits for its outcome.
txn_prepare_test(Config) ->
    Txn1 = <<"txn 1">>,
    Txn2 = <<"txn 2">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, Txn1, S0),
    %% Without prepare the owner holds one pending transaction.
    {_, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 2, 2, m2, Txn2, S1),
    {S2, ok, []} = txn_prepare(Config, 2, Txn1, S1),
    %% Prepares are idempotent, and a transaction the queue holds nothing
    %% for is a no-op.
    {S2a, ok, []} = txn_prepare(Config, 3, Txn1, S2),
    {S2b, ok, []} = txn_prepare(Config, 4, <<"unknown">>, S2a),
    ?assertMatch(#{num_pending_txns := 1,
                   num_pending_txn_posts := 1}, rabbit_fifo:overview(S2b)),
    {S3, ok, _} = txn_enq(Config, 5, 2, m2, Txn2, S2b),
    ?assertMatch(#{num_messages := 0,
                   num_pending_txns := 2,
                   num_pending_txn_posts := 2}, rabbit_fifo:overview(S3)),
    ?assert(rabbit_fifo:query_txn_pending(Txn1, S3)),
    {S4, ok, _} = txn_discharge(Config, 6, 0, Txn2, commit, S3),
    {S5, ok, _} = txn_discharge(Config, 7, 0, Txn1, commit, S4),
    ?assertMatch(#{num_messages := 2,
                   num_pending_txns := 0,
                   num_pending_txn_posts := 0}, rabbit_fifo:overview(S5)),
    %% The enqueues are in the order of the commits.
    {S6, 5} = deq_idx(Config, 8, 200, S5),
    {_, 1} = deq_idx(Config, 9, 200, S6),
    ok.

txn_prepare_settle_resend_test(Config) ->
    lists:foreach(fun(Outcome) -> txn_prepare_settle_resend(Config, Outcome) end,
                  [commit, abort]).

txn_prepare_settle_resend(Config, Outcome) ->
    TxnId = <<"prepared">>,
    NextTxnId = <<"next">>,
    Cid = {<<"consumer">>, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey, next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    Settlement = rabbit_fifo:make_settle(CKey, [MsgId]),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, Settlement, S2),
    {S4, ok, _} = txn_enq(Config, 4, 2, m2, TxnId, S3),
    {S5, ok, _} = txn_prepare(Config, 5, TxnId, S4),
    {S6, ok, _} = txn_settle(Config, 6, TxnId, Settlement, S5),
    {S7, ok, _} = txn_enq(Config, 7, 3, m3, NextTxnId, S6),
    {S8, ok, _} = txn_settle(Config, 8, TxnId, Settlement, S7),
    {S9, ok, _} = txn_enq(Config, 9, 2, m2, TxnId, S8),
    ?assertMatch(#{num_pending_txns := 2,
                   num_pending_txn_posts := 2,
                   num_pending_txn_retirements := 1}, rabbit_fifo:overview(S9)),
    ?assertMatch(#{prepared := true, enqueues := 1, settlements := 1},
                 rabbit_fifo:query_txn_info(TxnId, S9)),
    {S10, _, _} = apply(meta(Config, 10), rabbit_fifo:make_checkout(Cid, remove, #{}), S9),
    {S11, ok, _} = txn_settle(Config, 11, TxnId, Settlement, S10),
    {S12, ok, _} = txn_discharge(Config, 12, 0, TxnId, Outcome, S11),
    ?assertNot(rabbit_fifo:query_txn_pending(TxnId, S12)),
    ?assert(rabbit_fifo:query_txn_pending(NextTxnId, S12)),
    {S13, ok, _} = txn_discharge(Config, 13, 0, NextTxnId, commit, S12),
    ?assertMatch(#{num_messages := 2,
                   num_pending_txns := 0,
                   num_pending_txn_posts := 0,
                   num_pending_txn_retirements := 0}, rabbit_fifo:overview(S13)),
    ExpectedIdx = case Outcome of commit -> 4; abort -> 1 end,
    {S14, ExpectedIdx} = deq_idx(Config, 14, 0, S13),
    {_, 7} = deq_idx(Config, 15, 0, S14),
    ok.

txn_prepare_rejects_new_work_test(Config) ->
    TxnId = <<"prepared">>,
    Cid = {<<"consumer">>, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey, next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_enq(Config, 3, 2, m2, TxnId, S2),
    {S4, ok, _} = txn_prepare(Config, 4, TxnId, S3),
    {S5, {txn_rejected, txn_conflict}, _} =
        txn_settle(Config, 5, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S4),
    {S6, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 6, 3, m3, TxnId, S5),
    ?assertMatch(#{prepared := true, enqueues := 1, settlements := 0},
                 rabbit_fifo:query_txn_info(TxnId, S6)),
    {S7, ok, _} = txn_discharge(Config, 7, 0, TxnId, commit, S6),
    ?assertMatch(#{num_messages := 2,
                   num_pending_txns := 0}, rabbit_fifo:overview(S7)),
    ok.

txn_prepare_enqueue_after_owner_down_test(Config) ->
    TxnId = <<"prepared">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, ok, _} = txn_prepare(Config, 2, TxnId, S1),
    {S3, _, _} = apply(meta(Config, 3), {down, self(), noproc}, S2),
    {S4, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 4, 1, m1, TxnId, S3),
    ?assertMatch(#{prepared := true, enqueues := 1},
                 rabbit_fifo:query_txn_info(TxnId, S4)),
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    ?assertMatch(#{num_messages := 1,
                   num_pending_txns := 0,
                   num_pending_txn_posts := 0}, rabbit_fifo:overview(S5)),
    {_, 1} = deq_idx(Config, 6, 0, S5),
    ok.

%% A prepared transaction does not depend on its owner.
txn_prepare_owner_down_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    %% An open transaction is resolved when its owner is down.
    {_, _, Effs1} = apply(meta(Config, 2), {down, self(), noproc}, S1),
    ?ASSERT_EFF({aux, {resolve_txns, [Id]}}, Id == TxnId, Effs1),
    {S2, ok, []} = txn_prepare(Config, 2, TxnId, S1),
    {S3, _, Effs2} = apply(meta(Config, 3), {down, self(), noproc}, S2),
    ?ASSERT_NO_EFF({aux, {resolve_txns, _}}, Effs2),
    ?assertMatch(#{num_messages := 0,
                   num_pending_txns := 1,
                   num_pending_txn_posts := 1}, rabbit_fifo:overview(S3)),
    %% The queue asks the log about it on a tick, whatever the age, but
    %% not as often as about a transaction that is open.
    Effs3 = rabbit_fifo:tick(1, S3),
    ?assert(lists:member({aux, {resolve_txns, [], [TxnId]}}, Effs3)),
    {S4, ok, _} = txn_discharge(Config, 4, 0, TxnId, commit, S3),
    ?assertMatch(#{num_messages := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S4)),
    ok.

%% A resolver for open transactions does not hold back the prepared ones.
txn_resolve_prepared_with_open_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, <<"prepared">>, S0),
    {S2, ok, _} = txn_prepare(Config, 2, <<"prepared">>, S1),
    {S3, ok, _} = txn_enq(Config, 3, 2, m2, <<"open">>, S2),
    {S4, _, _} = apply(meta(Config, 4), {down, self(), noproc}, S3),
    ?assertMatch([{aux, {resolve_txns, [<<"open">>], [<<"prepared">>]}}],
                 [E || {aux, {resolve_txns, _, _}} = E <- rabbit_fifo:tick(1, S4)]),
    _ = ra_machine_ets:start_link(),
    %% The cache is the seventh element of the aux record.
    Resolver = spawn(fun() -> receive stop -> ok end end),
    Aux0 = setelement(7, init_aux(?FUNCTION_NAME), #{txn_resolver => Resolver}),
    Cmd = {resolve_txns, [<<"open">>], [<<"prepared">>]},
    {no_reply, Aux0, _} = handle_aux(leader, cast, Cmd, Aux0, #{}),
    MRef = erlang:monitor(process, Resolver),
    Resolver ! stop,
    receive {'DOWN', MRef, process, Resolver, _} -> ok end,
    {no_reply, Aux1, _} = handle_aux(leader, cast, Cmd, Aux0, #{}),
    ?assertMatch(#{prepared_resolved_at := _}, element(7, Aux1)),
    ok.

%% The session has forgotten the deliveries of a prepared transaction, so an
%% abort returns the messages instead of leaving them checked out.
txn_prepare_settle_abort_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, []} = txn_prepare(Config, 4, TxnId, S3),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 1,
                   num_pending_txn_retirements := 1}, rabbit_fifo:overview(S4)),
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, abort, S4),
    %% The consumer has credit, so the message is delivered again.
    ?assertMatch(#{num_messages := 1,
                   num_pending_txns := 0,
                   num_pending_txn_retirements := 0}, rabbit_fifo:overview(S5)),
    ?assertEqual([], rabbit_fifo:get_checked_out(CKey, MsgId, MsgId, S5)),
    ?assertMatch([{_, {1, #{delivery_count := 1}}}],
                 rabbit_fifo:get_checked_out(CKey, MsgId + 1, MsgId + 1, S5)),
    ok.

txn_prepare_orphan_abort_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, []} = txn_prepare(Config, 4, TxnId, S3),
    {S5, _, _} = apply(meta(Config, 5), rabbit_fifo:make_checkout(Cid, remove, #{}), S4),
    {S6, ok, _} = txn_discharge(Config, 6, 0, TxnId, abort, S5),
    {S7, #{key := CKey2,
           next_msg_id := MsgId2}, _} = checkout(Config, 7, {<<"c2">>, self()}, 1, S6),
    ?assertMatch([{_, {1, #{delivery_count := 1}}}],
                 rabbit_fifo:get_checked_out(CKey2, MsgId2, MsgId2, S7)),
    ok.

%% A prepared settlement is applied on commit.
txn_prepare_settle_commit_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, []} = txn_prepare(Config, 4, TxnId, S3),
    %% The message stays checked out, and is not returned implicitly when its
    %% consumer is removed.
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    ?assertMatch(#{num_messages := 0,
                   num_checked_out := 0,
                   num_pending_txns := 0}, rabbit_fifo:overview(S5)),
    ok.

txn_return_commit_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_return(CKey, [MsgId]), S2),
    ?assertMatch([{MsgId, _}], rabbit_fifo:get_checked_out(CKey, MsgId, MsgId, S3)),
    {S4, ok, Effs} = txn_discharge(Config, 4, 0, TxnId, commit, S3),
    %% The returned message is delivered again.
    ?ASSERT_EFF({log_ext, [1], _Fun, _}, Effs),
    ?assertMatch([{_, {1, _}}], rabbit_fifo:get_checked_out(CKey, MsgId + 1, MsgId + 1, S4)),
    ok.

%% Dead lettering of a discarded message happens at commit.
txn_discard_commit_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r(<<"/">>, queue, ?FUNCTION_NAME_B),
                dead_letter_handler => {at_most_once, {somemod, somefun, [somearg]}}}),
    Mc = mk_mc(<<"m1">>),
    Enq = rabbit_fifo:make_enqueue(self(), 1, Mc),
    {S1, _} = enq(Config, 1, 1, Mc, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, Effs3} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_discard(CKey, [MsgId]), S2),
    ?ASSERT_NO_EFF({log, [1], _}, Effs3),
    {S4, ok, Effs4} = txn_discharge(Config, 4, 0, TxnId, commit, S3),
    {value, {log, [1], Fun}} = lists:search(fun(E) -> element(1, E) == log end, Effs4),
    ?assertMatch([{mod_call, somemod, somefun, [somearg, rejected, [_]]}], Fun([Enq])),
    ?assertMatch(#{num_messages := 0}, rabbit_fifo:overview(S4)),
    ok.

%% A settlement that could not be applied at commit is rejected, and the
%% transaction rejects all further work.
txn_settle_not_checked_out_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, {txn_rejected, not_checked_out}, _} =
        txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId, MsgId + 1]), S2),
    {S4, {txn_rejected, not_checked_out}, _} = txn_enq(Config, 4, 2, m2, TxnId, S3),
    %% The consumer does not exist.
    {_, {txn_rejected, not_checked_out}, _} =
        txn_settle(Config, 5, <<"txn 2">>, rabbit_fifo:make_settle(CKey + 1, [MsgId]),
                   test_init(?FUNCTION_NAME)),
    {S5, ok, _} = txn_discharge(Config, 6, 0, TxnId, abort, S4),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S5)),
    ok.

%% A settlement resent after the consumer was removed, for example after a
%% leader change, does not fail the transaction.
txn_settle_resend_after_consumer_removed_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    Settle = rabbit_fifo:make_settle(CKey, [MsgId]),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, Settle, S2),
    {S4, _, _} = apply(meta(Config, 4), rabbit_fifo:make_checkout(Cid, remove, #{}), S3),
    {S5, ok, _} = txn_settle(Config, 5, TxnId, Settle, S4),
    {S6, ok, _} = txn_discharge(Config, 6, 0, TxnId, commit, S5),
    ?assertMatch(#{num_messages := 0,
                   num_pending_txns := 0}, rabbit_fifo:overview(S6)),
    ok.

txn_enqueue_resend_after_conflict_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, <<"txn 1">>, S0),
    {S2, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 2, 2, m2, <<"txn 2">>, S1),
    {_, {txn_rejected, txn_conflict}, _} = txn_enq(Config, 3, 2, m2, <<"txn 2">>, S2),
    ok.

txn_without_owner_test(Config) ->
    S0 = test_init(?FUNCTION_NAME),
    Cmd = rabbit_fifo:make_tx(<<"txn">>, rabbit_fifo:make_enqueue(self(), 1, m1)),
    ?assertEqual({S0, {txn_rejected, no_owner}, []}, apply(meta(Config, 1), Cmd, S0)),
    ok.

txn_settle_conflict_test(Config) ->
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_enq(Config, 3, 2, m2, <<"txn 1">>, S2),
    {_, {txn_rejected, txn_conflict}, _} =
        txn_settle(Config, 4, <<"txn 2">>, rabbit_fifo:make_settle(CKey, [MsgId]), S3),
    ok.

%% A settlement outside of the transaction, for example after the
%% transaction has been decided to abort, is applied as usual.
txn_settle_then_settle_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, _} = return(Config, CKey, 4, MsgId, S3),
    %% The message is delivered again with the next message ID.
    ?assertMatch([{_, {1, _}}], rabbit_fifo:get_checked_out(CKey, MsgId + 1, MsgId + 1, S4)),
    %% The pending settlement no longer applies.
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1}, rabbit_fifo:overview(S5)),
    ok.

%% Posting and retirement in the same transaction.
txn_enqueue_and_settle_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 2, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, _} = txn_enq(Config, 4, 2, m2, TxnId, S3),
    ?assertMatch(#{num_messages := 1,
                   num_pending_txn_retirements := 1,
                   num_pending_txn_posts := 1}, rabbit_fifo:overview(S4)),
    {S5, ok, Effs} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    ?ASSERT_EFF({log_ext, [4], _Fun, _}, Effs),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1}, rabbit_fifo:overview(S5)),
    ok.

txn_info_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    ?assertEqual(#{held => false}, rabbit_fifo:query_txn_info(TxnId, S0)),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 2, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, ok, _} = txn_enq(Config, 4, 2, m2, TxnId, S3),
    {S5, ok, _} = txn_enq(Config, 5, 3, m3, TxnId, S4),
    ?assertMatch(#{held := true,
                   enqueues := 2,
                   enqueue_bytes := _,
                   settlements := 1},
                 rabbit_fifo:query_txn_info(TxnId, S5)),
    {S6, ok, []} = txn_prepare(Config, 6, TxnId, S5),
    ?assertMatch(#{held := true, enqueues := 2, settlements := 1},
                 rabbit_fifo:query_txn_info(TxnId, S6)),
    {S7, ok, _} = txn_discharge(Config, 7, 0, TxnId, commit, S6),
    ?assertEqual(#{held => false}, rabbit_fifo:query_txn_info(TxnId, S7)),
    ok.

%% The queue asks the coordinator when the owner of a transaction goes down.
txn_owner_down_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, _, Effs} = apply(meta(Config, 2), {down, self(), noproc}, S1),
    ?ASSERT_EFF({aux, {resolve_txns, [Id]}}, Id == TxnId, Effs),
    %% The pending work is kept until the transaction is resolved.
    ?assertMatch(#{num_enqueuers := 0,
                   num_pending_txns := 1}, rabbit_fifo:overview(S2)),
    %% A new leader and the tick ask again.
    ?ASSERT_EFF({aux, {resolve_txns, [Id]}}, Id == TxnId, rabbit_fifo:state_enter(leader, S2)),
    ?ASSERT_EFF({aux, {resolve_txns, [Id], []}}, Id == TxnId, rabbit_fifo:tick(1, S2)),
    %% The resolver applies the outcome.
    {S3, ok, _} = txn_discharge(Config, 3, 0, TxnId, abort, S2),
    ?assertMatch(#{num_pending_txns := 0}, rabbit_fifo:overview(S3)),
    ?assertEqual([], resolve_effects(rabbit_fifo:tick(1, S3))),
    ok.

%% On noconnection, the owner might have committed before it got
%% disconnected, or it might still be alive.
txn_owner_noconnection_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    {S2, _, Effs2} = apply(meta(Config, 2), {down, self(), noconnection}, S1),
    ?ASSERT_EFF({aux, {resolve_txns, [Id]}}, Id == TxnId, Effs2),
    {S3, _, Effs3} = apply(meta(Config, 3), {nodeup, node()}, S2),
    %% A real down follows if the owner has exited.
    ?ASSERT_EFF({monitor, process, P}, P == self(), Effs3),
    ?assertEqual([], resolve_effects(rabbit_fifo:tick(1, S3))),
    ok.

%% The coordinator might abort a transaction while its owner is alive.
txn_timeout_resolves_test(Config) ->
    TxnId = <<"txn">>,
    Timeout = rabbit_txn_coordinator:timeout(),
    S0 = test_init(?FUNCTION_NAME),
    {S1, ok, _} = txn_enq(Config, 1, 1000, 1, m1, TxnId, S0),
    ?assertEqual([], resolve_effects(rabbit_fifo:tick(1000 + Timeout - 1, S1))),
    ?ASSERT_EFF({aux, {resolve_txns, [Id], []}}, Id == TxnId,
                rabbit_fifo:tick(1000 + Timeout, S1)),
    ok.

txn_pending_query_test(Config) ->
    TxnId = <<"txn">>,
    S0 = test_init(?FUNCTION_NAME),
    ?assertNot(rabbit_fifo:query_txn_pending(TxnId, S0)),
    {S1, ok, _} = txn_enq(Config, 1, 1, m1, TxnId, S0),
    ?assert(rabbit_fifo:query_txn_pending(TxnId, S1)),
    {S2, ok, _} = txn_discharge(Config, 2, 0, TxnId, commit, S1),
    ?assertNot(rabbit_fifo:query_txn_pending(TxnId, S2)),
    ok.

%% Messages with a pending settlement are not returned when their consumer
%% goes down. They move into the transaction, which applies the settlement
%% on commit.
txn_consumer_down_commit_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, _} = enq(Config, 2, 2, m2, S1),
    {S3, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 3, Cid, 2, S2),
    {S4, ok, _} = txn_settle(Config, 4, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S3),
    {S5, _, _} = apply(meta(Config, 5), {down, self(), noproc}, S4),
    ?assertMatch(#{num_consumers := 0,
                   num_checked_out := 0,
                   num_ready_messages := 1,
                   num_messages := 2,
                   num_pending_txn_retirements := 1}, rabbit_fifo:overview(S5)),
    %% The body of the message with the pending settlement must survive
    %% log compaction.
    ?assertEqual({ra_seq, ra_seq:from_list([1, 2])}, rabbit_fifo:live_indexes(S5)),
    {S6, ok, _} = txn_discharge(Config, 6, 0, TxnId, commit, S5),
    ?assertMatch(#{num_messages := 1,
                   num_ready_messages := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S6)),
    {_, 2, _} = deq_header(Config, 7, S6),
    ok.

%% On abort, the queue returns the message as the removal of the consumer
%% would have.
txn_consumer_down_abort_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S2),
    {S4, _, _} = apply(meta(Config, 4), {down, self(), noproc}, S3),
    ?assertMatch(#{num_ready_messages := 0}, rabbit_fifo:overview(S4)),
    {S5, ok, _} = txn_discharge(Config, 5, 0, TxnId, abort, S4),
    ?assertMatch(#{num_messages := 1,
                   num_ready_messages := 1,
                   num_pending_txns := 0}, rabbit_fifo:overview(S5)),
    {_, 1, Header} = deq_header(Config, 6, S5),
    ?assertMatch(#{delivery_count := 1}, Header),
    ok.

%% The same applies when the consumer is removed, for example when its
%% link is detached.
txn_consumer_removed_discard_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = init(#{name => ?FUNCTION_NAME,
                queue_resource => rabbit_misc:r(<<"/">>, queue, ?FUNCTION_NAME_B),
                dead_letter_handler => {at_most_once, {somemod, somefun, [somearg]}}}),
    Mc = mk_mc(<<"m1">>),
    Enq = rabbit_fifo:make_enqueue(self(), 1, Mc),
    {S1, _} = enq(Config, 1, 1, Mc, S0),
    {S2, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 2, Cid, 1, S1),
    {S3, ok, _} = txn_settle(Config, 3, TxnId, rabbit_fifo:make_discard(CKey, [MsgId]), S2),
    {S4, _, _} = apply(meta(Config, 4), rabbit_fifo:make_checkout(Cid, remove, #{}), S3),
    ?assertMatch(#{num_consumers := 0,
                   num_ready_messages := 0,
                   num_pending_txn_retirements := 1}, rabbit_fifo:overview(S4)),
    {S5, ok, Effs} = txn_discharge(Config, 5, 0, TxnId, commit, S4),
    {value, {log, [1], Fun}} = lists:search(fun(E) -> element(1, E) == log end, Effs),
    ?assertMatch([{mod_call, somemod, somefun, [somearg, rejected, [_]]}], Fun([Enq])),
    ?assertMatch(#{num_messages := 0}, rabbit_fifo:overview(S5)),
    ok.

%% Messages with a pending settlement do not time out.
txn_consumer_timeout_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, _} = enq(Config, 2, 2, m2, S1),
    {S3, _, _} = apply(meta(Config, 3, 0),
                       rabbit_fifo:make_checkout(Cid, {auto, {simple_prefetch, 2}},
                                                 #{timeout => 1000}),
                       S2),
    CKey = 3,
    {S4, ok, _} = txn_settle(Config, 4, TxnId, rabbit_fifo:make_settle(CKey, [0]), S3),
    {S5, _, _} = apply(meta(Config, 5, 1001), {timeout, evaluate_consumer_timeout}, S4),
    ?assertMatch([{0, _}], rabbit_fifo:get_checked_out(CKey, 0, 1, S5)),
    ?assertMatch(#rabbit_fifo{next_consumer_timeout = infinity}, S5),
    %% After an abort, the message can time out again.
    {S6, ok, Effs} = txn_discharge(Config, 6, 1002, TxnId, abort, S5),
    ?ASSERT_EFF({timer, evaluate_consumer_timeout, 1000, {abs, true}}, Effs),
    ?assertMatch(#rabbit_fifo{next_consumer_timeout = 1000}, S6),
    ok.

%% A suspected down consumer keeps its messages with a pending settlement
%% after the disconnected timeout.
txn_consumer_disconnected_timeout_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, _} = enq(Config, 2, 2, m2, S1),
    {S3, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 3, Cid, 2, S2),
    {S4, ok, _} = txn_settle(Config, 4, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S3),
    {S5, _, _} = apply(meta(Config, 5), {down, self(), noconnection}, S4),
    {S6, _, _} = apply(meta(Config, 6), {timeout, {consumer_disconnected_timeout, CKey}}, S5),
    ?assertMatch([{MsgId, _}], rabbit_fifo:get_checked_out(CKey, MsgId, MsgId + 1, S6)),
    ?assertMatch(#{num_ready_messages := 1}, rabbit_fifo:overview(S6)),
    {S7, ok, _} = txn_discharge(Config, 7, 0, TxnId, commit, S6),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 0}, rabbit_fifo:overview(S7)),
    ok.

%% After an abort, the disconnected timeout returns the messages that had a
%% pending settlement.
txn_consumer_disconnected_timeout_abort_test(Config) ->
    TxnId = <<"txn">>,
    Cid = {?FUNCTION_NAME_B, self()},
    S0 = test_init(?FUNCTION_NAME),
    {S1, _} = enq(Config, 1, 1, m1, S0),
    {S2, _} = enq(Config, 2, 2, m2, S1),
    {S3, #{key := CKey,
           next_msg_id := MsgId}, _} = checkout(Config, 3, Cid, 2, S2),
    {S4, ok, _} = txn_settle(Config, 4, TxnId, rabbit_fifo:make_settle(CKey, [MsgId]), S3),
    {S5, _, _} = apply(meta(Config, 5), {down, self(), noconnection}, S4),
    {S6, _, _} = apply(meta(Config, 6), {timeout, {consumer_disconnected_timeout, CKey}}, S5),
    {S7, ok, Effs} = txn_discharge(Config, 7, 0, TxnId, abort, S6),
    ?ASSERT_EFF({timer, {consumer_disconnected_timeout, K}, 60_000}, K == CKey, Effs),
    ?assertMatch([{MsgId, _}], rabbit_fifo:get_checked_out(CKey, MsgId, MsgId, S7)),
    {S8, _, _} = apply(meta(Config, 8), {timeout, {consumer_disconnected_timeout, CKey}}, S7),
    ?assertMatch(#{num_messages := 2,
                   num_ready_messages := 2,
                   num_checked_out := 0}, rabbit_fifo:overview(S8)),
    ok.

resolve_effects(Effects) ->
    [E || {aux, {resolve_txns, _, _}} = E <- Effects].

%% Dequeues the next message and returns its Raft index and header.
deq_header(Config, Idx, State0) ->
    {State, _, Effs} = apply(meta(Config, Idx),
                             rabbit_fifo:make_checkout({<<"d">>, self()},
                                                       {dequeue, unsettled}, #{}),
                             State0),
    {value, {log, [RaftIdx], Fun}} = lists:search(fun(E) -> element(1, E) == log end, Effs),
    [{reply, _, {wrap_reply, {dequeue, {_, {Header, _}}, _}}}] =
        Fun([rabbit_fifo:make_enqueue(self(), 1, msg)]),
    {State, RaftIdx, Header}.

txn_settle(Config, Idx, TxnId, Settlement, State) ->
    apply(meta(Config, Idx, 0, {notify, Idx, self()}),
          rabbit_fifo:make_tx(TxnId, Settlement),
          State).

txn_enq(Config, Idx, Seq, Msg, TxnId, State) ->
    txn_enq(Config, Idx, 0, Seq, Msg, TxnId, State).

txn_enq(Config, Idx, Ts, Seq, Msg, TxnId, State) ->
    apply(meta(Config, Idx, Ts, {notify, Seq, self()}),
          rabbit_fifo:make_tx(TxnId, rabbit_fifo:make_enqueue(self(), Seq, Msg)),
          State).

txn_prepare(Config, Idx, TxnId, State) ->
    apply(meta(Config, Idx), rabbit_fifo:make_tx_prepare(TxnId), State).

txn_discharge(Config, Idx, Ts, TxnId, Outcome, State) ->
    apply(meta(Config, Idx, Ts), rabbit_fifo:make_tx_discharge(TxnId, Outcome), State).

%% Dequeues the next message and returns its Raft index.
deq_idx(Config, Idx, Ts, State0) ->
    {State, _, Effs} = apply(meta(Config, Idx, Ts),
                             rabbit_fifo:make_checkout({<<"c">>, self()},
                                                       {dequeue, settled}, #{}),
                             State0),
    {value, {log, [RaftIdx], _}} = lists:search(fun(E) -> element(1, E) == log end, Effs),
    {State, RaftIdx}.

%% Utility

init(Conf) -> rabbit_fifo:init(Conf).
make_register_enqueuer(Pid) -> rabbit_fifo:make_register_enqueuer(Pid).
apply(Meta, Entry, State) -> rabbit_fifo:apply(Meta, Entry, State).
init_aux(Conf) -> rabbit_fifo:init_aux(Conf).
handle_aux(S, T, C, A, A2) -> rabbit_fifo:handle_aux(S, T, C, A, A2).
make_checkout(C, S, M) -> rabbit_fifo:make_checkout(C, S, M).
make_enqueue(P, S, M) -> rabbit_fifo:make_enqueue(P, S, M).

cid(A) when is_atom(A) ->
    atom_to_binary(A, utf8).

single_active_invariant(#rabbit_fifo{consumers = Cons,
                                     waiting_consumers = Waiting}) ->
    1 >= map_size(maps:filter(fun (_, #consumer{status = S}) ->
                                      S == up
                              end, Cons)) andalso
    %% Only a cancelled consumer that consumes again is also waiting.
    not lists:any(fun ({K, _}) ->
                          case Cons of
                              #{K := #consumer{status = cancelled}} ->
                                  false;
                              #{K := #consumer{status = {_, cancelled}}} ->
                                  false;
                              #{} ->
                                  is_map_key(K, Cons)
                          end
                  end, Waiting) andalso
    not lists:any(fun ({_, #consumer{status = S}}) ->
                          S == quiescing orelse
                          (is_tuple(S) andalso element(2, S) == quiescing)
                  end, Waiting).

mk_mc(Body) ->
    mk_mc(Body, #'P_basic'{}).

mk_mc(Body, BasicProps) ->
    mc_amqpl:from_basic_message(
      #basic_message{routing_keys = [<<"">>],
                     exchange_name = #resource{name = <<"x">>,
                                               kind = exchange,
                                               virtual_host = <<"v">>},
                     content = #content{properties = BasicProps,
                                        payload_fragments_rev = [Body]}}).
