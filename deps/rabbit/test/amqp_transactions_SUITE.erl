%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% AMQP 1.0 local transactions, using the in-memory transaction coordinator.
-module(amqp_transactions_SUITE).

-compile([export_all,
          nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp10_common/include/amqp10_framing.hrl").

-import(rabbit_ct_broker_helpers,
        [rpc/4,
         rpc/5]).
-import(rabbit_ct_helpers,
        [eventually/1,
         eventually/3]).
-import(amqp_utils,
        [connection_config/1,
         flush/1,
         wait_for_credit/1,
         end_session_sync/1,
         close_connection_sync/1]).

-define(TIMEOUT, 30_000).
-define(MODIFIED_FAILED, {modified, true, false, #{}}).

all() ->
    [
     {group, cluster_size_1},
     {group, xa}
    ].

groups() ->
    [
     {xa, [shuffle],
      [
       xa_prepare_and_commit,
       xa_prepare_and_rollback,
       xa_calls_with_timeout,
       xa_prepare_without_work,
       xa_duplicate_xid,
       xa_not_prepared,
       xa_unknown_xid,
       xa_commit_on_another_session,
       xa_commit_keeps_record_of_participant_not_found,
       xa_commit_participant_declared_again_as_stream,
       xa_recover_pages,
       xa_retirement_commit,
       xa_retirement_rollback_after_prepare,
       xa_rollback_before_prepare,
       xa_rollback_open_branch,
       xa_rollback_own_open_branch,
       xa_commit_own_branch_while_committing,
       xa_prepare_subtracts_retirements_classic_queue,
       xa_resolve_prepared_branch_quorum_queue,
       xa_resolve_prepared_branch_classic_queue,
       xa_detach_control_link_settles_retired_deliveries,
       xa_discharge_while_preparing,
       xa_session_dies_before_prepare,
       xa_prepare_while_next_branch_open,
       xa_commit_right_after_prepare,
       xa_recover_respects_max_frame_size,
       xa_concurrent_commits,
       xa_commit_on_two_sessions,
       xa_extension_not_offered,
       xa_prepare_commit_transient_classic_queue,
       xa_prepare_rollback_transient_classic_queue,
       xa_retirement_commit_transient_classic_queue,
       xa_retirement_rollback_transient_classic_queue,
       xa_commit_transient_classic_queue_on_another_session,
       xa_commit_classic_queue_after_queue_crash,
       xa_commit_classic_queue_after_purge_and_queue_crash,
       xa_rollback_classic_queue_after_queue_crash,
       xa_rollback_classic_queue_then_queue_crash,
       xa_commit_classic_queue_after_unreadable_txn_file,
       xa_commit_classic_queue_retries_txn_file_update,
       xa_delete_crashed_classic_queue_deletes_txn_file,
       xa_recovery_deletes_unknown_txn_files,
       xa_commit_rejected_and_released_classic_queue,
       xa_prepare_fails_when_classic_queue_cannot_write,
       xa_prepare_retirement_fails_when_classic_queue_cannot_write,
       xa_prepare_fails_when_classic_queue_goes_down,
       xa_prepare_record_not_written,
       xa_prepare_record_unavailable,
       xa_prepare_reply_lost_after_commit,
       xa_prepare_reply_lost_after_forget,
       xa_recover_waits_for_queue_prepare,
       xa_prepare_timeout,
       xa_rollback_full_classic_queue,
       xa_release_full_classic_queue,
       xa_prepared_branch_keeps_classic_queue_from_expiring
      ]},
     {cluster_size_1, [shuffle],
      [
       attach_refused_without_coordinator,
       declare_and_rollback,
       declare_and_commit_without_work,
       declare_stores_owner_metadata,
       discharge_unknown_id,
       discharge_twice,
       declare_while_open,
       pipelined_declare,
       declare_global_id,
       control_message_decode_error,
       control_transfer_settled,
       control_transfer_with_state,
       second_control_link,
       control_link_credit,
       errors_detach_without_rejected_outcome,
       detach_control_link_rolls_back,
       end_session_rolls_back,
       close_connection_rolls_back,
       transaction_timeout,
       transfer_unknown_txn_id,
       commit_posting,
       rollback_posting,
       commit_posting_multiple_queues,
       commit_aborted_by_coordinator,
       commit_reply_lost_after_forget,
       commit_posting_settled,
       commit_without_waiting_for_dispositions,
       pipelined_declare_after_posting,
       second_pipelined_declare,
       commit_apply_timeout,
       rollback_apply_timeout,
       settlement_rejected_after_apply_timeout,
       detach_control_link_while_committing,
       rollback_only_after_control_link_detached,
       interleave_non_transactional_posting,
       rollback_then_commit,
       posting_unroutable,
       posting_to_classic_queue,
       posting_to_stream,
       posting_to_quorum_and_classic_queue,
       posting_to_quorum_queue_and_stream,
       posting_cc_to_stream,
       posting_cc_to_quorum_queue,
       posting_to_quorum_queue_with_extra_bcc,
       txn_info,
       posting_to_transient_classic_queue,
       posting_to_quorum_and_transient_classic_queue,
       transient_classic_queue_session_dies_before_commit,
       posting_transient_classic_queue_deleted,
       retirement_from_auto_delete_classic_queue_deleted,
       posting_transient_classic_queue_crashes,
       posting_purge_transient_classic_queue,
       quorum_queue_with_old_machine_version,
       posting_reject_publish,
       posting_max_operations,
       posting_queue_deleted,
       posting_cc_link_queue_deleted,
       posting_purge,
       posting_ttl_starts_at_commit,
       detach_sender_with_unconfirmed_posting,
       posting_to_unavailable_queue,
       posting_link_error,
       discharge_with_incomplete_delivery,
       discharge_with_aborted_delivery,
       end_session_with_pending_posting,
       commit_retirement,
       rollback_retirement,
       rollback_settled_retirement,
       rollback_settled_retirement_modified,
       rollback_settled_retirement_delivery_limit,
       default_outcome_in_attach_reply,
       detach_does_not_apply_default_outcome,
       retired_delivery_ignores_disposition,
       retirement_unknown_txn_id,
       retirement_from_classic_queue,
       commit_retirement_from_transient_classic_queue,
       rollback_retirement_from_transient_classic_queue,
       rollback_settled_retirement_from_transient_classic_queue,
       detach_consumer_with_pending_retirement_from_transient_classic_queue_rollback,
       detach_consumer_with_pending_retirement_from_transient_classic_queue_commit,
       retirement_from_transient_classic_queue_session_dies,
       retirement_not_checked_out_from_transient_classic_queue,
       transient_classic_queue_session_dies_after_commit_record,
       retirement_of_returned_message,
       transactional_acquisition,
       retirement_max_operations,
       commit_modified_retirement,
       commit_released_retirement_order,
       commit_rejected_retirement_dead_letters,
       move_message_between_queues,
       end_session_with_pending_retirement,
       session_crash_before_commit,
       session_crash_after_commit_record,
       detach_consumer_with_pending_retirement_commit,
       detach_consumer_with_pending_retirement_rollback,
       reuse_handle_of_consumer_with_pending_retirement,
       global_counters
      ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(amqp10_client),
    rabbit_ct_helpers:log_environment(),
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(_Group, Config) ->
    Suffix = rabbit_ct_helpers:testcase_absname(Config, "", "-"),
    Config1 = rabbit_ct_helpers:set_config(
                Config, [{rmq_nodes_count, 1},
                         {rmq_nodename_suffix, Suffix},
                         %% session_crash_after_commit_record/1 crashes a
                         %% session on purpose.
                         {ignored_crashes, ["simulated_crash", "txn_recovery_failed"]}]),
    Config2 = rabbit_ct_helpers:run_setup_steps(
                Config1,
                rabbit_ct_broker_helpers:setup_steps() ++
                rabbit_ct_client_helpers:setup_steps()),
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(
           Config2, rabbit_txn_log_mem),
    ok = rpc(Config2, 0, rabbit_txn_log_mem, start, []),
    [ok = rpc(Config2, Node, rabbit_txn_log_mem, register, [])
     || Node <- rabbit_ct_broker_helpers:get_node_configs(Config2, nodename)],
    Config2.

end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    %% The connections of a test case that failed are still open.
    ok = case ?config(tc_status, Config) of
             ok -> ok;
             _ -> rabbit_ct_broker_helpers:close_all_connections(Config, 0, "test case failed")
         end,
    %% A test case that failed might have left queues behind, which other
    %% test cases use by the same name.
    _ = rpc(Config, ?MODULE, delete_queues, []),
    %% Every test case must leave no transaction behind. A prepared branch
    %% left behind is rolled back, so that later test cases can use its xid.
    Result = try eventually(?_assertEqual(#{}, txn_log_records(Config)), 100, 50) of
                 _ -> Config
             catch _:_ ->
                       Records = txn_log_records(Config),
                       ok = clear_transactions(Config),
                       {fail, {transactions_left_behind, Records}}
             end,
    eventually(?_assertEqual([], rpc(Config, rabbit_amqp_session, list_local, [])), 100, 50),
    _ = rabbit_ct_helpers:testcase_finished(Config, Testcase),
    Result.

clear_transactions(Config) ->
    {Connection, _Session, Coordinator} = init_xa(Config),
    [ok = amqp10_client:xa_rollback(Coordinator, Xid)
     || Xid <- lists:append(recover_pages(Coordinator, undefined))],
    ok = close_connection_sync(Connection),
    %% A committed record stays until its queues apply the outcome, which
    %% a deleted queue never does.
    [ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId])
     || TxnId := _ <- txn_log_records(Config)],
    eventually(?_assertEqual(#{}, txn_log_records(Config)), 100, 50).

delete_queues() ->
    [rabbit_amqqueue:delete(Q, false, false, <<"test">>) || Q <- rabbit_amqqueue:list()].

%% -------------------------------------------------------------------
%% Test cases.
%% -------------------------------------------------------------------

attach_refused_without_coordinator(Config) ->
    ok = rpc(Config, rabbit_txn_log_mem, unregister, []),
    try
        {Connection, Session} = open_session(Config),
        {ok, Coordinator} = amqp10_client:attach_coordinator_link(Session, <<"coordinator">>),
        receive {amqp10_event, {link, Coordinator, {detached, Err}}} ->
                    ?assertMatch(#'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}, Err)
        after ?TIMEOUT -> ct:fail({missing_detach, ?LINE})
        end,
        ok = close_connection_sync(Connection)
    after
        ok = rpc(Config, rabbit_txn_log_mem, register, [])
    end.

declare_and_rollback(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    %% attach_coordinator_link_sync/2 consumed the events of the attach.
    receive {amqp10_event, {link, Coordinator, _}} = Unexpected ->
                ct:fail({unexpected, Unexpected})
    after 0 -> ok
    end,
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator, ?TIMEOUT),
    ?assert(is_binary(TxnId)),
    ?assert(byte_size(TxnId) =< 32),
    ?assertMatch(#{TxnId := #{status := open}}, txn_log_records(Config)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ok = close_connection_sync(Connection).

declare_and_commit_without_work(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, false),
    %% The session can run the next transaction.
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ?assertNotEqual(TxnId1, TxnId2),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ok = close_connection_sync(Connection).

declare_stores_owner_metadata(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch(#{TxnId := #{meta := #{vhost := <<"/">>,
                                        username := <<"guest">>,
                                        container_id := <<"my container">>}}},
                 txn_log_records(Config)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ok = close_connection_sync(Connection).

discharge_unknown_id(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:discharge_txn(Coordinator, <<"unknown">>, false)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:discharge_txn(Coordinator, <<"unknown">>, true)),
    %% The control link is still usable.
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ok = close_connection_sync(Connection).

discharge_twice(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, true)),
    ok = close_connection_sync(Connection).

%% We support only one transaction per session.
declare_while_open(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:declare_txn(Coordinator)),
    %% The open transaction is not affected.
    ?assertMatch(#{TxnId := #{status := open}}, txn_log_records(Config)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ok = close_connection_sync(Connection).

%% Like the JMS client, send the next declare straight after the discharge
%% without waiting for the outcome of the discharge.
pipelined_declare(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                               fail = false}),
    DeclareTag = send_control(Coordinator, #'v1_0.declare'{}),
    ?assertEqual(accepted, receive_control(DischargeTag)),
    {declared, TxnId2} = receive_control(DeclareTag),
    ?assertNotEqual(TxnId1, TxnId2),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ok = close_connection_sync(Connection).

declare_global_id(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    Tag = send_control(Coordinator, #'v1_0.declare'{global_id = {binary, <<"global">>}}),
    ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}},
                 receive_control(Tag)),
    ok = close_connection_sync(Connection).

control_message_decode_error(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    Msg = amqp10_msg:new(<<"tag">>, #'v1_0.amqp_value'{content = {utf8, <<"hello">>}}, false),
    ok = amqp10_client:send_msg(Coordinator, Msg),
    ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_DECODE_ERROR}},
                 receive_control(<<"tag">>)),
    %% A body with data sections instead of an amqp-value section.
    ok = amqp10_client:send_msg(Coordinator, amqp10_msg:new(<<"tag2">>, <<"data">>, false)),
    ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_DECODE_ERROR}},
                 receive_control(<<"tag2">>)),
    %% A declare with too many fields, and an unknown descriptor.
    Values = [{described, {ulong, 16#31}, {list, [null, null]}},
              {described, {ulong, 16#999999}, {list, []}}],
    [begin
         Tag = integer_to_binary(I),
         ok = amqp10_client:send_msg(
                Coordinator, amqp10_msg:new(Tag, #'v1_0.amqp_value'{content = Value}, false)),
         ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_DECODE_ERROR}},
                      receive_control(Tag))
     end || {I, Value} <- lists:enumerate(Values)],
    ok = close_connection_sync(Connection).

%% "This message MUST NOT be sent settled as the sender is REQUIRED to receive and
%% interpret the outcome of the declare from the receiver. If the coordinator
%% receives a transfer that has been settled by the sender, it SHOULD detach with
%% an amqp:illegal-state error." [4.2]
control_transfer_settled(Config) ->
    {Connection, Session} = open_session(Config),
    %% Link sender settle mode mixed allows us to send settled.
    {ok, Coordinator} = amqp10_client:attach_link(
                          Session, #{name => <<"coordinator">>,
                                     role => {sender, coordinator},
                                     snd_settle_mode => mixed,
                                     rcv_settle_mode => first}),
    ok = wait_for_credit(Coordinator),
    Value = #'v1_0.amqp_value'{content = amqp10_framing:encode(#'v1_0.declare'{})},
    ok = amqp10_client:send_msg(Coordinator, amqp10_msg:new(<<"tag">>, Value, true)),
    ok = wait_for_detach(Coordinator, ?V_1_0_AMQP_ERROR_ILLEGAL_STATE),
    ok = close_connection_sync(Connection).

%% "No transactional work is allowed on the control link." [4.1]
control_transfer_with_state(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    Value = #'v1_0.amqp_value'{content = amqp10_framing:encode(#'v1_0.declare'{})},
    Msg = amqp10_msg:set_txn_id(TxnId, amqp10_msg:new(<<"tag">>, Value, false)),
    ok = amqp10_client:send_msg(Coordinator, Msg),
    ok = wait_for_detach(Coordinator, ?V_1_0_AMQP_ERROR_ILLEGAL_STATE),
    %% Detaching the control link rolled back the transaction.
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ok = close_connection_sync(Connection).

second_control_link(Config) ->
    {Connection, Session, Coordinator1} = init_txn(Config),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link(Session, <<"coordinator 2">>),
    ok = wait_for_detach(Coordinator2, ?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator1),

    %% A second session can have its own control link and transaction.
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator3} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 3">>),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator3),
    ?assertNotEqual(TxnId1, TxnId2),
    %% A transaction ID is only valid on the session that declared it.
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:discharge_txn(Coordinator3, TxnId1, false)),
    ok = amqp10_client:discharge_txn(Coordinator3, TxnId2, false),
    ok = amqp10_client:discharge_txn(Coordinator1, TxnId1, false),
    ok = close_connection_sync(Connection).

%% The coordinator keeps granting credit on the control link.
control_link_credit(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    lists:foreach(fun(_) ->
                          {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
                          ok = amqp10_client:discharge_txn(Coordinator, TxnId, false)
                  end, lists:seq(1, 20)),
    ok = close_connection_sync(Connection).

%% "If the source does not support the rejected outcome, the transactional resource
%% MUST detach the link to the coordinator, with the detach performative carrying
%% the transaction-error." [4.3]
errors_detach_without_rejected_outcome(Config) ->
    {Connection, Session} = open_session(Config),
    {ok, Coordinator1} = amqp10_client:attach_coordinator_link_sync(
                           Session, <<"coordinator 1">>, [<<"amqp:accepted:list">>]),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator1),
    ?assertMatch({error, {detached, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:declare_txn(Coordinator1)),
    %% Detaching the control link rolled back the transaction.
    eventually(?_assertEqual(#{}, txn_log_records(Config))),

    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_sync(Session, <<"coordinator 2">>, []),
    ?assertMatch({error, {detached, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:discharge_txn(Coordinator2, TxnId, false)),
    ok = close_connection_sync(Connection).

%% "If the control link is closed while there exist non-discharged transactions
%% it created, then all such transactions are immediately rolled back" [4.1]
detach_control_link_rolls_back(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch(#{TxnId := _}, txn_log_records(Config)),
    ok = amqp10_client:detach_link(Coordinator),
    receive {amqp10_event, {link, Coordinator, {detached, normal}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_detach, ?LINE})
    end,
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ?assertEqual({error, link_not_found}, amqp10_client:discharge_txn(Coordinator, TxnId, true)),
    ok = close_connection_sync(Connection).

end_session_rolls_back(Config) ->
    {Connection, Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch(#{TxnId := _}, txn_log_records(Config)),
    ok = end_session_sync(Session),
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ok = close_connection_sync(Connection).

close_connection_rolls_back(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch(#{TxnId := _}, txn_log_records(Config)),
    ok = close_connection_sync(Connection),
    eventually(?_assertEqual(#{}, txn_log_records(Config))).

transaction_timeout(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_timeout, 1000]),
    try
        {Connection, _Session, Coordinator, SessionPid} = open_txn_session(Config),
        {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
        %% The coordinator deletes the record after the timeout.
        eventually(?_assertEqual(#{}, txn_log_records(Config)), 200, 50),
        %% The session's own timer fires too.
        Error = txn_timeout_error(1000),
        eventually(?_assert(contains(rpc(Config, sys, get_state, [SessionPid]), Error)), 100, 50),
        ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_TIMEOUT}}},
                     amqp10_client:discharge_txn(Coordinator, TxnId, false)),
        ok = close_connection_sync(Connection)
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_timeout])
    end.

transfer_unknown_txn_id(Config) ->
    {Connection, Session, Coordinator} = init_txn(Config),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"sender">>, rabbitmq_amqp_address:exchange(<<"amq.fanout">>)),
    ok = wait_for_credit(Sender),
    ok = send_txn(Sender, <<"unknown">>, <<"m1">>, false),
    ok = wait_for_detach(Sender, ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ok = close_connection_sync(Connection).

commit_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>, <<"m3">>]],
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Body))
     || Body <- [<<"m1">>, <<"m2">>, <<"m3">>]],
    %% The messages are not available before the commit.
    ?assertEqual(0, message_count(LinkPair, QName)),
    ?assertMatch(#{num_pending_txns := 1,
                   num_pending_txn_posts := 3}, qq_overview(Config, QName)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual(3, message_count(LinkPair, QName)),
    ?assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName)),
    ?assertEqual([<<"m1">>, <<"m2">>, <<"m3">>], consume(Session, QName, 3)),
    ok = cleanup(Connection, LinkPair, [QName]).

rollback_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>]],
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Body))
     || Body <- [<<"m1">>, <<"m2">>]],
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

commit_posting_multiple_queues(Config) ->
    QNames = [<<"q1">>, <<"q2">>, <<"q3">>],
    XName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, XName, #{type => <<"fanout">>}),
    [begin
         ok = declare_qq(LinkPair, QName),
         ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName, XName, <<>>, #{})
     end || QName <- QNames],
    Sender = attach_sender(Session, rabbitmq_amqp_address:exchange(XName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>]],
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Body))
     || Body <- [<<"m1">>, <<"m2">>]],
    [?assertEqual(0, message_count(LinkPair, QName)) || QName <- QNames],
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    [?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)) || QName <- QNames],
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = cleanup(Connection, LinkPair, QNames).

commit_aborted_by_coordinator(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 2">>),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    Tag = send_control(Coordinator2, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                       fail = false}),
    expect_unknown_outcome(Session2, Tag),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

commit_reply_lost_after_forget(Config) ->
    Q1 = <<"consumed">>,
    Q2 = <<"posted">>,
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [ok = declare_qq(LinkPair, Q) || Q <- [Q1, Q2]],
    ok = publish(Session, Q1, [<<"m0">>]),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 2">>),
    {Receiver, [D0]} = receive_deliveries(Session2, Q1, 1),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(Q2)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    TestPid = self(),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_txn_log_mem, [passthrough, no_link]]),
    try
        ok = rpc(Config, meck, expect,
                 [rabbit_txn_log_mem, commit,
                  fun(Id, Participants) ->
                          case meck:passthrough([Id, Participants]) of
                              ok ->
                                  TestPid ! {commit_record_written, self()},
                                  receive retry_commit -> {error, timeout}
                                  after 30_000 -> exit(missing_retry_commit)
                                  end;
                              Error -> Error
                          end
                  end]),
        Tag = send_control(Coordinator2, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                           fail = false}),
        Owner = receive {commit_record_written, Pid} -> Pid
                after ?TIMEOUT -> ct:fail(missing_commit_record)
                end,
        [begin
             {ok, ok, _} = rpc(Config, ra, process_command,
                               [qq_server_id(Config, Q),
                                rabbit_fifo:make_tx_discharge(TxnId, commit)])
         end || Q <- [Q1, Q2]],
        ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
        eventually(?_assertEqual(#{}, txn_log_records(Config))),
        Owner ! retry_commit,
        expect_unknown_outcome(Session2, Tag)
    after
        ok = rpc(Config, meck, unload, [rabbit_txn_log_mem])
    end,
    ?assertEqual(0, message_count(LinkPair, Q1)),
    ?assertEqual([<<"m1">>], consume(Session, Q2, 1)),
    ?assertEqual(0, message_count(LinkPair, Q2)),
    ok = cleanup(Connection, LinkPair, [Q1, Q2]).

%% "If the resource is unable to process the delivery it MUST NOT allow the
%% successful discharge of the associated transaction." [4.4.4.1]
commit_posting_settled(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"sender">>, rabbitmq_amqp_address:queue(QName), settled),
    ok = wait_for_credit(Sender),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId, Body, true) || Body <- [<<"m1">>, <<"m2">>]],
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    receive {amqp10_disposition, _} = Unexpected -> ct:fail({unexpected, Unexpected})
    after 10 -> ok
    end,
    ok = cleanup(Connection, LinkPair, [QName]).

%% The session waits on the client's behalf until the queues have
%% confirmed all transactional transfers.
commit_without_waiting_for_dispositions(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    Bodies = [integer_to_binary(N) || N <- lists:seq(1, 50)],
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- Bodies],
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    %% The provisional outcomes are sent before the discharge is accepted.
    [receive {amqp10_disposition, {{transactional_state, TxnId, accepted}, Body}} -> ok
     after 0 -> ct:fail({missing_disposition, Body})
     end || Body <- Bodies],
    ?assertEqual(Bodies, consume(Session, QName, length(Bodies))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The next declare is held until the participants have applied the commit.
pipelined_declare_after_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                               fail = false}),
    DeclareTag = send_control(Coordinator, #'v1_0.declare'{}),
    ?assertEqual(accepted, receive_control(DischargeTag)),
    {declared, TxnId2} = receive_control(DeclareTag),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Only one declare is held while the previous transaction finishes.
second_pipelined_declare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    %% The queue applies the commit only once it is resumed.
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                               fail = false}),
    DeclareTag1 = send_control(Coordinator, #'v1_0.declare'{}),
    DeclareTag2 = send_control(Coordinator, #'v1_0.declare'{}),
    ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}},
                 receive_control(DeclareTag2)),
    ok = rpc(Config, sys, resume, [RaName]),
    ?assertEqual(accepted, receive_control(DischargeTag)),
    {declared, TxnId2} = receive_control(DeclareTag1),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The session accepts the discharge once the apply timeout has passed,
%% because the commit is decided, but holds the next declare until every
%% participant has applied the commit.
commit_apply_timeout(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_apply_timeout, 500]),
    try
        QName = atom_to_binary(?FUNCTION_NAME),
        {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
        ok = declare_qq(LinkPair, QName),
        Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
        {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
        ok = send_txn(Sender, TxnId1, <<"m1">>, false),
        ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
        {RaName, _} = qq_server_id(Config, QName),
        ok = rpc(Config, sys, suspend, [RaName]),
        DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                                   fail = false}),
        DeclareTag = send_control(Coordinator, #'v1_0.declare'{}),
        ?assertEqual(accepted, receive_control(DischargeTag)),
        {declared, TxnId2} = receive_control(DeclareTag),
        ok = send_txn(Sender, TxnId2, <<"m2">>, false),
        ok = rpc(Config, sys, resume, [RaName]),
        ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
        ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
        ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_apply_timeout])
    end.

rollback_apply_timeout(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_apply_timeout, 500]),
    try
        QName = atom_to_binary(?FUNCTION_NAME),
        {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
        ok = declare_qq(LinkPair, QName),
        Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
        {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
        ok = send_txn(Sender, TxnId1, <<"m1">>, false),
        ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
        {RaName, _} = qq_server_id(Config, QName),
        ok = rpc(Config, sys, suspend, [RaName]),
        DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                                   fail = true}),
        DeclareTag = send_control(Coordinator, #'v1_0.declare'{}),
        ?assertEqual(accepted, receive_control(DischargeTag)),
        {declared, TxnId2} = receive_control(DeclareTag),
        ok = send_txn(Sender, TxnId2, <<"m2">>, false),
        ok = rpc(Config, sys, resume, [RaName]),
        ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
        ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
        ?assertEqual([<<"m2">>], consume(Session, QName, 1)),
        ?assertEqual(0, message_count(LinkPair, QName)),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_apply_timeout])
    end.

%% A discharged transaction finishes after its control link is detached, and
%% its outcome is not sent to a control link attached afterwards.
detach_control_link_while_committing(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    %% Errors detach this control link, because its source does not support
    %% the rejected outcome.
    {ok, Coordinator1} = amqp10_client:attach_coordinator_link_sync(
                           Session2, <<"coordinator 1">>, [<<"amqp:accepted:list">>]),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator1),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    DischargeTag = send_control(Coordinator1, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                                fail = false}),
    _ = send_control(Coordinator1, #'v1_0.declare'{}),
    _ = send_control(Coordinator1, #'v1_0.declare'{}),
    ok = wait_for_detach(Coordinator1, ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 2">>),
    DeclareTag = send_control(Coordinator2, #'v1_0.declare'{}),
    ok = rpc(Config, sys, resume, [RaName]),
    {declared, TxnId2} = receive_control(DeclareTag),
    receive {amqp10_disposition, {_, DischargeTag}} = Unexpected ->
                ct:fail({unexpected, Unexpected})
    after 0 -> ok
    end,
    ok = amqp10_client:discharge_txn(Coordinator2, TxnId2, true),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = end_session_sync(Session2),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A discharged transaction that becomes rollback-only after its control link
%% is detached is rolled back.
rollback_only_after_control_link_detached(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator1} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 1">>),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator1),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    ok = send_txn(Sender, TxnId1, <<"m2">>, false),
    DischargeTag = send_control(Coordinator1, #'v1_0.discharge'{txn_id = {binary, TxnId1},
                                                                fail = false}),
    ok = amqp_utils:detach_link_sync(Coordinator1),
    ok = amqp_utils:detach_link_sync(Sender),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_sync(Session2, <<"coordinator 2">>),
    DeclareTag = send_control(Coordinator2, #'v1_0.declare'{}),
    ok = rpc(Config, sys, resume, [RaName]),
    {declared, TxnId2} = receive_control(DeclareTag),
    receive {amqp10_disposition, {_, DischargeTag}} = Unexpected ->
                ct:fail({unexpected, Unexpected})
    after 0 -> ok
    end,
    ok = amqp10_client:discharge_txn(Coordinator2, TxnId2, true),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = end_session_sync(Session2),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Transactional and non-transactional enqueues of a session to the same
%% queue share the enqueue sequence.
interleave_non_transactional_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"n1">>, <<"n1">>, false)),
    ok = send_txn(Sender, TxnId, <<"t1">>, false),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"n2">>, <<"n2">>, false)),
    ok = send_txn(Sender, TxnId, <<"t2">>, false),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"n3">>, <<"n3">>, false)),
    ?assertEqual(accepted, receive_disposition(<<"n1">>)),
    ?assertEqual(accepted, receive_disposition(<<"n2">>)),
    ?assertEqual(accepted, receive_disposition(<<"n3">>)),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"t1">>)),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"t2">>)),
    ?assertEqual(3, message_count(LinkPair, QName)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    %% Committed messages are appended to the messages already in the queue.
    ?assertEqual([<<"n1">>, <<"n2">>, <<"n3">>, <<"t1">>, <<"t2">>], consume(Session, QName, 5)),
    ok = cleanup(Connection, LinkPair, [QName]).

rollback_then_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QName, 1)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% An unroutable transfer is released, which does not affect the transaction.
posting_unroutable(Config) ->
    XName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, XName, #{type => <<"fanout">>}),
    Sender = attach_sender(Session, rabbitmq_amqp_address:exchange(XName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, released}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = cleanup(Connection, LinkPair, []).

%% A classic queue that is neither exclusive nor auto-delete gets the message
%% straight away, and a rollback does not remove it.
%% A client that posts to the default exchange names the queue, so posting to
%% a queue that cannot participate is rejected.
posting_to_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName, #{arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertMatch({transactional_state, TxnId,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}}},
                 receive_disposition(<<"m1">>)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

posting_to_stream(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_stream(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertMatch({transactional_state, TxnId1,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}}},
                 receive_disposition(<<"m1">>)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId1, false)),
    {ok, AnonSender} = amqp10_client:attach_sender_link(Session, <<"anonymous sender">>, null),
    ok = wait_for_credit(AnonSender),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    Msg = amqp10_msg:set_properties(
            #{to => rabbitmq_amqp_address:queue(QName)},
            amqp10_msg:set_txn_id(TxnId2, amqp10_msg:new(<<"m2">>, <<"m2">>, false))),
    ok = amqp10_client:send_msg(AnonSender, Msg),
    ?assertMatch({transactional_state, TxnId2,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}}},
                 receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ok = publish(Session, QName, [<<"m3">>]),
    ?assertEqual([<<"m3">>], consume_stream(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Only the quorum queue participates, because the classic queue is neither
%% exclusive nor auto-delete: a rollback removes the message from the quorum
%% queue but not from the classic queue.
posting_to_quorum_and_classic_queue(Config) ->
    QQ = <<"qq">>,
    CQ = <<"cq">>,
    XName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, XName, #{type => <<"fanout">>}),
    ok = declare_qq(LinkPair, QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, CQ, #{arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    [ok = rabbitmq_amqp_client:bind_queue(LinkPair, Q, XName, <<>>, #{}) || Q <- [QQ, CQ]],
    Sender = attach_sender(Session, rabbitmq_amqp_address:exchange(XName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ?assertMatch(#{num_pending_txns := 1}, qq_overview(Config, QQ)),
    ?assertEqual(1, message_count(LinkPair, CQ)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QQ))),
    ?assertEqual(0, message_count(LinkPair, QQ)),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QQ, 1)),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, CQ, 2)),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = cleanup(Connection, LinkPair, [QQ, CQ]).

%% The client cannot know which queues an exchange routes to, so a stream
%% gets the message straight away.
posting_to_quorum_queue_and_stream(Config) ->
    QQ = <<"qq">>,
    SQ = <<"sq">>,
    XName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, XName, #{type => <<"fanout">>}),
    ok = declare_qq(LinkPair, QQ),
    ok = declare_stream(LinkPair, SQ),
    [ok = rabbitmq_amqp_client:bind_queue(LinkPair, Q, XName, <<>>, #{}) || Q <- [QQ, SQ]],
    Sender = attach_sender(Session, rabbitmq_amqp_address:exchange(XName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QQ, 1)),
    ?assertEqual([<<"m1">>, <<"m2">>], consume_stream(Session, SQ, 2)),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = cleanup(Connection, LinkPair, [QQ, SQ]).

posting_cc_to_stream(Config) ->
    QQ = <<"qq">>,
    SQ = <<"sq">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QQ),
    ok = declare_stream(LinkPair, SQ),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn_cc(Sender, TxnId, <<"m1">>, [SQ]),
    ?assertMatch({transactional_state, TxnId,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}}},
                 receive_disposition(<<"m1">>)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    ?assertEqual(0, message_count(LinkPair, QQ)),
    ok = publish(Session, SQ, [<<"m2">>]),
    ?assertEqual([<<"m2">>], consume_stream(Session, SQ, 1)),
    ok = cleanup(Connection, LinkPair, [QQ, SQ]).

posting_cc_to_quorum_queue(Config) ->
    QQ1 = <<"qq1">>,
    QQ2 = <<"qq2">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [ok = declare_qq(LinkPair, Q) || Q <- [QQ1, QQ2]],
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ1)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn_cc(Sender, TxnId1, <<"m1">>, [QQ2]),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn_cc(Sender, TxnId2, <<"m2">>, [QQ2]),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QQ1, 1)),
    ?assertEqual([<<"m2">>], consume(Session, QQ2, 1)),
    ok = cleanup(Connection, LinkPair, [QQ1, QQ2]).

%% Warm standby replication copies the messages of a queue to a stream with
%% the `extra_bcc` option, which gets a transactional post straight away.
posting_to_quorum_queue_with_extra_bcc(Config) ->
    QQ = <<"qq">>,
    SQ = <<"sq">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QQ),
    ok = declare_stream(LinkPair, SQ),
    ok = rpc(Config, ?MODULE, set_extra_bcc, [QQ, SQ]),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QQ, 1)),
    ?assertEqual([<<"m1">>, <<"m2">>], consume_stream(Session, SQ, 2)),
    ok = cleanup(Connection, LinkPair, [QQ, SQ]).

txn_info(Config) ->
    QQ = <<"qq">>,
    CQ = <<"cq">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QQ),
    ok = declare_transient_classic_queue(LinkPair, CQ),
    ok = publish(Session, QQ, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session, QQ, 1),
    QQSender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ)),
    {ok, CQSender} = amqp10_client:attach_sender_link(
                       Session, <<"cq sender">>, rabbitmq_amqp_address:queue(CQ)),
    ok = wait_for_credit(CQSender),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [?assertEqual({ok, #{held => false}}, queue_txn_info(Config, Q, TxnId)) || Q <- [QQ, CQ]],
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(QQSender, TxnId, <<"m1">>, false),
    ok = send_txn(QQSender, TxnId, <<"m2">>, false),
    ok = send_txn(CQSender, TxnId, <<"m3">>, false),
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Tag))
     || Tag <- [<<"m1">>, <<"m2">>, <<"m3">>]],
    eventually(?_assertMatch({ok, #{held := true, enqueues := 2, enqueue_bytes := QQBytes,
                                    settlements := 1}} when QQBytes > 0,
                             queue_txn_info(Config, QQ, TxnId))),
    ?assertMatch({ok, #{held := true, enqueues := 1, enqueue_bytes := CQBytes,
                        settlements := 0}} when CQBytes > 0,
                 queue_txn_info(Config, CQ, TxnId)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    eventually(?_assertEqual({ok, #{held => false}}, queue_txn_info(Config, QQ, TxnId))),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, CQ, TxnId)),
    ok = amqp_utils:detach_link_sync(Receiver),
    ok = cleanup(Connection, LinkPair, [QQ, CQ]).

queue_txn_info(Config, QName, TxnId) ->
    {ok, Q} = rpc(Config, rabbit_amqqueue, lookup, [rabbit_misc:r(<<"/">>, queue, QName)]),
    rpc(Config, rabbit_queue_type, txn_info, [Q, TxnId]).

set_extra_bcc(QName, BccName) ->
    Q = rabbit_amqqueue:update(
          rabbit_misc:r(<<"/">>, queue, QName),
          fun(Q0) ->
                  amqqueue:set_options(Q0, maps:put(extra_bcc, BccName,
                                                    amqqueue:get_options(Q0)))
          end),
    true = amqqueue:is_amqqueue(Q),
    ok.

%% A quorum queue ignores transactional commands until all its members run
%% the machine version that applies them, so it must not participate before.
quorum_queue_with_old_machine_version(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_fifo, [passthrough, no_link]]),
    try
        ok = rpc(Config, meck, expect, [rabbit_fifo, version, 0, 9]),
        ok = declare_qq(LinkPair, QName),
        ok = publish(Session, QName, [<<"m1">>]),
        {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
        Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
        {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
        ok = send_txn(Sender, TxnId, <<"m2">>, false),
        ?assertMatch({transactional_state, TxnId,
                      {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}}},
                     receive_disposition(<<"m2">>)),
        ok = amqp10_client_session:disposition(
               Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
        ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                     amqp10_client:discharge_txn(Coordinator, TxnId, false)),
        %% The rejected enqueue did not use a number of the enqueue sequence.
        ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"m3">>, <<"m3">>, false)),
        ?assertEqual(accepted, receive_disposition(<<"m3">>)),
        ok = amqp10_client_session:disposition(Receiver, D1, D1, true, accepted),
        ?assertEqual([<<"m3">>], consume(Session, QName, 1))
    after
        ok = rpc(Config, meck, unload, [rabbit_fifo])
    end,
    ok = cleanup(Connection, LinkPair, [QName]).

%% "If the resource can no longer apply the outcome that it originally indicated
%% would be the result of a successful discharge then it MUST NOT allow the
%% successful discharge of the associated transaction." [4.4.4.1]
%% Therefore, pending transactional enqueues count towards the queue length limit.
posting_reject_publish(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName, #{<<"x-max-length">> => {ulong, 1},
                                       <<"x-overflow">> => {utf8, <<"reject-publish">>}}),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>, <<"m3">>]],
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
    ?assertMatch({transactional_state, TxnId,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED}}},
                 receive_disposition(<<"m3">>)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

posting_max_operations(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_max_operations, 2]),
    try
        {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
        ok = declare_qq(LinkPair, QName),
        Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
        {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
        [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>, <<"m3">>]],
        ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
        ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
        ?assertMatch({transactional_state, TxnId,
                      {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_RESOURCE_LIMIT_EXCEEDED}}},
                     receive_disposition(<<"m3">>)),
        ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                     amqp10_client:discharge_txn(Coordinator, TxnId, false)),
        ?assertEqual(0, message_count(LinkPair, QName)),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_max_operations])
    end.

%% The work of a participant that is deleted before the commit goes with it,
%% and the transaction commits at the other participants.
posting_queue_deleted(Config) ->
    Deleted = atom_to_binary(?FUNCTION_NAME),
    QName = <<"other">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [ok = declare_qq(LinkPair, Q) || Q <- [Deleted, QName]],
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"sender">>, rabbitmq_amqp_address:exchange(<<"amq.fanout">>)),
    ok = wait_for_credit(Sender),
    [ok = rabbitmq_amqp_client:bind_queue(LinkPair, Q, <<"amq.fanout">>, <<>>, #{})
     || Q <- [Deleted, QName]],
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, Deleted),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The deletion of the link's queue rolls the transaction back while another
%% target queue has not confirmed the transfer.
posting_cc_link_queue_deleted(Config) ->
    QQ1 = <<"qq1">>,
    QQ2 = <<"qq2">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [ok = declare_qq(LinkPair, Q) || Q <- [QQ1, QQ2]],
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ1)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn_cc(Sender, TxnId1, <<"m1">>, [QQ2]),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, false),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    {RaName, _} = qq_server_id(Config, QQ2),
    ok = rpc(Config, sys, suspend, [RaName]),
    ok = send_txn_cc(Sender, TxnId2, <<"m2">>, [QQ2]),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QQ1),
    ok = wait_for_detach(Sender, ?V_1_0_AMQP_ERROR_RESOURCE_DELETED),
    ok = rpc(Config, sys, resume, [RaName]),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId2, false)),
    ?assertEqual([<<"m1">>], consume(Session, QQ2, 1)),
    ok = cleanup(Connection, LinkPair, [QQ2]).

%% A purge does not drop pending transactional enqueues.
posting_purge(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {ok, #{message_count := 0}} = rabbitmq_amqp_client:purge_queue(LinkPair, QName),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The message becomes available at commit, so its TTL starts then.
posting_ttl_starts_at_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    Ttl = 2000,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName, #{<<"x-message-ttl">> => {ulong, Ttl}}),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    timer:sleep(Ttl + 500),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% We can no longer send the provisional outcome once the link is detached
%% "before it can successfully discharge the transaction" [4.4.1].
detach_sender_with_unconfirmed_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    %% The queue cannot confirm while its Ra server is stopped.
    ServerId = qq_server_id(Config, QName),
    ok = rpc(Config, ra, stop_server, [quorum_queues, ServerId]),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    ok = amqp10_client:detach_link(Sender),
    receive {amqp10_event, {link, Sender, {detached, normal}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_detach, ?LINE})
    end,
    ok = rpc(Config, ra, restart_server, [quorum_queues, ServerId]),
    {error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                                     description = {utf8, Description}}}} =
        amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual(<<"link detached before all its transactional transfers were confirmed">>,
                 Description),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A queue without a leader cannot tell whether it applies transactional
%% commands.
posting_to_unavailable_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    ServerId = qq_server_id(Config, QName),
    ok = rpc(Config, ra, stop_server, [quorum_queues, ServerId]),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertMatch({transactional_state, TxnId,
                  {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED}}},
                 receive_disposition(<<"m1">>)),
    ok = rpc(Config, ra, restart_server, [quorum_queues, ServerId]),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A transaction does not commit without a transfer that failed.
posting_link_error(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    Msg = amqp10_msg:set_properties(
            #{user_id => <<"other user">>},
            amqp10_msg:set_txn_id(TxnId, amqp10_msg:new(<<"m2">>, <<"m2">>, false))),
    ok = amqp10_client:send_msg(Sender, Msg),
    ok = wait_for_detach(Sender, ?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% "It is an error for the controller to attempt to discharge a transaction
%% against which a partial delivery has been posted. If this happens, the
%% control link MUST be terminated with the transaction-rollback error." [4.4.1]
discharge_with_incomplete_delivery(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    Counters0 = txn_counters(Config),
    ok = send_txn_replace_last_frame(Sender, TxnId, fun(_) -> [] end),
    ?assertMatch({error, {detached, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    eventually(?_assertEqual(#{transactions_declared_total => 0,
                               transactions_committed_total => 0,
                               transactions_rolled_back_total => 0,
                               transactions_failed_total => 1},
                             diff_counters(txn_counters(Config), Counters0))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

discharge_with_aborted_delivery(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = send_txn_replace_last_frame(
           Sender, TxnId,
           fun(LastFrame) ->
                   <<_:6/binary, Channel:16, Body/binary>> = iolist_to_binary(LastFrame),
                   {Described, _} = amqp10_binary_parser:parse(Body),
                   #'v1_0.transfer'{handle = Handle} = amqp10_framing:decode(Described),
                   Abort = #'v1_0.transfer'{handle = Handle,
                                            settled = true,
                                            aborted = true},
                   [amqp10_binary_generator:build_frame(
                      Channel, amqp10_framing:encode_bin(Abort))]
           end),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Ending the session aborts the transaction at the participants.
end_session_with_pending_posting(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {Session2, Coordinator2} = begin_txn_session(Connection),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assertMatch(#{num_pending_txns := 1}, qq_overview(Config, QName)),
    ok = end_session_sync(Session2),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

commit_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>]),
    {Receiver, [D1, D2, D3]} = receive_deliveries(Session, QName, 3),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2,
                               num_checked_out := 3}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    %% We settle the retired deliveries once the commit has been applied.
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 0}, qq_overview(Config, QName)),
    ok = amqp10_client_session:disposition(Receiver, D3, D3, true, accepted),
    eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% "In the event of a controller-initiated rollback [...] the outcome will
%% not be applied, and the deliveries will still be "live" and will remain
%% acquired by the controller" [4.4.2]
rollback_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId1, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    eventually(?_assertMatch(#{num_pending_txns := 0,
                               num_checked_out := 2}, qq_overview(Config, QName))),
    %% The client settles the deliveries again, in a new transaction or not.
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId2, accepted}),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ok = amqp10_client_session:disposition(Receiver, D2, D2, true, accepted),
    eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% "If the controller requests a rollback or the discharge attempt be
%% unsuccessful, then the outcome is not applied. At this point the controller
%% can no longer influence the state of the delivery as it is settled, and the
%% resource MUST apply the default outcome." [4.4.4.2]
rollback_settled_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, true, {transactional_state, TxnId, accepted}),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    %% The default outcome is released, so the message is delivered again.
    ok = amqp10_client:flow_link_credit(Receiver, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver, 1),
    ?assertEqual(<<"m1">>, amqp10_msg:body_bin(Msg)),
    ?assertNotEqual(D1, amqp10_msg:delivery_id(Msg)),
    ok = amqp10_client:accept_msg(Receiver, Msg),
    eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Each link has its own default outcome.
rollback_settled_retirement_modified(Config) ->
    QName1 = <<(atom_to_binary(?FUNCTION_NAME))/binary, "-1">>,
    QName2 = <<(atom_to_binary(?FUNCTION_NAME))/binary, "-2">>,
    %% A map with more than 32 keys is not ordered.
    N = 50,
    Bodies = [integer_to_binary(I) || I <- lists:seq(1, N)],
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [begin
         ok = declare_qq(LinkPair, QName),
         ok = publish(Session, QName, Bodies)
     end || QName <- [QName1, QName2]],
    Receiver1 = attach_receiver(Session, <<"receiver 1">>, QName1, ?MODIFIED_FAILED),
    Receiver2 = attach_receiver(Session, <<"receiver 2">>, QName2, released),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    [begin
         ok = amqp10_client:flow_link_credit(Receiver, N, never),
         Ds = [amqp10_msg:delivery_id(Msg) || Msg <- amqp_utils:receive_messages(Receiver, N)],
         ok = amqp10_client_session:disposition(
                Receiver, hd(Ds), lists:last(Ds), true, {transactional_state, TxnId, accepted})
     end || Receiver <- [Receiver1, Receiver2]],
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    [begin
         ok = amqp10_client:flow_link_credit(Receiver, N, never),
         Msgs = amqp_utils:receive_messages(Receiver, N),
         ?assertEqual(Bodies, [amqp10_msg:body_bin(Msg) || Msg <- Msgs]),
         [?assertEqual(DeliveryCount, maps:get(delivery_count, amqp10_msg:headers(Msg), 0))
          || Msg <- Msgs],
         [ok = amqp10_client:accept_msg(Receiver, Msg) || Msg <- Msgs]
     end || {Receiver, DeliveryCount} <- [{Receiver1, 1}, {Receiver2, 0}]],
    [eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName)))
     || QName <- [QName1, QName2]],
    ok = cleanup(Connection, LinkPair, [QName1, QName2]).

rollback_settled_retirement_delivery_limit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName, #{<<"x-delivery-limit">> => {ulong, 2}}),
    ok = publish(Session, QName, [<<"m1">>]),
    Receiver = attach_receiver(Session, <<"receiver">>, QName, ?MODIFIED_FAILED),
    [begin
         ok = amqp10_client:flow_link_credit(Receiver, 1, never),
         [Msg] = amqp_utils:receive_messages(Receiver, 1),
         ?assertEqual(DeliveryCount, maps:get(delivery_count, amqp10_msg:headers(Msg), 0)),
         D = amqp10_msg:delivery_id(Msg),
         {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
         ok = amqp10_client_session:disposition(
                Receiver, D, D, true, {transactional_state, TxnId, accepted}),
         ok = amqp10_client:discharge_txn(Coordinator, TxnId, true)
     end || DeliveryCount <- [0, 1, 2]],
    eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% "the sending endpoint sets the filter actually in place" [3.5.3], and
%% likewise the default outcome.
default_outcome_in_attach_reply(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _, _, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    OpnConf = (connection_config(Config))#{container_id => <<"default outcome">>,
                                           notify_with_performative => true},
    {ok, Connection2} = amqp10_client:open_connection(OpnConf),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection2),
    Modified = #'v1_0.modified'{delivery_failed = true},
    Released = #'v1_0.released'{},
    [begin
         {ok, Receiver} = amqp10_client:attach_link(
                            Session2, receiver_args(<<"receiver">>, QName, Requested)),
         receive {amqp10_event, {link, Receiver, {attached, #'v1_0.attach'{source = Source}}}} ->
                     ?assertEqual(Expected, Source#'v1_0.source'.default_outcome)
         after ?TIMEOUT -> ct:fail({missing_attached, Requested})
         end,
         ok = amqp10_client:detach_link(Receiver),
         receive {amqp10_event, {link, Receiver, {detached, _}}} -> ok
         after ?TIMEOUT -> ct:fail({missing_detached, Requested})
         end
     end || {Requested, Expected} <- [{?MODIFIED_FAILED, Modified},
                                      {{modified, true, true, #{}}, Modified},
                                      {{modified, false, false, #{}}, Released},
                                      {released, Released},
                                      {accepted, Released},
                                      {rejected, Released},
                                      {undefined, Released}]],
    ok = amqp10_client:close_connection(Connection2),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The client might not have looked at the messages of a link that it detaches.
detach_does_not_apply_default_outcome(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    Receiver1 = attach_receiver(Session, <<"receiver 1">>, QName, ?MODIFIED_FAILED),
    ok = amqp10_client:flow_link_credit(Receiver1, 1, never),
    [_] = amqp_utils:receive_messages(Receiver1, 1),
    ok = amqp_utils:detach_link_sync(Receiver1),
    Receiver2 = attach_receiver(Session, <<"receiver 2">>, QName, ?MODIFIED_FAILED),
    ok = amqp10_client:flow_link_credit(Receiver2, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver2, 1),
    ?assertEqual(0, maps:get(delivery_count, amqp10_msg:headers(Msg), 0)),
    ok = amqp10_client:accept_msg(Receiver2, Msg),
    eventually(?_assertMatch(#{num_messages := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A disposition for a retired delivery is ignored until the outcome is decided.
retired_delivery_ignores_disposition(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ok = amqp10_client_session:disposition(Receiver, D1, D1, true, released),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    %% The transactional outcome was applied, not released.
    ?assertMatch(#{num_messages := 0}, qq_overview(Config, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A disposition can cover deliveries on several links, so the session ends.
retirement_unknown_txn_id(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Session2, Coordinator2} = begin_txn_session(Connection),
    {Receiver, [D1]} = receive_deliveries(Session2, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, <<"unknown">>, accepted}),
    receive {amqp10_event,
             {session, Session2,
              {ended, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}}} -> ok
    after ?TIMEOUT -> flush(missing_ended),
                      ct:fail({missing_event, ?LINE})
    end,
    %% Ending the session rolled back the transaction.
    eventually(?_assertNot(maps:is_key(TxnId, txn_log_records(Config)))),
    ok = cleanup(Connection, LinkPair, [QName]).

retirement_from_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName, #{arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    %% The delivery is still acquired by the client.
    ok = amqp10_client_session:disposition(Receiver, D1, D1, true, accepted),
    eventually(?_assertEqual(0, message_count(LinkPair, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A classic queue that is exclusive or auto-delete holds the message until
%% the transaction is discharged.
posting_to_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ?assert(classic_txn_pending(Config, QName, TxnId1)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    ?assertNot(classic_txn_pending(Config, QName, TxnId1)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    [ok = send_txn(Sender, TxnId2, Body, false) || Body <- [<<"m2">>, <<"m3">>]],
    [?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(Body))
     || Body <- [<<"m2">>, <<"m3">>]],
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual(2, message_count(LinkPair, QName)),
    ?assertNot(classic_txn_pending(Config, QName, TxnId2)),
    ?assertEqual([<<"m2">>, <<"m3">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

posting_to_quorum_and_transient_classic_queue(Config) ->
    QQ = <<"qq">>,
    CQ = <<"cq">>,
    XName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, XName, #{type => <<"fanout">>}),
    ok = declare_qq(LinkPair, QQ),
    ok = declare_transient_classic_queue(LinkPair, CQ),
    [ok = rabbitmq_amqp_client:bind_queue(LinkPair, Q, XName, <<>>, #{}) || Q <- [QQ, CQ]],
    Sender = attach_sender(Session, rabbitmq_amqp_address:exchange(XName)),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId1, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
    ?assertEqual([0, 0], [message_count(LinkPair, Q) || Q <- [QQ, CQ]]),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ?assertEqual([0, 0], [message_count(LinkPair, Q) || Q <- [QQ, CQ]]),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual([<<"m2">>], consume(Session, QQ, 1)),
    ?assertEqual([<<"m2">>], consume(Session, CQ, 1)),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = cleanup(Connection, LinkPair, [QQ, CQ]).

%% The queue resolves the transaction of a session that went down with the
%% coordinator, which has not committed it.
transient_classic_queue_session_dies_before_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    {Connection2, Session2, Coordinator2, SessionPid} = open_txn_session(Config),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assert(classic_txn_pending(Config, QName, TxnId)),
    true = rpc(Config, erlang, exit, [SessionPid, kill]),
    eventually(?_assertNot(classic_txn_pending(Config, QName, TxnId)), 100, 150),
    ?assertEqual(0, message_count(LinkPair, QName)),
    _ = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [QName]).

posting_transient_classic_queue_deleted(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ok = cleanup(Connection, LinkPair, []).

%% The classic queue of a non-durable JMS subscriber is deleted when the
%% subscriber detaches, which does not fail the transaction.
retirement_from_auto_delete_classic_queue_deleted(Config) ->
    CQ = atom_to_binary(?FUNCTION_NAME),
    QQ = <<"qq">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, CQ,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, CQ, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session, CQ, 1),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    eventually(?_assert(classic_txn_pending(Config, CQ, TxnId))),
    ok = amqp_utils:detach_link_sync(Receiver),
    eventually(?_assertEqual({error, not_found},
                             rpc(Config, rabbit_amqqueue, lookup,
                                 [rabbit_misc:r(<<"/">>, queue, CQ)]))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QQ, 1)),
    ok = cleanup(Connection, LinkPair, [QQ]).

%% A queue that rejects a settlement after its transaction has finished does
%% not roll back the next transaction.
settlement_rejected_after_apply_timeout(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_apply_timeout, 500]),
    try
        QName = atom_to_binary(?FUNCTION_NAME),
        {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
        ok = declare_transient_classic_queue(LinkPair, QName),
        ok = publish(Session, QName, [<<"m1">>]),
        {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
        QPid = classic_queue_pid(Config, QName),
        {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
        ok = rpc(Config, sys, suspend, [QPid]),
        ok = amqp10_client_session:disposition(
               Receiver, D1, D1, false, {transactional_state, TxnId1, accepted}),
        ok = amqp10_client:discharge_txn(Coordinator, TxnId1, true),
        %% The queue applies this settlement first, as `complete' casts have a
        %% higher priority.
        ok = amqp10_client_session:disposition(Receiver, D1, D1, true, accepted),
        {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
        ok = rpc(Config, sys, resume, [QPid]),
        Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
        ok = send_txn(Sender, TxnId2, <<"m2">>, false),
        ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
        ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_apply_timeout])
    end.

%% A transactional settlement can reach the queue after its delivery has gone,
%% for example through the delegate of another node.
retirement_not_checked_out_from_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    QPid = classic_queue_pid(Config, QName),
    ?assertMatch({txn_rejected, _, not_checked_out, [correlation]},
                 rpc(Config, ?MODULE, txn_settle_on_broker, [QPid])),
    ?assertNot(classic_txn_pending(Config, QName, <<"txn">>)),
    ok = cleanup(Connection, LinkPair, [QName]).

txn_settle_on_broker(QPid) ->
    gen_server2:cast(QPid, {txn_settle, <<"txn">>, correlation, complete, <<"ctag">>, [1], self()}),
    receive {'$gen_cast', {queue_event, _QName, Event}} -> Event
    after 5000 -> timeout
    end.

%% The queue loses the work that it holds when its process crashes.
posting_transient_classic_queue_crashes(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    QPid = classic_queue_pid(Config, QName),
    true = rpc(Config, erlang, exit, [QPid, kill]),
    eventually(?_assertNotEqual(QPid, classic_queue_pid(Config, QName))),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator, TxnId, false)),
    %% The session does not wait for the queue to apply the abort.
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A purge does not drop the messages that the queue holds for a transaction.
posting_purge_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {ok, #{message_count := 0}} = rabbitmq_amqp_client:purge_queue(LinkPair, QName),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

commit_retirement_from_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>]),
    {Receiver, [D1, D2, _D3]} = receive_deliveries(Session, QName, 3),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    %% The unsettled delivery is returned and the committed ones are not.
    ok = amqp_utils:detach_link_sync(Receiver),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m3">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

rollback_retirement_from_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    %% The deliveries are still acquired by the client.
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = amqp10_client_session:disposition(Receiver, D1, D2, true, released),
    eventually(?_assertEqual(2, message_count(LinkPair, QName))),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

rollback_settled_retirement_from_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    Receiver = attach_receiver(Session, <<"receiver">>, QName, ?MODIFIED_FAILED),
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    [D1, D2] = [amqp10_msg:delivery_id(Msg) || Msg <- amqp_utils:receive_messages(Receiver, 2)],
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, true, {transactional_state, TxnId, accepted}),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    Msgs = amqp_utils:receive_messages(Receiver, 2),
    ?assertEqual([<<"m1">>, <<"m2">>], [amqp10_msg:body_bin(Msg) || Msg <- Msgs]),
    [?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Msg)) || Msg <- Msgs],
    [ok = amqp10_client:accept_msg(Receiver, Msg) || Msg <- Msgs],
    eventually(?_assertEqual(0, message_count(LinkPair, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The queue returns the messages of a consumer that has been detached when
%% the transaction rolls back, because the session no longer tracks them.
detach_consumer_with_pending_retirement_from_transient_classic_queue_rollback(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp_utils:detach_link_sync(Receiver),
    %% The message with a pending settlement is not returned.
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

detach_consumer_with_pending_retirement_from_transient_classic_queue_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp_utils:detach_link_sync(Receiver),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = publish(Session, QName, [<<"m2">>]),
    ?assertEqual([<<"m2">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The queue returns the messages that the session retired in an open
%% transaction when the session goes down, and the coordinator has not
%% committed the transaction.
retirement_from_transient_classic_queue_session_dies(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m1">>]),
    %% This consumer keeps the auto-delete queue alive.
    {ok, _Keeper} = amqp10_client:attach_receiver_link(
                      Session, <<"keeper">>, rabbitmq_amqp_address:queue(QName), unsettled),
    {Connection2, Session2, Coordinator2, SessionPid} = open_txn_session(Config),
    {Receiver2, [D1]} = receive_deliveries(Session2, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = amqp10_client_session:disposition(
           Receiver2, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    true = rpc(Config, erlang, exit, [SessionPid, kill]),
    eventually(?_assertNot(classic_txn_pending(Config, QName, TxnId)), 100, 150),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    _ = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The queues resolve the transaction with the coordinator,
%% which has committed it.
transient_classic_queue_session_dies_after_commit_record(Config) ->
    Q1 = <<"q1">>,
    Q2 = <<"q2">>,
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    [{ok, _} = rabbitmq_amqp_client:declare_queue(
                 LinkPair, Q,
                 #{auto_delete => true,
                   arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}})
     || Q <- [Q1, Q2]],
    ok = publish(Session, Q1, [<<"m1">>]),
    %% This consumer keeps the auto-delete queue alive.
    {ok, _Keeper} = amqp10_client:attach_receiver_link(
                      Session, <<"keeper">>, rabbitmq_amqp_address:queue(Q1), unsettled),
    {Connection2, Session2, Coordinator2, _SessionPid} = open_txn_session(Config),
    {Receiver, [D1]} = receive_deliveries(Session2, Q1, 1),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(Q2)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
    eventually(?_assert(classic_txn_pending(Config, Q1, TxnId))),
    %% The session crashes after it has written the commit record.
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_queue_type, [passthrough, no_link]]),
    try
        ok = rpc(Config, meck, expect,
                 [rabbit_queue_type, discharge_txn,
                  fun(_QName, _TxnId, commit, _QStates) ->
                          exit(simulated_crash);
                     (QName, Id, Outcome, QStates) ->
                          meck:passthrough([QName, Id, Outcome, QStates])
                  end]),
        _ = send_control(Coordinator2, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                         fail = false}),
        [eventually(?_assertNot(classic_txn_pending(Config, Q, TxnId)), 100, 150)
         || Q <- [Q1, Q2]],
        eventually(?_assertEqual(1, message_count(LinkPair, Q2)))
    after
        ok = rpc(Config, meck, unload, [rabbit_queue_type])
    end,
    %% The retired delivery was acknowledged and not returned.
    _ = close_connection_sync(Connection2),
    ?assertEqual(0, message_count(LinkPair, Q1)),
    eventually(?_assertMatch(#{TxnId := #{status := committed}}, txn_log_records(Config))),
    ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
    ok = cleanup(Connection, LinkPair, [Q1, Q2]).

%% A prepared branch of a classic queue that is held in memory does not
%% survive a restart of the node, but it does survive the session.
xa_prepare_commit_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>]],
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Body))
     || Body <- [<<"m1">>, <<"m2">>]],
    ?assertEqual(ok, amqp10_client:xa_prepare(Coordinator, TxnId)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ?assert(classic_txn_pending(Config, QName, TxnId)),
    ?assertMatch(#{TxnId := #{status := prepared}}, txn_log_records(Config)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    ?assertEqual(2, message_count(LinkPair, QName)),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_prepared_branch_keeps_classic_queue_from_expiring(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{exclusive => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>},
                                 <<"x-expires">> => {ulong, 1000}}}),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assertEqual(ok, amqp10_client:xa_prepare(Coordinator, TxnId)),
    timer:sleep(2500),
    ?assert(classic_txn_pending(Config, QName, TxnId)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    eventually(?_assertEqual({error, not_found},
                             rpc(Config, rabbit_amqqueue, lookup,
                                 [rabbit_misc:r(<<"/">>, queue, QName)]))),
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    close_connection_sync(Connection).

xa_prepare_rollback_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assertEqual(ok, amqp10_client:xa_prepare(Coordinator, TxnId)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_retirement_commit_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>]),
    {Receiver, [D1, D2, _D3]} = receive_deliveries(Session, QName, 3),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    %% The session settles the deliveries when the branch is prepared.
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    %% Only the delivery that was not retired is returned.
    ok = amqp_utils:detach_link_sync(Receiver),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m3">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The deliveries of a prepared branch that rolls back are not held by the
%% client: the queue returns them.
xa_retirement_rollback_transient_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_transient_classic_queue(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    %% Both messages are delivered again.
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    Redelivered = amqp_utils:receive_messages(Receiver, 2),
    ?assertEqual([<<"m1">>, <<"m2">>],
                 lists:sort([amqp10_msg:body_bin(M) || M <- Redelivered])),
    [?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(M)) || M <- Redelivered],
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A durable auto-delete queue, as a shared non-durable JMS subscription, keeps
%% a prepared branch on disk.
xa_commit_classic_queue_after_queue_crash(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId} =
        prepare_branch_and_crash_classic_queue(Config, QName),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId)),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_commit_classic_queue_after_purge_and_queue_crash(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    Purge = fun(LinkPair) ->
                    {ok, #{message_count := 0}} = rabbitmq_amqp_client:purge_queue(LinkPair, QName),
                    ok
            end,
    {Connection, Session, Coordinator, LinkPair, Xid, _TxnId} =
        prepare_branch_and_crash_classic_queue(Config, QName, Purge),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_rollback_classic_queue_after_queue_crash(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId} =
        prepare_branch_and_crash_classic_queue(Config, QName),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId)),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, rabbitmq_amqp_address:queue(QName), settled),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver, 1),
    ?assertEqual(<<"m0">>, amqp10_msg:body_bin(Msg)),
    ?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Msg)),
    ok = amqp_utils:detach_link_sync(Receiver),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The messages that a rollback returns to the queue survive a crash right
%% after it.
xa_rollback_classic_queue_then_queue_crash(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId} =
        prepare_classic_queue_branch(Config, QName),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId)),
    Pid = classic_queue_pid(Config, QName),
    true = rpc(Config, erlang, exit, [Pid, kill]),
    eventually(?_assertNotEqual(Pid, classic_queue_pid(Config, QName))),
    ?assertEqual(1, message_count(LinkPair, QName)),
    ?assertEqual([<<"m0">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_commit_classic_queue_after_unreadable_txn_file(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, xa_prepared_resolve_interval, 100]),
    try
        QName = atom_to_binary(?FUNCTION_NAME),
        QRes = rabbit_misc:r(<<"/">>, queue, QName),
        Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
        {Connection, Session, Coordinator, LinkPair, Xid, TxnId} =
            prepare_classic_queue_branch(Config, QName),
        File = rpc(Config, ?MODULE, classic_queue_txn_file, [QName]),
        {ok, Bin} = rpc(Config, file, read_file, [File]),
        ok = rpc(Config, file, write_file, [File, <<"garbage">>]),
        true = rpc(Config, erlang, exit, [classic_queue_pid(Config, QName), kill]),
        eventually(?_assertEqual(crashed, rpc(Config, rabbit_amqqueue, pid_or_crashed, [Node, QRes]))),
        ?assertEqual({ok, <<"garbage">>}, rpc(Config, file, read_file, [File])),
        ok = amqp10_client:xa_commit(Coordinator, Xid),
        ?assertMatch(#{TxnId := #{status := committed}}, txn_log_records(Config)),
        ok = rpc(Config, file, write_file, [File, Bin]),
        ok = rpc(Config, ?MODULE, restart_classic_queues, []),
        eventually(?_assertEqual(1, message_count(LinkPair, QName)), 200, 25),
        ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId)),
        ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
        ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, xa_prepared_resolve_interval])
    end.

%% A restart does not reload a completed branch whose removal from the file
%% failed at first.
xa_commit_classic_queue_retries_txn_file_update(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair, Xid1, TxnId1} =
        prepare_classic_queue_branch(Config, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid2 = {1, <<"gtrid2">>, QName},
    {ok, TxnId2} = amqp10_client:xa_declare_txn(Coordinator, Xid2),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId2),
    File = rpc(Config, ?MODULE, classic_queue_txn_file, [QName]),
    {ok, Bin} = rpc(Config, file, read_file, [File]),
    %% A directory in place of the temporary file makes the update fail.
    Tmp = File ++ ".tmp",
    ok = rpc(Config, file, make_dir, [Tmp]),
    try
        ok = amqp10_client:xa_commit(Coordinator, Xid1),
        eventually(?_assertEqual(1, message_count(LinkPair, QName))),
        ?assertEqual({ok, Bin}, rpc(Config, file, read_file, [File]))
    after
        ok = rpc(Config, file, del_dir, [Tmp])
    end,
    eventually(?_assertNotEqual({ok, Bin}, rpc(Config, file, read_file, [File])), 200, 25),
    ok = rpc(Config, ?MODULE, restart_classic_queues, []),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId1)),
    ?assertMatch({ok, #{held := true}}, queue_txn_info(Config, QName, TxnId2)),
    ok = amqp10_client:xa_commit(Coordinator, Xid2),
    eventually(?_assertEqual(2, message_count(LinkPair, QName))),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_delete_crashed_classic_queue_deletes_txn_file(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    QRes = rabbit_misc:r(<<"/">>, queue, QName),
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    {Connection, _Session, Coordinator, LinkPair, Xid, _TxnId} =
        prepare_classic_queue_branch(Config, QName),
    File = rpc(Config, ?MODULE, classic_queue_txn_file, [QName]),
    ok = rpc(Config, file, write_file, [File, <<"garbage">>]),
    true = rpc(Config, erlang, exit, [classic_queue_pid(Config, QName), kill]),
    eventually(?_assertEqual(crashed, rpc(Config, rabbit_amqqueue, pid_or_crashed, [Node, QRes]))),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ?assertNot(rpc(Config, filelib, is_file, [File])),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    ok = cleanup(Connection, LinkPair, []).

xa_recovery_deletes_unknown_txn_files(Config) ->
    File = rpc(Config, ?MODULE, classic_queue_txn_file, [atom_to_binary(?FUNCTION_NAME)]),
    ok = rpc(Config, filelib, ensure_dir, [File]),
    ok = rpc(Config, file, write_file, [File, term_to_binary({1, []})]),
    ok = rpc(Config, ?MODULE, restart_classic_queues, []),
    ?assertNot(rpc(Config, filelib, is_file, [File])).

%% The queue applies the outcomes of the deliveries that it took out of the
%% backing queue at prepare.
xa_commit_rejected_and_released_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    DLQ = <<"dlq">>,
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, DLQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>},
                                 <<"x-dead-letter-exchange">> => {utf8, <<>>},
                                 <<"x-dead-letter-routing-key">> => {utf8, DLQ}}}),
    ok = publish(Session, QName, [<<"m0">>, <<"m1">>]),
    {Receiver, [D0, D1]} = receive_deliveries(Session, QName, 2),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, rejected}),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, released}),
    eventually(?_assertMatch({ok, #{settlements := 2}}, queue_txn_info(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    eventually(?_assertEqual(1, message_count(LinkPair, DLQ))),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    ?assertEqual([<<"m0">>], consume(Session, DLQ, 1)),
    ok = amqp_utils:detach_link_sync(Receiver),
    ok = cleanup(Connection, LinkPair, [QName, DLQ]).

%% The session has not voted yet, so it rolls the branch back.
xa_prepare_fails_when_classic_queue_cannot_write(Config) ->
    TxnsDir = rpc(Config, ?MODULE, block_txns_dir, []),
    try
        {Connection, _Session, Coordinator, LinkPair, CQ, QQ, TxnId} = xa_post_to_cq_and_qq(Config),
        ?assertMatch({error, {rejected, #'v1_0.error'{
                                           condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                     amqp10_client:xa_prepare(Coordinator, TxnId)),
        xa_assert_rolled_back(Config, LinkPair, CQ, QQ, TxnId),
        ok = cleanup(Connection, LinkPair, [CQ, QQ])
    after
        ok = rpc(Config, file, delete, [TxnsDir])
    end.

%% The session returns the retired delivery, so the queue does not return it
%% as well.
xa_prepare_retirement_fails_when_classic_queue_cannot_write(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    TxnsDir = rpc(Config, ?MODULE, block_txns_dir, []),
    try
        {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
        {ok, _} = rabbitmq_amqp_client:declare_queue(
                    LinkPair, QName,
                    #{auto_delete => true,
                      arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
        ok = publish(Session, QName, [<<"m0">>]),
        {Receiver, [D0]} = receive_deliveries(Session, QName, 1),
        {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, {1, <<"gtrid">>, QName}),
        ok = amqp10_client_session:disposition(
               Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
        eventually(?_assertMatch({ok, #{settlements := 1}}, queue_txn_info(Config, QName, TxnId))),
        ok = amqp10_client:flow_link_credit(Receiver, 2, never),
        ?assertMatch({error, {rejected, #'v1_0.error'{
                                           condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                     amqp10_client:xa_prepare(Coordinator, TxnId)),
        [Msg] = amqp_utils:receive_messages(Receiver, 1),
        ?assertEqual(<<"m0">>, amqp10_msg:body_bin(Msg)),
        receive {amqp10_msg, Receiver, _} -> ct:fail(delivered_twice)
        after 500 -> ok
        end,
        ok = amqp_utils:detach_link_sync(Receiver),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, file, delete, [TxnsDir])
    end.

xa_prepare_fails_when_classic_queue_goes_down(Config) ->
    {Connection, _Session, Coordinator, LinkPair, CQ, QQ, TxnId} = xa_post_to_cq_and_qq(Config),
    Pid = classic_queue_pid(Config, CQ),
    ok = rpc(Config, sys, suspend, [Pid]),
    Killer = spawn_link(fun() ->
                                eventually(?_assert(classic_queue_preparing(Config, Pid, TxnId)), 20, 250),
                                true = rpc(Config, erlang, exit, [Pid, kill])
                        end),
    ?assertMatch({error, {rejected, #'v1_0.error'{
                                       condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:xa_prepare(Coordinator, TxnId)),
    unlink(Killer),
    eventually(?_assertNotEqual(Pid, classic_queue_pid(Config, CQ))),
    xa_assert_rolled_back(Config, LinkPair, CQ, QQ, TxnId),
    ok = cleanup(Connection, LinkPair, [CQ, QQ]).

xa_prepare_record_not_written(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, xa_prepared_resolve_interval, 100]),
    try
        xa_prepare_reply_lost(Config, open)
    after
        ok = rpc(Config, application, unset_env, [rabbit, xa_prepared_resolve_interval])
    end.

xa_prepare_record_unavailable(Config) ->
    xa_prepare_reply_lost(Config, prepared).

xa_prepare_reply_lost_after_commit(Config) ->
    xa_prepare_reply_lost(Config, committed).

xa_prepare_reply_lost_after_forget(Config) ->
    xa_prepare_reply_lost(Config, forgotten).

xa_prepare_reply_lost(Config, Status) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator2, Xid),
    ok = publish(Session, QName, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session2, QName, 1),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_txn_log_mem, [passthrough, no_link]]),
    try
        ok = rpc(Config, meck, expect,
                 [rabbit_txn_log_mem, prepare,
                  fun(Id, Participants) ->
                          Result = case Status of
                                       open -> {error, timeout};
                                       _ -> meck:passthrough([Id, Participants])
                                   end,
                          case Result of
                              ok ->
                                  case Status of
                                      committed ->
                                          {ok, Id, _} = rabbit_txn_log_mem:xa_commit(
                                                          {<<"/">>, <<"guest">>}, Xid);
                                      forgotten ->
                                          {ok, Id, _} = rabbit_txn_log_mem:xa_commit(
                                                          {<<"/">>, <<"guest">>}, Xid),
                                          [begin
                                               {ok, Q} = rabbit_amqqueue:lookup(Participant),
                                               {ok, ok, _} = ra:process_command(
                                                              amqqueue:get_pid(Q),
                                                              rabbit_fifo:make_tx_discharge(Id, commit))
                                           end || Participant <- Participants],
                                          ok = rabbit_txn_log_mem:forget(Id),
                                          #{} = rabbit_txn_log_mem:records();
                                      prepared -> ok
                                  end,
                                  {error, timeout};
                              _ -> Result
                          end
                  end]),
        Tag = send_control(Coordinator2, {described, {symbol, <<"rabbitmq:xa-prepare">>},
                                          {list, [{binary, TxnId}]}}),
        expect_unknown_outcome(Session2, Tag)
    after
        ok = rpc(Config, meck, unload, [rabbit_txn_log_mem])
    end,
    Expected = case Status of
                   open ->
                       eventually(?_assertEqual(#{}, txn_log_records(Config))),
                       eventually(?_assertEqual({ok, #{held => false}},
                                                queue_txn_info(Config, QName, TxnId)), 100, 100),
                       <<"m0">>;
                   forgotten ->
                       <<"m1">>;
                   _ ->
                       ok = amqp10_client:xa_commit(Coordinator, Xid),
                       <<"m1">>
               end,
    ?assertEqual([Expected], consume(Session, QName, 1)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_recover_waits_for_queue_prepare(Config) ->
    ok = rpc(Config, application, set_env, [rabbit, xa_prepared_resolve_interval, 100]),
    try
        recover_waits_for_queue_prepare(Config)
    after
        ok = rpc(Config, application, unset_env, [rabbit, xa_prepared_resolve_interval])
    end.

recover_waits_for_queue_prepare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session, QName, 1),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch({ok, #{settlements := 1}}, queue_txn_info(Config, QName, TxnId))),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    {ok, LinkPair2} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session2, <<"link pair 2">>),
    {ok, Receiver2} = amqp10_client:attach_receiver_link(
                        Session2, <<"keeper">>, rabbitmq_amqp_address:queue(QName), unsettled),
    receive {amqp10_event, {link, Receiver2, attached}} -> ok
    after ?TIMEOUT -> ct:fail(missing_attach)
    end,
    Pid = classic_queue_pid(Config, QName),
    ok = rpc(Config, sys, suspend, [Pid]),
    Tag = send_control(Coordinator, {described, {symbol, <<"rabbitmq:xa-prepare">>},
                                     {list, [{binary, TxnId}]}}),
    try
        eventually(?_assert(classic_queue_preparing(Config, Pid, TxnId))),
        ?assertMatch(#{TxnId := #{status := open}}, txn_log_records(Config)),
        ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator2, undefined)),
        ok = amqp10_client:xa_rollback(Coordinator2, Xid)
    after
        ok = rpc(Config, sys, resume, [Pid])
    end,
    expect_unknown_outcome(Session, Tag),
    ok = amqp10_client:flow_link_credit(Receiver2, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver2, 1),
    ?assertEqual(<<"m0">>, amqp10_msg:body_bin(Msg)),
    ?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Msg)),
    ok = cleanup(Connection, LinkPair2, [QName]).

classic_queue_preparing(Config, Pid, TxnId) ->
    {messages, Messages} = rpc(Config, erlang, process_info, [Pid, messages]),
    lists:any(fun({'$gen_cast', {txn_prepare, Id, _}}) -> Id =:= TxnId;
                 (_) -> false
              end, Messages).

xa_prepare_timeout(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, QName},
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_queue_type, [passthrough, no_link]]),
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_timeout, 1000]),
    try
        ok = rpc(Config, meck, expect,
                 [rabbit_queue_type, prepare_txn,
                  fun(_, _, QS) -> {ok, QS, []} end]),
        {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator2, Xid),
        ok = send_txn(Sender, TxnId, <<"m1">>, false),
        ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
        ?assertMatch({error, {rejected, #'v1_0.error'{
                                           condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_TIMEOUT}}},
                     amqp10_client:xa_prepare(Coordinator2, TxnId)),
        ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator, undefined)),
        eventually(?_assertEqual({ok, #{held => false}}, queue_txn_info(Config, QName, TxnId))),
        ?assertEqual(0, message_count(LinkPair, QName))
    after
        ok = rpc(Config, meck, unload, [rabbit_queue_type]),
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_timeout])
    end,
    ok = cleanup(Connection, LinkPair, [QName]).

xa_rollback_full_classic_queue(Config) ->
    [xa_return_to_full_classic_queue(Config, abort, Overflow)
     || Overflow <- [<<"reject-publish">>, <<"reject-publish-dlx">>]],
    ok.

xa_release_full_classic_queue(Config) ->
    [xa_return_to_full_classic_queue(Config, commit, Overflow)
     || Overflow <- [<<"reject-publish">>, <<"reject-publish-dlx">>]],
    ok.

xa_return_to_full_classic_queue(Config, Outcome, Overflow) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>},
                                 <<"x-max-length">> => {long, 1},
                                 <<"x-overflow">> => {utf8, Overflow}}}),
    ok = publish(Session, QName, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session, QName, 1),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    Settlement = case Outcome of
                     commit -> released;
                     abort -> accepted
                 end,
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, Settlement}),
    eventually(?_assertMatch({ok, #{settlements := 1}}, queue_txn_info(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual({Settlement, D0}, receive_settled(Receiver)),
    ok = publish(Session, QName, [<<"m1">>]),
    case Outcome of
        commit -> ok = amqp10_client:xa_commit(Coordinator, Xid);
        abort -> ok = amqp10_client:xa_rollback(Coordinator, Xid)
    end,
    eventually(?_assertEqual(2, message_count(LinkPair, QName))),
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    Msgs = amqp_utils:receive_messages(Receiver, 2),
    ?assertEqual([<<"m0">>, <<"m1">>], lists:sort([amqp10_msg:body_bin(M) || M <- Msgs])),
    [Returned] = [M || M <- Msgs, amqp10_msg:body_bin(M) =:= <<"m0">>],
    case Outcome of
        abort -> ?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Returned));
        commit -> ok
    end,
    ok = cleanup(Connection, LinkPair, [QName]).

%% Posts m1 to a durable auto-delete classic queue and m2 to a quorum queue.
xa_post_to_cq_and_qq(Config) ->
    CQ = <<"cq">>,
    QQ = <<"qq">>,
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, CQ,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = declare_qq(LinkPair, QQ),
    CQSender = attach_sender(Session, rabbitmq_amqp_address:queue(CQ)),
    {ok, QQSender} = amqp10_client:attach_sender_link(
                       Session, <<"qq sender">>, rabbitmq_amqp_address:queue(QQ)),
    ok = wait_for_credit(QQSender),
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, {1, <<"gtrid">>, <<"bqual">>}),
    ok = send_txn(CQSender, TxnId, <<"m1">>, false),
    ok = send_txn(QQSender, TxnId, <<"m2">>, false),
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Tag))
     || Tag <- [<<"m1">>, <<"m2">>]],
    {Connection, Session, Coordinator, LinkPair, CQ, QQ, TxnId}.

xa_assert_rolled_back(Config, LinkPair, CQ, QQ, TxnId) ->
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QQ))),
    ?assertEqual({ok, #{held => false}}, queue_txn_info(Config, CQ, TxnId)),
    ?assertEqual(0, message_count(LinkPair, CQ)),
    ?assertEqual(0, message_count(LinkPair, QQ)).

%% A file where the directory of the prepared branches of classic queues
%% belongs makes their write fail.
block_txns_dir() ->
    Dir = filename:join(rabbit_vhost:msg_store_dir_path(<<"/">>), "txns"),
    ok = rabbit_file:recursive_delete([Dir]),
    ok = file:write_file(Dir, <<>>),
    Dir.

%% Prepares a branch that settles m0 and posts m1, and kills the queue process.
prepare_branch_and_crash_classic_queue(Config, QName) ->
    prepare_branch_and_crash_classic_queue(Config, QName, fun(_LinkPair) -> ok end).

prepare_branch_and_crash_classic_queue(Config, QName, BeforeCrash) ->
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId} =
        prepare_classic_queue_branch(Config, QName),
    ok = BeforeCrash(LinkPair),
    Pid = classic_queue_pid(Config, QName),
    true = rpc(Config, erlang, exit, [Pid, kill]),
    eventually(?_assertNotEqual(Pid, classic_queue_pid(Config, QName))),
    eventually(?_assertMatch({ok, #{held := true, enqueues := 1, settlements := 1}},
                             queue_txn_info(Config, QName, TxnId))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId}.

%% Prepares a branch on a durable auto-delete queue that settles m0 and posts m1.
prepare_classic_queue_branch(Config, QName) ->
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m0">>]),
    {Receiver, [D0]} = receive_deliveries(Session, QName, 1),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D0, D0, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    eventually(?_assertMatch({ok, #{settlements := 1}}, queue_txn_info(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual({accepted, D0}, receive_settled(Receiver)),
    ?assertEqual(0, message_count(LinkPair, QName)),
    {Connection, Session, Coordinator, LinkPair, Xid, TxnId}.

classic_queue_txn_file(QName) ->
    VHostDir = rabbit_vhost:msg_store_dir_path(<<"/">>),
    QueueDir = rabbit_classic_queue_index_v2:queue_dir(VHostDir, rabbit_misc:r(<<"/">>, queue, QName)),
    filename:join([VHostDir, "txns", filename:basename(QueueDir)]).

restart_classic_queues() ->
    ok = rabbit_amqqueue:stop(<<"/">>),
    {Recovered, _} = rabbit_amqqueue:recover(<<"/">>),
    ok = rabbit_amqqueue:start(Recovered).

%% The queue outlives the session that prepared the branch, because another
%% connection has a consumer.
xa_commit_transient_classic_queue_on_another_session(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m1">>]),
    {ok, _Keeper} = amqp10_client:attach_receiver_link(
                      Session, <<"keeper">>, rabbitmq_amqp_address:queue(QName), unsettled),
    {Connection2, Session2, Coordinator2} = init_xa(Config),
    {Receiver, [D1]} = receive_deliveries(Session2, QName, 1),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    Xid = {7, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator2, Xid),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assert(classic_txn_pending(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator2, TxnId),
    ok = close_connection_sync(Connection2),
    ?assert(classic_txn_pending(Config, QName, TxnId)),
    {Connection3, _Session3, Coordinator3} = init_xa(Config),
    ?assertEqual({ok, [Xid], false}, amqp10_client:xa_recover(Coordinator3, undefined)),
    ok = amqp10_client:xa_commit(Coordinator3, Xid),
    ?assertNot(classic_txn_pending(Config, QName, TxnId)),
    %% The posted message is available and the retired one is gone.
    ?assertEqual(1, message_count(LinkPair, QName)),
    ok = close_connection_sync(Connection3),
    ok = cleanup(Connection, LinkPair, [QName]).

retirement_max_operations(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    ok = rpc(Config, application, set_env, [rabbit, amqp_transaction_max_operations, 2]),
    try
        {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
        ok = declare_qq(LinkPair, QName),
        ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>]),
        {Receiver, [D1, _, D3]} = receive_deliveries(Session, QName, 3),
        {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
        ok = amqp10_client_session:disposition(
               Receiver, D1, D3, false, {transactional_state, TxnId, accepted}),
        ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                     amqp10_client:discharge_txn(Coordinator, TxnId, false)),
        ?assertMatch(#{num_messages := 3}, qq_overview(Config, QName)),
        ok = cleanup(Connection, LinkPair, [QName])
    after
        ok = rpc(Config, application, unset_env, [rabbit, amqp_transaction_max_operations])
    end.

%% The delivery count is incremented at commit.
commit_modified_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false,
           {transactional_state, TxnId, {modified, true, false, #{}}}),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertMatch({modified, D1}, receive_settled(Receiver)),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver, 1),
    ?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Msg)),
    ok = amqp10_client:accept_msg(Receiver, Msg),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Dead lettering happens at commit, when the outcome takes effect.
commit_rejected_retirement_dead_letters(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    DLQ = <<"dlq">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, DLQ),
    ok = declare_qq(LinkPair, QName, #{<<"x-dead-letter-exchange">> => {utf8, <<>>},
                                       <<"x-dead-letter-routing-key">> => {utf8, DLQ}}),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, rejected}),
    Error = #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_PRECONDITION_FAILED},
    ok = amqp10_client_session:disposition(
           Receiver, D2, D2, false, {transactional_state, TxnId, {rejected, Error}}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, DLQ)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual(lists:sort([{rejected, D1}, {{rejected, Error}, D2}]),
                 lists:sort([receive_settled(Receiver), receive_settled(Receiver)])),
    ?assertEqual([<<"m1">>, <<"m2">>], lists:sort(consume(Session, DLQ, 2))),
    ok = cleanup(Connection, LinkPair, [QName, DLQ]).

%% The queue returns released messages in delivery order at commit.
commit_released_retirement_order(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Bodies = [integer_to_binary(N) || N <- lists:seq(1, 40)],
    ok = publish(Session, QName, Bodies),
    {Receiver, [First | _] = DeliveryIds} = receive_deliveries(Session, QName, 40),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    %% A range with more delivery IDs than unsettled deliveries.
    ok = amqp10_client_session:disposition(
           Receiver, First, lists:last(DeliveryIds) + 10, false,
           {transactional_state, TxnId, released}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 40}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ok = amqp_utils:detach_link_sync(Receiver),
    ?assertEqual(Bodies, consume(Session, QName, 40)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% Consume from one queue and publish to another atomically.
move_message_between_queues(Config) ->
    Q1 = <<"q1">>,
    Q2 = <<"q2">>,
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, Q1),
    ok = declare_qq(LinkPair, Q2),
    ok = publish(Session, Q1, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, Q1, 1),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(Q2)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertMatch(#{num_messages := 0}, qq_overview(Config, Q1)),
    ?assertEqual([<<"m1">>], consume(Session, Q2, 1)),
    ok = cleanup(Connection, LinkPair, [Q1, Q2]).

%% Ending the session aborts the transaction, and the queue returns
%% the messages of the consumer.
end_session_with_pending_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Session2, Coordinator2} = begin_txn_session(Connection),
    {Receiver, [D1]} = receive_deliveries(Session2, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txns := 1}, qq_overview(Config, QName))),
    ok = end_session_sync(Session2),
    eventually(?_assertMatch(#{num_pending_txns := 0,
                               num_checked_out := 0,
                               num_ready_messages := 1}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The queues resolve the transaction with the coordinator,
%% which has aborted it.
session_crash_before_commit(Config) ->
    Q1 = <<"q1">>,
    Q2 = <<"q2">>,
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, Q1),
    ok = declare_qq(LinkPair, Q2),
    ok = publish(Session, Q1, [<<"m1">>]),
    {Connection2, Session2, Coordinator2, SessionPid} = open_txn_session(Config),
    {Receiver, [D1]} = receive_deliveries(Session2, Q1, 1),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(Q2)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
    eventually(?_assertMatch(#{num_pending_txns := 1}, qq_overview(Config, Q1))),
    true = rpc(Config, erlang, exit, [SessionPid, kill]),
    [eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, Q)), 100, 150)
     || Q <- [Q1, Q2]],
    %% The message with the pending settlement is returned, the pending
    %% enqueue is dropped.
    ?assertMatch(#{num_ready_messages := 1}, qq_overview(Config, Q1)),
    ?assertMatch(#{num_messages := 0}, qq_overview(Config, Q2)),
    _ = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [Q1, Q2]).

%% The queues resolve the transaction with the coordinator,
%% which has committed it.
session_crash_after_commit_record(Config) ->
    Q1 = <<"q1">>,
    Q2 = <<"q2">>,
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, Q1),
    ok = declare_qq(LinkPair, Q2),
    ok = publish(Session, Q1, [<<"m1">>]),
    {Connection2, Session2, Coordinator2, _SessionPid} = open_txn_session(Config),
    {Receiver, [D1]} = receive_deliveries(Session2, Q1, 1),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(Q2)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m2">>)),
    eventually(?_assertMatch(#{num_pending_txns := 1}, qq_overview(Config, Q1))),
    %% The session crashes after it has written the commit record.
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_queue_type, [passthrough, no_link]]),
    try
        ok = rpc(Config, meck, expect,
                 [rabbit_queue_type, discharge_txn,
                  fun(_QName, _TxnId, commit, _QStates) ->
                          exit(simulated_crash);
                     (QName, Id, Outcome, QStates) ->
                          meck:passthrough([QName, Id, Outcome, QStates])
                  end]),
        DischargeTag = send_control(Coordinator2, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                                    fail = false}),
        [eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, Q)), 100, 150)
         || Q <- [Q1, Q2]],
        ?assertMatch(#{num_messages := 0}, qq_overview(Config, Q1)),
        ?assertMatch(#{num_ready_messages := 1}, qq_overview(Config, Q2)),
        receive {amqp10_disposition, {_, DischargeTag}} = Unexpected ->
                    ct:fail({unexpected, Unexpected})
        after 0 -> ok
        end
    after
        ok = rpc(Config, meck, unload, [rabbit_queue_type])
    end,
    eventually(?_assertMatch(#{TxnId := #{status := committed,
                                          owner_down := true}}, txn_log_records(Config))),
    %% This coordinator does not sweep committed records.
    ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
    _ = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [Q1, Q2]).

%% The queue rejects a transactional settlement of a message that it has
%% returned in the meantime, and all further work of the transaction.
retirement_of_returned_message(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, _Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Connection2, Session2, Coordinator2, SessionPid} = open_txn_session(Config),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session2, <<"consumer">>, rabbitmq_amqp_address:queue(QName),
                       unsettled, none, #{}, #{<<"rabbitmq:consumer-timeout">> => {uint, 1000}}),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never),
    [Msg] = amqp_utils:receive_messages(Receiver, 1),
    D1 = amqp10_msg:delivery_id(Msg),
    Sender = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator2),
    %% The session handles the disposition and the transfer only after the
    %% consumer timeout has returned the message.
    ok = rpc(Config, sys, suspend, [SessionPid]),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    ok = send_txn(Sender, TxnId, <<"m2">>, false),
    eventually(?_assertMatch(#{num_checked_out := 0}, qq_overview(Config, QName)), 200, 100),
    ok = rpc(Config, sys, resume, [SessionPid]),
    {transactional_state, TxnId,
     {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK,
                              description = {utf8, Description}}}} = receive_disposition(<<"m2">>),
    ?assertNotEqual(nomatch, binary:match(Description, <<"no longer acquired">>)),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_ROLLBACK}}},
                 amqp10_client:discharge_txn(Coordinator2, TxnId, false)),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    _ = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [QName]).

%% "If the link endpoint does not support transactional acquisition, the
%% link MUST be terminated with a not-implemented error." [4.4.3]
transactional_acquisition(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, rabbitmq_amqp_address:queue(QName), unsettled),
    receive {amqp10_event, {link, Receiver, attached}} -> ok
    after ?TIMEOUT -> ct:fail({missing_attached, ?LINE})
    end,
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    {link_ref, receiver, SessionPid, Handle} = Receiver,
    Flow = #'v1_0.flow'{link_credit = {uint, 1},
                        properties = {map, [{{symbol, <<"txn-id">>}, {binary, TxnId}}]}},
    ok = amqp10_client_session:flow_link(SessionPid, Handle, Flow, never),
    ok = wait_for_detach(Receiver, ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The queue keeps the settlement of a removed consumer's message pending.
detach_consumer_with_pending_retirement_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, _D2]} = receive_deliveries(Session, QName, 2),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 1}, qq_overview(Config, QName))),
    ok = amqp_utils:detach_link_sync(Receiver),
    %% Only the message without a pending settlement is returned.
    eventually(?_assertMatch(#{num_consumers := 0,
                               num_ready_messages := 1}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, false),
    ?assertMatch(#{num_messages := 1,
                   num_pending_txns := 0}, qq_overview(Config, QName)),
    ?assertEqual([<<"m2">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% On rollback, the queue returns the message as the detach would have.
detach_consumer_with_pending_retirement_rollback(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 1}, qq_overview(Config, QName))),
    ok = amqp_utils:detach_link_sync(Receiver),
    %% The message with a pending settlement is not returned.
    eventually(?_assertMatch(#{num_consumers := 0,
                               num_ready_messages := 0}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    eventually(?_assertMatch(#{num_pending_txns := 0,
                               num_ready_messages := 1}, qq_overview(Config, QName))),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A link attached with the handle of a detached link does not get the
%% outcomes of the deliveries that the detached link retired.
reuse_handle_of_consumer_with_pending_retirement(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>, <<"m4">>]),
    Handle = 100,
    Attach = fun(Name) ->
                     {ok, Receiver} = amqp10_client:attach_link(
                                        Session, #{name => Name,
                                                   role => {receiver, #{address => rabbitmq_amqp_address:queue(QName),
                                                                        durable => none}, self()},
                                                   snd_settle_mode => unsettled,
                                                   rcv_settle_mode => first,
                                                   handle => Handle}),
                     receive {amqp10_event, {link, Receiver, attached}} -> ok
                     after ?TIMEOUT -> ct:fail({missing_attached, ?LINE})
                     end,
                     ok = amqp10_client:flow_link_credit(Receiver, 2, never),
                     Msgs = amqp_utils:receive_messages(Receiver, 2),
                     {Receiver, [amqp10_msg:delivery_id(Msg) || Msg <- Msgs]}
             end,
    {Receiver1, [D1, D2]} = Attach(<<"receiver 1">>),
    {ok, TxnId} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver1, D1, D1, false, {transactional_state, TxnId, accepted}),
    ok = amqp10_client_session:disposition(
           Receiver1, D2, D2, true, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ok = amqp_utils:detach_link_sync(Receiver1),
    {Receiver2, [D3, D4]} = Attach(<<"receiver 2">>),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    %% The queue returns the messages of the detached link.
    eventually(?_assertMatch(#{num_pending_txns := 0,
                               num_ready_messages := 2,
                               num_checked_out := 2}, qq_overview(Config, QName))),
    ok = amqp10_client_session:disposition(Receiver2, D3, D4, true, accepted),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

global_counters(Config) ->
    QQ = <<"qq">>,
    CQ = <<"cq">>,
    Counters0 = txn_counters(Config),
    {Connection, Session, Coordinator, LinkPair} = init_txn_with_link_pair(Config),
    ok = declare_qq(LinkPair, QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, CQ, #{arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    {ok, TxnId1} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId1, false),
    QQSender = attach_sender(Session, rabbitmq_amqp_address:queue(QQ)),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ok = send_txn(QQSender, TxnId2, <<"m1">>, false),
    _ = receive_disposition(<<"m1">>),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    {ok, TxnId3} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId3, true),
    %% A classic queue cannot participate, so retiring from it makes the
    %% commit fail.
    ok = publish(Session, CQ, [<<"m2">>]),
    {Receiver, [D]} = receive_deliveries(Session, CQ, 1),
    {ok, TxnId4} = amqp10_client:declare_txn(Coordinator),
    ok = amqp10_client_session:disposition(
           Receiver, D, D, false, {transactional_state, TxnId4, accepted}),
    {error, {rejected, _}} = amqp10_client:discharge_txn(Coordinator, TxnId4, false),
    %% Closing the connection rolls back the open transaction.
    {ok, _TxnId5} = amqp10_client:declare_txn(Coordinator),
    ok = cleanup(Connection, LinkPair, [QQ, CQ]),
    eventually(?_assertEqual(#{transactions_declared_total => 5,
                               transactions_committed_total => 2,
                               transactions_rolled_back_total => 2,
                               transactions_failed_total => 1},
                             diff_counters(txn_counters(Config), Counters0))).

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

expect_unknown_outcome(Session, Tag) ->
    receive
        {amqp10_event, {session, Session, {ended, Error}}} ->
            ?assertMatch(#'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_INTERNAL_ERROR}, Error);
        {amqp10_disposition, {Outcome, Tag}} ->
            ct:fail({unexpected_transaction_outcome, Outcome})
    after ?TIMEOUT ->
        ct:fail(missing_session_end)
    end.

txn_timeout_error(TimeoutMs) ->
    Description = iolist_to_binary(io_lib:format("transaction timed out after ~b ms", [TimeoutMs])),
    #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_TRANSACTION_TIMEOUT,
                  description = {utf8, Description}}.

%% Whether Term contains Part.
contains(Part, Part) ->
    true;
contains(Term, Part) when is_tuple(Term) ->
    contains(tuple_to_list(Term), Part);
contains(Term, Part) when is_map(Term) ->
    contains(maps:to_list(Term), Part);
contains([H | T], Part) ->
    contains(H, Part) orelse contains(T, Part);
contains(_, _) ->
    false.

txn_counters(Config) ->
    #{#{protocol => amqp10} := Counters} = rpc(Config, rabbit_global_counters, overview, []),
    maps:with([transactions_declared_total,
               transactions_committed_total,
               transactions_rolled_back_total,
               transactions_failed_total], Counters).

diff_counters(After, Before) ->
    maps:map(fun(K, V) -> V - maps:get(K, Before) end, After).

open_session(Config) ->
    OpnConf = connection_config(Config),
    {ok, Connection} = amqp10_client:open_connection(OpnConf),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {Connection, Session}.

init_txn(Config) ->
    {Connection, Session} = open_session(Config),
    {ok, Coordinator} = amqp10_client:attach_coordinator_link_sync(Session, <<"coordinator">>),
    {Connection, Session, Coordinator}.

init_txn_with_link_pair(Config) ->
    {Connection, Session, Coordinator} = init_txn(Config),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"link pair">>),
    {Connection, Session, Coordinator, LinkPair}.

cleanup(Connection, LinkPair, QNames) ->
    [{ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName) || QName <- QNames],
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    close_connection_sync(Connection).

declare_qq(LinkPair, QName) ->
    declare_qq(LinkPair, QName, #{}).

declare_qq(LinkPair, QName, Args) ->
    {ok, #{type := <<"quorum">>}} = rabbitmq_amqp_client:declare_queue(
                                      LinkPair, QName,
                                      #{arguments => Args#{<<"x-queue-type">> => {utf8, <<"quorum">>}}}),
    ok.

%% Opens a connection with a session that has a control link,
%% and returns the pid of the server session.
open_txn_session(Config) ->
    Before = rpc(Config, rabbit_amqp_session, list_local, []),
    {ok, Connection} = amqp10_client:open_connection(connection_config(Config)),
    {Session, Coordinator} = begin_txn_session(Connection),
    [SessionPid] = rpc(Config, rabbit_amqp_session, list_local, []) -- Before,
    {Connection, Session, Coordinator, SessionPid}.

begin_txn_session(Connection) ->
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator} = amqp10_client:attach_coordinator_link_sync(Session, <<"coordinator">>),
    {Session, Coordinator}.

publish(Session, QName, Bodies) ->
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"publisher">>, rabbitmq_amqp_address:queue(QName)),
    ok = wait_for_credit(Sender),
    [ok = amqp10_client:send_msg(Sender, amqp10_msg:new(Body, Body, false)) || Body <- Bodies],
    [?assertEqual(accepted, receive_disposition(Body)) || Body <- Bodies],
    amqp_utils:detach_link_sync(Sender).

%% Returns the delivery IDs of the received messages, which are unsettled.
receive_deliveries(Session, QName, N) ->
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"consumer">>, rabbitmq_amqp_address:queue(QName), unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, N, never),
    Msgs = amqp_utils:receive_messages(Receiver, N),
    {Receiver, [amqp10_msg:delivery_id(Msg) || Msg <- Msgs]}.

receiver_args(Name, QName, DefaultOutcome) ->
    #{name => Name,
      role => {receiver, #{address => rabbitmq_amqp_address:queue(QName),
                           durable => none,
                           default_outcome => DefaultOutcome}, self()},
      snd_settle_mode => unsettled,
      rcv_settle_mode => first}.

attach_receiver(Session, Name, QName, DefaultOutcome) ->
    {ok, Receiver} = amqp10_client:attach_link(Session, receiver_args(Name, QName, DefaultOutcome)),
    receive {amqp10_event, {link, Receiver, attached}} -> Receiver
    after ?TIMEOUT -> ct:fail({missing_attached, Name})
    end.

%% The sender settles a delivery that we received.
receive_settled(Receiver) ->
    receive {amqp10_event, {link, Receiver, {disposition, DeliveryState, DeliveryId}}} ->
                {DeliveryState, DeliveryId}
    after ?TIMEOUT -> flush(missing_disposition),
                      ct:fail({missing_disposition, ?LINE})
    end.

attach_sender(Session, Address) ->
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Address),
    ok = wait_for_credit(Sender),
    Sender.

%% The message body doubles as delivery tag.
send_txn(Sender, TxnId, Body, Settled) ->
    Msg = amqp10_msg:set_txn_id(TxnId, amqp10_msg:new(Body, Body, Settled)),
    amqp10_client:send_msg(Sender, Msg).

%% The client sends all frames of a message in one call. We replace the last
%% frame of the message that starts with the marker.
send_txn_replace_last_frame(Sender, TxnId, Replace) ->
    Marker = <<"replace my last frame">>,
    Body = <<Marker/binary, (binary:copy(<<"x">>, 500_000))/binary>>,
    ok = meck:new(amqp10_client_socket, [passthrough, no_link]),
    try
        ok = meck:expect(amqp10_client_socket, send,
                         fun(Socket, [First, _ | _] = Frames) ->
                                 case binary:match(iolist_to_binary(First), Marker) of
                                     nomatch ->
                                         meck:passthrough([Socket, Frames]);
                                     _ ->
                                         meck:passthrough([Socket, lists:droplast(Frames) ++
                                                                   Replace(lists:last(Frames))])
                                 end;
                            (Socket, Data) ->
                                 meck:passthrough([Socket, Data])
                         end),
        Msg = amqp10_msg:set_txn_id(TxnId, amqp10_msg:new(<<"tag">>, Body, false)),
        ok = amqp10_client:send_msg(Sender, Msg)
    after
        ok = meck:unload(amqp10_client_socket)
    end.

send_txn_cc(Sender, TxnId, Body, CCs) ->
    Msg = amqp10_msg:set_message_annotations(
            #{<<"x-cc">> => {list, [{utf8, CC} || CC <- CCs]}},
            amqp10_msg:set_txn_id(TxnId, amqp10_msg:new(Body, Body, false))),
    amqp10_client:send_msg(Sender, Msg).

receive_disposition(Tag) ->
    receive {amqp10_disposition, {DeliveryState, Tag}} -> DeliveryState
    after ?TIMEOUT -> flush(missing_disposition),
                      ct:fail({missing_disposition, Tag})
    end.

consume(Session, QName, N) ->
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, rabbitmq_amqp_address:queue(QName), settled),
    ok = amqp10_client:flow_link_credit(Receiver, N, never),
    Msgs = amqp_utils:receive_messages(Receiver, N),
    ok = amqp_utils:detach_link_sync(Receiver),
    [amqp10_msg:body_bin(Msg) || Msg <- Msgs].

consume_stream(Session, QName, N) ->
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"stream receiver">>, rabbitmq_amqp_address:queue(QName),
                       settled, none, #{<<"rabbitmq:stream-offset-spec">> => <<"first">>}),
    ok = amqp10_client:flow_link_credit(Receiver, N, never),
    Msgs = amqp_utils:receive_messages(Receiver, N),
    ok = amqp_utils:detach_link_sync(Receiver),
    [amqp10_msg:body_bin(Msg) || Msg <- Msgs].

declare_stream(LinkPair, QName) ->
    {ok, #{type := <<"stream">>}} = rabbitmq_amqp_client:declare_queue(
                                       LinkPair, QName,
                                       #{arguments => #{<<"x-queue-type">> => {utf8, <<"stream">>}}}),
    ok.

message_count(LinkPair, QName) ->
    {ok, #{message_count := N}} = rabbitmq_amqp_client:get_queue(LinkPair, QName),
    N.

declare_transient_classic_queue(LinkPair, QName) ->
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{exclusive => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok.

classic_queue_pid(Config, QName) ->
    {ok, Q} = rpc(Config, rabbit_amqqueue, lookup, [rabbit_misc:r(<<"/">>, queue, QName)]),
    amqqueue:get_pid(Q).

classic_txn_pending(Config, QName, TxnId) ->
    {ok, Q} = rpc(Config, rabbit_amqqueue, lookup, [rabbit_misc:r(<<"/">>, queue, QName)]),
    rpc(Config, rabbit_classic_queue, txn_pending, [Q, TxnId]).

qq_server_id(Config, QName) ->
    {ok, Q} = rpc(Config, rabbit_amqqueue, lookup, [rabbit_misc:r(<<"/">>, queue, QName)]),
    amqqueue:get_pid(Q).

qq_overview(Config, QName) ->
    {ok, {_, Overview}, _} = rpc(Config, ra, local_query,
                                 [qq_server_id(Config, QName), fun rabbit_fifo:overview/1]),
    Overview.

send_control(Coordinator, Body) ->
    Tag = integer_to_binary(erlang:unique_integer([positive])),
    Content = case Body of
                  {described, _, _} -> Body;
                  _ -> amqp10_framing:encode(Body)
              end,
    Value = #'v1_0.amqp_value'{content = Content},
    ok = amqp10_client:send_msg(Coordinator, amqp10_msg:new(Tag, Value, false)),
    Tag.

receive_control(Tag) ->
    receive {amqp10_disposition, {DeliveryState, Tag}} -> DeliveryState
    after ?TIMEOUT -> ct:fail({missing_disposition, Tag})
    end.

wait_for_detach(Link, Condition) ->
    receive {amqp10_event, {link, Link, {detached, #'v1_0.error'{condition = Condition}}}} -> ok
    after ?TIMEOUT -> flush(missing_detach),
                      ct:fail({missing_detach, Condition})
    end.

txn_log_records(Config) ->
    rpc(Config, rabbit_txn_log_mem, records, []).

%% -------------------------------------------------------------------
%% XA, with RabbitMQ as a resource manager
%% -------------------------------------------------------------------

xa_prepare_and_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    [ok = send_txn(Sender, TxnId, Body, false) || Body <- [<<"m1">>, <<"m2">>]],
    [?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(Body))
     || Body <- [<<"m1">>, <<"m2">>]],
    ?assertEqual(ok, amqp10_client:xa_prepare(Coordinator, TxnId)),
    %% A prepared branch is not available and not owned by the session.
    ?assertEqual(0, message_count(LinkPair, QName)),
    ?assertMatch(#{num_pending_txns := 1,
                   num_pending_txn_posts := 2}, qq_overview(Config, QName)),
    ?assertMatch(#{TxnId := #{status := prepared}}, txn_log_records(Config)),
    ?assertEqual({ok, [Xid], false}, amqp10_client:xa_recover(Coordinator, undefined)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertEqual(2, message_count(LinkPair, QName)),
    ?assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName)),
    ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator, undefined)),
    ?assertEqual([<<"m1">>, <<"m2">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_calls_with_timeout(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid, ?TIMEOUT),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    try
        ?assertEqual({error, timeout}, amqp10_client:xa_prepare(Coordinator, TxnId, 100))
    after
        ok = rpc(Config, sys, resume, [RaName])
    end,
    receive {amqp10_disposition, {accepted, _}} -> ok
    after ?TIMEOUT -> ct:fail(missing_late_disposition)
    end,
    ?assertEqual({ok, [Xid], false},
                 amqp10_client:xa_recover(Coordinator, undefined, ?TIMEOUT)),
    ok = amqp10_client:xa_commit(Coordinator, Xid, ?TIMEOUT),
    [?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                  amqp10_client:Fun(Coordinator, Xid, ?TIMEOUT))
     || Fun <- [xa_rollback, xa_forget]],
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_prepare_and_rollback(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ?assertEqual(ok, amqp10_client:xa_prepare(Coordinator, TxnId)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair, QName)),
    %% The branch is gone.
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:xa_commit(Coordinator, Xid)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A branch that did no work is prepared like any other, because a client
%% library cannot decode a read-only outcome.
xa_prepare_without_work(Config) ->
    {Connection, _Session, Coordinator} = init_xa(Config),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual({ok, [Xid], false}, amqp10_client:xa_recover(Coordinator, undefined)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator, undefined)),
    %% The xid can be used again.
    {ok, TxnId2} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ok = close_connection_sync(Connection).

xa_duplicate_xid(Config) ->
    {Connection, _Session, Coordinator} = init_xa(Config),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    %% The session allows one open branch, so use another session.
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = {symbol, <<"rabbitmq:xa:duplicate-id">>}}}},
                 amqp10_client:xa_declare_txn(Coordinator2, Xid)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    ok = close_connection_sync(Connection).

xa_not_prepared(Config) ->
    {Connection, _Session, Coordinator} = init_xa(Config),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = {symbol, <<"rabbitmq:xa:protocol-error">>}}}},
                 amqp10_client:xa_commit(Coordinator, Xid)),
    %% A local transaction cannot be prepared.
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator),
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = {symbol, <<"rabbitmq:xa:protocol-error">>}}}},
                 amqp10_client:xa_prepare(Coordinator, TxnId2)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ok = close_connection_sync(Connection).

xa_unknown_xid(Config) ->
    {Connection, _Session, Coordinator} = init_xa(Config),
    Xid = {1, <<"unknown">>, <<>>},
    [begin
         Res = amqp10_client:Fun(Coordinator, Xid),
         ct:pal("~p: ~p", [Fun, Res]),
         ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}}, Res)
     end || Fun <- [xa_commit, xa_rollback, xa_forget]],
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_TRANSACTION_ERROR_UNKNOWN_ID}}},
                 amqp10_client:xa_prepare(Coordinator, <<"unknown">>)),
    %% A bad xid is an invalid field.
    ?assertMatch({error, {rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_INVALID_FIELD}}},
                 amqp10_client:xa_commit(Coordinator, {1, <<>>, <<>>})),
    ok = close_connection_sync(Connection).

%% The transaction manager recovers on another connection after the one
%% that did the work has gone.
xa_commit_on_another_session(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {7, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ok = close_connection_sync(Connection),
    %% The prepared work survives the session.
    ?assertMatch(#{TxnId := #{status := prepared}}, txn_log_records(Config)),
    {Connection2, Session2, Coordinator2} = init_xa(Config),
    ?assertEqual({ok, [Xid], false}, amqp10_client:xa_recover(Coordinator2, undefined)),
    ?assertMatch(#{num_pending_txns := 1}, qq_overview(Config, QName)),
    ok = amqp10_client:xa_commit(Coordinator2, Xid),
    {ok, LinkPair2} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session2, <<"link pair 2">>),
    ?assertEqual(1, message_count(LinkPair2, QName)),
    ok = cleanup(Connection2, LinkPair2, [QName]).

%% The sweep of the log, not the session, decides about a participant that
%% the session does not find.
xa_commit_keeps_record_of_participant_not_found(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    ok = close_connection_sync(Connection),
    {Connection2, _Session2, Coordinator2} = init_xa(Config),
    ok = amqp10_client:xa_commit(Coordinator2, Xid),
    ?assertMatch(#{TxnId := #{status := committed}}, txn_log_records(Config)),
    ok = rpc(Config, rabbit_txn_log_mem, forget, [TxnId]),
    ok = close_connection_sync(Connection2).

xa_commit_participant_declared_again_as_stream(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ok = declare_stream(LinkPair, QName),
    {Connection2, _Session2, Coordinator2} = init_xa(Config),
    ok = amqp10_client:xa_commit(Coordinator2, Xid),
    eventually(?_assertEqual(#{}, txn_log_records(Config))),
    ok = close_connection_sync(Connection2),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_recover_pages(Config) ->
    {Connection, Session, Coordinator} = init_xa(Config),
    Xids = [{1, <<"gtrid">>, integer_to_binary(I)} || I <- lists:seq(1, 3)],
    QName = atom_to_binary(?FUNCTION_NAME),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"link pair">>),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    [begin
         {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
         Body = integer_to_binary(erlang:unique_integer([positive])),
         ok = send_txn(Sender, TxnId, Body, false),
         {transactional_state, TxnId, accepted} = receive_disposition(Body),
         ok = amqp10_client:xa_prepare(Coordinator, TxnId)
     end || Xid <- Xids],
    ?assertEqual({ok, Xids, false}, amqp10_client:xa_recover(Coordinator, undefined)),
    ?assertEqual({ok, tl(Xids), false}, amqp10_client:xa_recover(Coordinator, hd(Xids))),
    ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator, lists:last(Xids))),
    [ok = amqp10_client:xa_rollback(Coordinator, Xid) || Xid <- Xids],
    ?assertEqual({ok, [], false}, amqp10_client:xa_recover(Coordinator, undefined)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_retirement_commit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>, <<"m3">>]),
    {Receiver, [D1, D2, _D3]} = receive_deliveries(Session, QName, 3),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    %% The session settles the deliveries when the branch is prepared.
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertMatch(#{num_messages := 1,
                   num_checked_out := 1,
                   num_pending_txns := 0}, qq_overview(Config, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The deliveries of a prepared branch that rolls back are not held by the
%% client: the queue returns them.
xa_retirement_rollback_after_prepare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    ?assertEqual({accepted, D1}, receive_settled(Receiver)),
    ?assertEqual({accepted, D2}, receive_settled(Receiver)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    %% Both messages are delivered again.
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    Redelivered = amqp_utils:receive_messages(Receiver, 2),
    ?assertEqual([<<"m1">>, <<"m2">>],
                 lists:sort([amqp10_msg:body_bin(M) || M <- Redelivered])),
    [?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(M)) || M <- Redelivered],
    ?assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_rollback_before_prepare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D2, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 2}, qq_overview(Config, QName))),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId, true),
    %% The session settled the deliveries as failed, and the queue returned the
    %% messages.
    ?assertEqual([{modified, D1}, {modified, D2}],
                 lists:sort([receive_settled(Receiver) || _ <- [D1, D2]])),
    ok = amqp10_client:flow_link_credit(Receiver, 2, never),
    Msgs = amqp_utils:receive_messages(Receiver, 2),
    ?assertEqual([<<"m1">>, <<"m2">>], [amqp10_msg:body_bin(Msg) || Msg <- Msgs]),
    [?assertMatch(#{delivery_count := 1}, amqp10_msg:headers(Msg)) || Msg <- Msgs],
    ok = cleanup(Connection, LinkPair, [QName]).

xa_detach_control_link_settles_retired_deliveries(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    ok = publish(Session, QName, [<<"m1">>]),
    {Receiver, [D1]} = receive_deliveries(Session, QName, 1),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = amqp10_client_session:disposition(
           Receiver, D1, D1, false, {transactional_state, TxnId, accepted}),
    eventually(?_assertMatch(#{num_pending_txn_retirements := 1}, qq_overview(Config, QName))),
    ok = amqp10_client:detach_link(Coordinator),
    ?assertEqual({modified, D1}, receive_settled(Receiver)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_discharge_while_preparing(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    PrepareTag = send_control(Coordinator, {described, {symbol, <<"rabbitmq:xa-prepare">>},
                                            {list, [{binary, TxnId}]}}),
    DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                               fail = true}),
    ?assertMatch({rejected, #'v1_0.error'{condition = {symbol, <<"rabbitmq:xa:protocol-error">>}}},
                 receive_control(DischargeTag)),
    ok = rpc(Config, sys, resume, [RaName]),
    ?assertEqual(accepted, receive_control(PrepareTag)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_prepare_subtracts_retirements_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    ok = publish(Session, QName, [<<"m1">>, <<"m2">>]),
    {Receiver, [D1, D2]} = receive_deliveries(Session, QName, 2),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    [ok = amqp10_client_session:disposition(
            Receiver, D, D, false, {transactional_state, TxnId, accepted}) || D <- [D1, D2]],
    eventually(?_assertMatch({ok, #{settlements := 2}}, queue_txn_info(Config, QName, TxnId))),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    {ok, Q} = rpc(Config, rabbit_amqqueue, lookup, [rabbit_misc:r(<<"/">>, queue, QName)]),
    ?assertEqual([{messages_unacknowledged, 0}],
                 rpc(Config, rabbit_amqqueue, info, [Q, [messages_unacknowledged]])),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_resolve_prepared_branch_quorum_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, _Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    resolve_prepared_branch(Config, QName, Connection, Coordinator, LinkPair).

xa_resolve_prepared_branch_classic_queue(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{auto_delete => true,
                  arguments => #{<<"x-queue-type">> => {utf8, <<"classic">>}}}),
    {ok, _Keeper} = amqp10_client:attach_receiver_link(
                      Session, <<"keeper">>, rabbitmq_amqp_address:queue(QName), unsettled),
    resolve_prepared_branch(Config, QName, Connection, Coordinator, LinkPair).

%% The session that prepared the branch goes down after the log stored the
%% prepare record, but before the queue got the prepare.
resolve_prepared_branch(Config, QName, Connection, Coordinator, LinkPair) ->
    Before = rpc(Config, rabbit_amqp_session, list_local, []),
    {Connection2, Session2, Coordinator2} = init_xa(Config),
    [SessionPid2] = rpc(Config, rabbit_amqp_session, list_local, []) -- Before,
    Sender2 = attach_sender(Session2, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, QName},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator2, Xid),
    ok = send_txn(Sender2, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = rpc(Config, rabbit_txn_coordinator, prepare,
             [TxnId, [rabbit_misc:r(<<"/">>, queue, QName)]]),
    true = rpc(Config, erlang, exit, [SessionPid2, kill]),
    eventually(?_assertMatch({ok, #{held := true, prepared := true}},
                             queue_txn_info(Config, QName, TxnId))),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    eventually(?_assertEqual(1, message_count(LinkPair, QName))),
    try close_connection_sync(Connection2) catch _:_ -> ok end,
    ok = cleanup(Connection, LinkPair, [QName]).

%% Another session rolls back an open branch, for example after the
%% transaction manager timed out.
xa_rollback_open_branch(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    {ok, LinkPair2} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session2, <<"link pair 2">>),
    ok = amqp10_client:xa_rollback(Coordinator2, Xid),
    Tag = send_control(Coordinator, {described, {symbol, <<"rabbitmq:xa-prepare">>},
                                     {list, [{binary, TxnId}]}}),
    expect_unknown_outcome(Session, Tag),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName)), 100, 100),
    ?assertEqual(0, message_count(LinkPair2, QName)),
    ok = cleanup(Connection, LinkPair2, [QName]).

xa_rollback_own_open_branch(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = amqp10_client:xa_rollback(Coordinator, Xid),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName)), 100, 100),
    ?assertNot(is_map_key(TxnId, txn_log_records(Config))),
    {ok, TxnId2} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId2),
    ok = amqp10_client:xa_commit(Coordinator, Xid),
    ?assertEqual([<<"m2">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_commit_own_branch_while_committing(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    DischargeTag = send_control(Coordinator, #'v1_0.discharge'{txn_id = {binary, TxnId},
                                                               fail = false}),
    try
        eventually(?_assertMatch(#{TxnId := #{status := committed}}, txn_log_records(Config))),
        ?assertMatch({error, {rejected, #'v1_0.error'{condition = {symbol, <<"rabbitmq:xa:protocol-error">>}}}},
                     amqp10_client:xa_commit(Coordinator, Xid))
    after
        ok = rpc(Config, sys, resume, [RaName])
    end,
    ?assertEqual(accepted, receive_control(DischargeTag)),
    {ok, TxnId2} = amqp10_client:declare_txn(Coordinator, 2000),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, true),
    ?assertEqual([<<"m1">>], consume(Session, QName, 1)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_session_dies_before_prepare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    ?assertEqual({transactional_state, TxnId, accepted}, receive_disposition(<<"m1">>)),
    ok = end_session_sync(Session),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, LinkPair2} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session2, <<"link pair 2">>),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ?assertEqual(0, message_count(LinkPair2, QName)),
    ok = cleanup(Connection, LinkPair2, [QName]).

%% The session can start the next branch while the previous one is prepared.
xa_prepare_while_next_branch_open(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid1 = {1, <<"gtrid">>, <<"1">>},
    Xid2 = {1, <<"gtrid">>, <<"2">>},
    {ok, TxnId1} = amqp10_client:xa_declare_txn(Coordinator, Xid1),
    ok = send_txn(Sender, TxnId1, <<"m1">>, false),
    {transactional_state, TxnId1, accepted} = receive_disposition(<<"m1">>),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId1),
    {ok, TxnId2} = amqp10_client:xa_declare_txn(Coordinator, Xid2),
    ok = send_txn(Sender, TxnId2, <<"m2">>, false),
    ?assertEqual({transactional_state, TxnId2, accepted}, receive_disposition(<<"m2">>)),
    ?assertMatch(#{num_pending_txns := 2}, qq_overview(Config, QName)),
    ok = amqp10_client:discharge_txn(Coordinator, TxnId2, false),
    ?assertEqual(1, message_count(LinkPair, QName)),
    ok = amqp10_client:xa_commit(Coordinator, Xid1),
    ?assertEqual(2, message_count(LinkPair, QName)),
    %% The first branch committed after the second, so it is behind it.
    ?assertEqual([<<"m2">>, <<"m1">>], consume(Session, QName, 2)),
    ok = cleanup(Connection, LinkPair, [QName]).

xa_commit_right_after_prepare(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    N = 30,
    [begin
         Xid = {1, <<"gtrid">>, integer_to_binary(I)},
         Body = integer_to_binary(I),
         {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
         ok = send_txn(Sender, TxnId, Body, false),
         {transactional_state, TxnId, accepted} = receive_disposition(Body),
         ok = amqp10_client:xa_prepare(Coordinator, TxnId),
         ok = amqp10_client:xa_commit(Coordinator, Xid)
     end || I <- lists:seq(1, N)],
    ?assertEqual(N, message_count(LinkPair, QName)),
    eventually(?_assertMatch(#{num_pending_txns := 0}, qq_overview(Config, QName))),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The reply of xa-recover must fit into a frame, so the client asks again
%% with the last xid that it received.
xa_recover_respects_max_frame_size(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    %% The `open` frame from the broker exceeds 512 bytes on hosts with a long FQDN.
    {ok, Connection} = amqp10_client:open_connection(
                         (connection_config(Config))#{max_frame_size => 2048}),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator} = amqp10_client:attach_coordinator_link_xa_sync(Session, <<"coordinator">>),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"link pair">>),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Gtrid = binary:copy(<<"g">>, 64),
    Xids = [{1, Gtrid, <<(binary:copy(<<"b">>, 62))/binary, (integer_to_binary(I))/binary>>}
            || I <- lists:seq(10, 21)],
    [begin
         {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
         Body = integer_to_binary(erlang:unique_integer([positive])),
         ok = send_txn(Sender, TxnId, Body, false),
         {transactional_state, TxnId, accepted} = receive_disposition(Body),
         ok = amqp10_client:xa_prepare(Coordinator, TxnId)
     end || Xid <- Xids],
    Pages = recover_pages(Coordinator, undefined),
    ?assertEqual(Xids, lists:append(Pages)),
    ?assert(length(Pages) > 1),
    [ok = amqp10_client:xa_rollback(Coordinator, Xid) || Xid <- Xids],
    ok = cleanup(Connection, LinkPair, [QName]).

recover_pages(Coordinator, StartAfter) ->
    {ok, Xids, More} = amqp10_client:xa_recover(Coordinator, StartAfter),
    case More of
        true -> [Xids | recover_pages(Coordinator, lists:last(Xids))];
        false -> [Xids]
    end.

%% Every request is answered when the same branch is completed twice at once.
xa_concurrent_commits(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    {transactional_state, TxnId, accepted} = receive_disposition(<<"m1">>),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    Commit = {described, {symbol, <<"rabbitmq:xa-commit">>},
              {list, [{described, {symbol, <<"rabbitmq:xid">>},
                       {list, [{int, 1}, {binary, <<"gtrid">>}, {binary, <<"bqual">>}]}}]}},
    Tags = [begin
                Tag = integer_to_binary(erlang:unique_integer([positive])),
                Value = #'v1_0.amqp_value'{content = Commit},
                ok = amqp10_client:send_msg(Coordinator, amqp10_msg:new(Tag, Value, false)),
                Tag
            end || _ <- [1, 2, 3]],
    Replies = [receive_control(Tag) || Tag <- Tags],
    ?assertEqual(accepted, hd(Replies)),
    [?assertMatch({rejected, #'v1_0.error'{}}, R) || R <- tl(Replies)],
    ?assertEqual(1, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% The log has committed the branch when another session commits it again.
xa_commit_on_two_sessions(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    {Connection, Session, Coordinator, LinkPair} = init_xa_with_link_pair(Config),
    ok = declare_qq(LinkPair, QName),
    Sender = attach_sender(Session, rabbitmq_amqp_address:queue(QName)),
    Xid = {1, <<"gtrid">>, <<"bqual">>},
    {ok, TxnId} = amqp10_client:xa_declare_txn(Coordinator, Xid),
    ok = send_txn(Sender, TxnId, <<"m1">>, false),
    {transactional_state, TxnId, accepted} = receive_disposition(<<"m1">>),
    ok = amqp10_client:xa_prepare(Coordinator, TxnId),
    Counters0 = txn_counters(Config),
    {RaName, _} = qq_server_id(Config, QName),
    ok = rpc(Config, sys, suspend, [RaName]),
    Commit = {described, {symbol, <<"rabbitmq:xa-commit">>},
              {list, [{described, {symbol, <<"rabbitmq:xid">>},
                       {list, [{int, 1}, {binary, <<"gtrid">>}, {binary, <<"bqual">>}]}}]}},
    Tag1 = send_control(Coordinator, Commit),
    eventually(?_assertMatch(#{TxnId := #{status := committed}}, txn_log_records(Config))),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Coordinator2} = amqp10_client:attach_coordinator_link_xa_sync(Session2, <<"coordinator 2">>),
    Tag2 = send_control(Coordinator2, Commit),
    ok = rpc(Config, sys, resume, [RaName]),
    ?assertEqual(accepted, receive_control(Tag1)),
    ?assertEqual(accepted, receive_control(Tag2)),
    ?assertMatch(#{transactions_committed_total := 1},
                 diff_counters(txn_counters(Config), Counters0)),
    ?assertEqual(1, message_count(LinkPair, QName)),
    ok = cleanup(Connection, LinkPair, [QName]).

%% A controller that does not request the extension does not get it.
xa_extension_not_offered(Config) ->
    {Connection, _Session, Coordinator} = init_txn(Config),
    Tag = send_control(Coordinator, #'v1_0.declare'{global_id = {described, {symbol, <<"rabbitmq:xid">>},
                                                                {list, [{int, 1}, {binary, <<"g">>}, {binary, <<"b">>}]}}}),
    ?assertMatch({rejected, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_IMPLEMENTED}},
                 receive_control(Tag)),
    ok = close_connection_sync(Connection).

init_xa(Config) ->
    {Connection, Session} = open_session(Config),
    {ok, Coordinator} = amqp10_client:attach_coordinator_link_xa_sync(Session, <<"coordinator">>),
    {Connection, Session, Coordinator}.

init_xa_with_link_pair(Config) ->
    {Connection, Session, Coordinator} = init_xa(Config),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"link pair">>),
    {Connection, Session, Coordinator, LinkPair}.
