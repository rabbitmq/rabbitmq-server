
-define(STREAM_COORDINATOR_STARTUP, {stream_coordinator_startup, self()}).
-define(TICK_TIMEOUT, 30000).
-define(RESTART_TIMEOUT, 1000).
-define(PHASE_RETRY_TIMEOUT, 10000).
-define(CMD_TIMEOUT, 30000).
-define(RA_SYSTEM, coordination).
-define(RPC_TIMEOUT, 1000).
%% v8+: delay before retrying a transiently failed member action, applied by
%% the state machine via the retry_reconcile timer rather than by sleeping in
%% the worker. Node-down failures wait for {nodeup, _} instead of a timer.
-define(ACTION_RETRY_SHORT_MS, 5000).
%% v8+: deterministic jitter added to the short retry delay so members that
%% failed at the same instant (e.g. all replicas of streams whose writer node
%% went down) do not all wake and retry on the same reconcile - which produces
%% a synchronised thundering herd. Spread is [SHORT, SHORT + JITTER).
-define(ACTION_RETRY_JITTER_MS, 5000).

-type stream_id() :: string().
-type stream() :: #{conf := osiris:config(),
                    atom() => term()}.
-type monitor_role() :: member | listener | disconnected_listener.
-type queue_ref() :: rabbit_types:r(queue).
-type tail() :: {osiris:epoch(), osiris:offset()} | empty.

-record(member,
        {state = {down, 0} :: {down, osiris:epoch()}
                              | {stopped, osiris:epoch(), tail()}
                              | {ready, osiris:epoch()}
                              %% when a replica disconnects
                              | {running | disconnected, osiris:epoch(), pid()}
                              | deleted,
         role :: {writer | replica, osiris:epoch()},
         preferred = false :: term(),
         %% the currently running action, if any.
         %% {sleeping, RetryAtMs} (v8+) parks a member whose action failed
         %% transiently until the system time RetryAtMs, at which point the
         %% retry_reconcile timer clears it and evaluate_stream re-drives it.
         %% {sleeping, nodeup} (v8+) parks a member whose action failed because
         %% its node is down; it is re-driven by the {nodeup, Node} command
         %% (backstopped by fail_active_actions on leader change).
         current :: undefined |
                    {updating |
                     stopping |
                     starting |
                     deleting, ra:index()} |
                    {sleeping, nodeup | non_neg_integer()},
         %% record the "current" config used
         conf :: undefined | osiris:config(),
         target = running :: running | stopped | deleted,
         %% v10+: must remain the last field, see `member_from_v9/1`.
         last_running_epoch :: undefined | osiris:epoch()}).

%% member lifecycle:
%% down(epoch) ->
%% stopped(epoch, tail) ->
%% ready(epoch+1) ->
%% running(epoch+1) | disconnected(epoch+1) ->
%% deleted

-type from() :: {pid(), reference()}.

-record(stream, {id :: stream_id(),
                 epoch = 0 :: osiris:epoch(),
                 queue_ref :: queue_ref(),
                 conf :: osiris:config(),
                 nodes :: [node()],
                 members = #{} :: #{node() := #member{}},
                 listeners = #{} :: #{pid() | %% v0 & v1
                                      {pid(), leader | member} %% v2
                                      := LeaderPid :: undefined | pid() |
                                         {node(), LocalPid :: undefined | pid()}},
                 reply_to :: undefined | from(),
                 mnesia = {updated, 0} :: {updated | updating, osiris:epoch()},
                 target = running :: running | deleted
                }).

-record(rabbit_stream_coordinator,
        {streams = #{} :: #{stream_id() => #stream{}},
         monitors = #{} :: #{pid() => {stream_id() | %% v0 & v1
                                       #{stream_id() => ok}, %% v2
                                       monitor_role()} |
                                       sac %% before v7
                            },
         %% not used as of v2
         listeners = #{} :: undefined | #{stream_id() =>
                                          #{pid() := queue_ref()}},
         single_active_consumer = undefined :: undefined |
                                               rabbit_stream_sac_coordinator_v4:state() |
                                               rabbit_stream_sac_coordinator:state(),
         %% v8+: parked member actions awaiting retry, a gb_trees ordered by
         %% {RetryAtMs, StreamId, Node} so the earliest retry is the smallest
         %% key; undefined in states written before v8 (normalised on read).
         parked = undefined :: undefined | gb_trees:tree()}).
