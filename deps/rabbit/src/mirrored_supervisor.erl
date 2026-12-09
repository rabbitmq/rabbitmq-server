%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(mirrored_supervisor).

-feature(maybe_expr, enable).

-include_lib("khepri/include/khepri.hrl").
-include("include/rabbit_khepri.hrl").
-include_lib("kernel/include/logger.hrl").
-include("mirrored_supervisor.hrl").

%% Mirrored Supervisor
%% ===================
%%
%% This module implements a new type of supervisor. It acts like a
%% normal supervisor, but at creation time you also provide the name
%% of a process group to join. All the supervisors within the
%% process group act like a single large distributed supervisor:
%%
%% * A process with a given child_id will only exist on one
%%   supervisor within the group.
%%
%% * If one supervisor fails, children may migrate to surviving
%%   supervisors within the group.
%%
%% In almost all cases you will want to use the module name for the
%% process group. Using multiple process groups with the same module
%% name is supported. Having multiple module names for the same
%% process group will lead to undefined behaviour.
%%
%% Motivation
%% ----------
%%
%% Sometimes you have processes which:
%%
%% * Only need to exist once per cluster.
%%
%% * Does not contain much state (or can reconstruct its state easily).
%%
%% * Needs to be restarted elsewhere should it be running on a node
%%   which fails.
%%
%% By creating a mirrored supervisor group with one supervisor on
%% each node, that's what you get.
%%
%%
%% API use
%% -------
%%
%% This is basically the same as for supervisor, except that:
%%
%% 1) start_link(Module, Args) becomes
%%    start_link(Group, Module, Args).
%%
%% 2) start_link({local, Name}, Module, Args) becomes
%%    start_link({local, Name}, Group, Module, Args).
%%
%% 3) start_link({global, Name}, Module, Args) is not available.
%%
%% 4) The restart strategy simple_one_for_one is not available.
%%
%% 5) Khepri is used to hold global state.
%%
%% Internals
%% ---------
%%
%% Each mirrored_supervisor consists of three processes - the overall
%% supervisor, the delegate supervisor and the mirroring server. The
%% overall supervisor supervises the other two processes. Its pid is
%% the one returned from start_link; the pids of the other two
%% processes are effectively hidden in the API.
%%
%% The delegate supervisor is in charge of supervising all the child
%% processes that are added to the supervisor as usual.
%%
%% The mirroring server intercepts calls to the supervisor API
%% (directed at the overall supervisor), does any special handling,
%% and forwards everything to the delegate supervisor.
%%
%% This module implements all three, hence init/1 is somewhat overloaded.
%%
%% The mirroring server creates and joins a process group on
%% startup. It monitors all the existing members of this group, and
%% broadcasts a "hello" message to them so that they can monitor it in
%% turn. When it receives a 'DOWN' message, it checks to see if it's
%% the "first" server in the group and restarts all the child
%% processes from the dead supervisor if so.
%%
%% In the future we might load balance this.
%%
%% Startup is slightly fiddly. The mirroring server needs to know the
%% Pid of the overall supervisor, but we don't have that until it has
%% started. Therefore we set this after the fact. We also start any
%% children we found in Module:init() at this point, since starting
%% children requires knowing the overall supervisor pid.

-define(SUPERVISOR, supervisor2).
-define(GEN_SERVER, gen_server2).
-define(SUP_MODULE, mirrored_supervisor_sups).

%% Periodic reconciliation interval, and a short debounce used to coalesce
%% reconciliations triggered by process group membership changes.
-define(RECONCILE_INTERVAL, 30000).
-define(RECONCILE_DEBOUNCE, 2000).

-export([start_link/3, start_link/4,
         start_child/2, restart_child/2,
         delete_child/2, terminate_child/2, delete_local_child/2,
         which_children/1, count_children/1, check_childspecs/1]).

-behaviour(?GEN_SERVER).

-export([init/1, handle_call/3, handle_info/2, terminate/2, code_change/3,
         handle_cast/2]).

-export([start_internal/2]).
-export([supervisor/1, child/2]).

-record(state, {overall,
                delegate,
                group,
                tx_fun,
                initial_childspecs,
                child_order,
                %% Reference returned by pg:monitor/1 for the group.
                pg_ref,
                %% Whether a debounced, membership-triggered reconciliation is
                %% already scheduled, to coalesce bursts of pg events.
                reconcile_scheduled = false}).

%%--------------------------------------------------------------------------
%% Callback behaviour
%%--------------------------------------------------------------------------

-callback init(Args :: term()) ->
    {ok, {{RestartStrategy :: ?SUPERVISOR:strategy(),
           MaxR :: non_neg_integer(),
           MaxT :: non_neg_integer()},
           [ChildSpec :: ?SUPERVISOR:child_spec()]}}
    | ignore.

%%--------------------------------------------------------------------------
%% Specs
%%--------------------------------------------------------------------------

-type startlink_err() :: {'already_started', pid()} | 'shutdown' | term().
-type startlink_ret() :: {'ok', pid()} | 'ignore' | {'error', startlink_err()}.

-type group_name() :: module().
-type child_id() :: term(). %% supervisor:child_id() is not exported.

-export_type([group_name/0,
              child_id/0]).

-spec start_link(GroupName, Module, Args) -> startlink_ret() when
      GroupName :: group_name(),
      Module :: module(),
      Args :: term().

-spec start_link(SupName, GroupName, Module, Args) ->
                        startlink_ret() when
      SupName :: ?SUPERVISOR:sup_name(),
      GroupName :: group_name(),
      Module :: module(),
      Args :: term().

-spec start_internal(Group, ChildSpecs) -> Result when
      Group :: group_name(),
      ChildSpecs :: [?SUPERVISOR:child_spec()],
      Result :: {'ok', pid()} | {'error', term()}.

%%----------------------------------------------------------------------------

start_link(Group, Mod, Args) ->
    start_link0([], Group, init(Mod, Args)).

start_link({local, SupName}, Group, Mod, Args) ->
    start_link0([{local, SupName}], Group, init(Mod, Args));

start_link({global, _SupName}, _Group, _Mod, _Args) ->
    erlang:error(badarg).

start_link0(Prefix, Group, Init) ->
    case apply(?SUPERVISOR, start_link,
               Prefix ++ [?SUP_MODULE, {overall, Group, Init}]) of
        {ok, Pid} ->
            case try call(Pid, {init, Pid})
                 catch _:Err -> {error, Err}
                 end of
                ok    -> {ok, Pid};
                Other -> Other
            end;
        Other     -> Other
    end.

init(Mod, Args) ->
    _ = pg:start_link(),
    case Mod:init(Args) of
        {ok, {{Bad, _, _}, _ChildSpecs}} when
              Bad =:= simple_one_for_one -> erlang:error(badarg);
        Init                             -> Init
    end.

start_child(Sup, ChildSpec) -> call(Sup, {start_child,  ChildSpec}).
delete_child(Sup, Id)       -> find_call(Sup, Id, {delete_child, Id}).
delete_local_child(Sup, Pid) when is_pid(Pid), node(Pid) =:= node() ->
    call(Sup, {delete_local_child, Pid}).
restart_child(Sup, Id)      -> find_call(Sup, Id, {msg, restart_child, [Id]}).
terminate_child(Sup, Id)    -> find_call(Sup, Id, {msg, terminate_child, [Id]}).
which_children(Sup)         -> fold(which_children, Sup, fun lists:append/2).
count_children(Sup)         -> fold(count_children, Sup, fun add_proplists/2).
check_childspecs(Specs)     -> ?SUPERVISOR:check_childspecs(Specs).

call(Sup, Msg) -> ?GEN_SERVER:call(mirroring(Sup), Msg, infinity).
cast(Sup, Msg) -> with_exit_handler(
                    fun() -> ok end,
                    fun() -> ?GEN_SERVER:cast(mirroring(Sup), Msg) end).

find_call(Sup, Id, Msg) ->
    Group = call(Sup, group),
    case find_mirror(Group, Id) of
        {ok, Mirror} -> call(Mirror, Msg);
        Err -> Err
    end.

find_mirror(Group, Id) ->
    rabbit_db_msup:find_mirror(Group, Id).

fold(FunAtom, Sup, AggFun) ->
    Group = call(Sup, group),
    lists:foldl(AggFun, [],
                [apply(?SUPERVISOR, FunAtom, [D]) ||
                    M <- pg:get_members(Group),
                    D <- [delegate(M)]]).

child(Sup, Id) ->
    case [Pid || {Id1, Pid, _, _} <- ?SUPERVISOR:which_children(Sup),
                 Id1 =:= Id] of
        [Pid] -> Pid;
        [] -> undefined
    end.

delegate(Sup) -> child(Sup, delegate).
mirroring(Sup) -> child(Sup, mirroring).

%%----------------------------------------------------------------------------

start_internal(Group, ChildSpecs) ->
    ?GEN_SERVER:start_link(?MODULE, {Group, ChildSpecs},
                           [{timeout, infinity}]).

%%----------------------------------------------------------------------------

init({Group, ChildSpecs}) ->
    {ok, #state{group              = Group,
                initial_childspecs = ChildSpecs,
                child_order = child_order_from(ChildSpecs)}}.

handle_call({init, Overall}, _From,
            State = #state{overall            = undefined,
                           delegate           = undefined,
                           group              = Group,
                           initial_childspecs = ChildSpecs}) ->
    process_flag(trap_exit, true),
    LockId = mirrored_supervisor_locks:lock(Group),
    maybe_log_lock_acquisition_failure(LockId, Group),
    ok = pg:join(Group, Overall),
    %% Watch group membership so that partitions and heals trigger a prompt
    %% reconciliation instead of waiting for the next periodic tick. This
    %% shrinks the window during which a child runs (and is reported) on more
    %% than one node after a partition heals.
    {PgRef, _} = pg:monitor(Group),
    ?LOG_DEBUG("Mirrored supervisor: initializing, overall supervisor ~tp joined group ~tp", [Overall, Group]),
    Rest = pg:get_members(Group) -- [Overall],
    Nodes = [node(M) || M <- Rest],
    ?LOG_DEBUG("Mirrored supervisor: known group ~tp members: ~tp on nodes ~tp", [Group, Rest, Nodes]),
    %% An empty group is not enough to justify deleting all child records: a
    %% peer's mirroring process may simply not have (re)joined the group yet,
    %% and the records (owned by other nodes) may back children that are still
    %% running cluster-wide. Deleting them here would wipe those children's
    %% records on every node. Only clear the records when this node is the sole
    %% reachable cluster member, i.e. a genuine single-node (re)start; otherwise
    %% leave any genuinely orphaned records to the reconciliation loop.
    case Rest =:= [] andalso rabbit_nodes:list_reachable() =:= [node()] of
        true ->
            %% Logged at info because this wipes the entire child-record roster
            %% for the group. It is expected on a genuine single-node (re)start,
            %% but it is the most destructive operation here, so a wrong wipe
            %% (e.g. a node that transiently sees no peers) should leave a trace
            %% above debug level.
            ?LOG_INFO("Mirrored supervisor: this node is the sole reachable member, deleting all child records for group ~tp", [Group]),
            delete_all(Group);
        false -> ok
    end,
    [begin
         ?GEN_SERVER:cast(mirroring(Pid), {ensure_monitoring, Overall}),
         erlang:monitor(process, Pid)
     end || Pid <- Rest],
    Delegate = delegate(Overall),
    erlang:monitor(process, Delegate),
    State1 = State#state{overall = Overall, delegate = Delegate, pg_ref = PgRef},
    Results = [maybe_start(Group, Overall, Delegate, S) || S <- ChildSpecs],
    mirrored_supervisor_locks:unlock(LockId),
    case errors(Results) of
        []     ->
            erlang:send_after(10000, self(), reconcile),
            {reply, ok, State1};
        Errors -> {stop, {shutdown, Errors}, State1}
    end;

handle_call({start_child, ChildSpec}, _From,
            State = #state{overall  = Overall,
                           delegate = Delegate,
                           group    = Group}) ->
    LockId = mirrored_supervisor_locks:lock(Group),
    maybe_log_lock_acquisition_failure(LockId, Group),
    ?LOG_DEBUG("Mirrored supervisor: asked to consider starting a child, group: ~tp", [Group]),
    Result = case maybe_start(Group, Overall, Delegate, ChildSpec) of
                 already_in_store ->
                     ?LOG_DEBUG("Mirrored supervisor: maybe_start for group ~tp,"
                                      " overall ~p returned 'record already present'", [Group, Overall]),
                     {error, already_present};
                 {already_in_store, Pid} ->
                     ?LOG_DEBUG("Mirrored supervisor: maybe_start for group ~tp,"
                                      " overall ~p returned 'already running: ~tp'", [Group, Overall, Pid]),
                     {error, {already_started, Pid}};
                 Else ->
                     ?LOG_DEBUG("Mirrored supervisor: maybe_start for group ~tp,"
                                      " overall ~tp returned ~tp", [Group, Overall, Else]),
                     Else
             end,
    mirrored_supervisor_locks:unlock(LockId),
    {reply, Result, State};

handle_call({delete_local_child, Pid}, _From,
            State = #state{overall = Overall, delegate = Delegate, group = Group}) ->
    Result = maybe
                 {Id, Pid, _, _} ?= lists:keyfind(Pid, 2, ?SUPERVISOR:which_children(Delegate)),
                 ok ?= ?SUPERVISOR:terminate_child(Delegate, Id),
                 ok ?= rabbit_db_msup:delete_if_owner(Group, Id, Overall),
                 ok ?= ?SUPERVISOR:delete_child(Delegate, Id),
                 ok
             else
                 false -> ok;
                 {error, not_found} -> ok;
                 Error -> Error
             end,
    {reply, Result, State};

handle_call({delete_child, Id}, _From, State = #state{delegate = Delegate,
                                                      group    = Group}) ->
    {reply, stop(Group, Delegate, Id), State};

handle_call({msg, F, A}, _From, State = #state{delegate = Delegate}) ->
    {reply, apply(?SUPERVISOR, F, [Delegate | A]), State};

handle_call(group, _From, State = #state{group = Group}) ->
    {reply, Group, State};

handle_call(Msg, _From, State) ->
    {stop, {unexpected_call, Msg}, State}.

handle_cast({ensure_monitoring, Pid}, State) ->
    erlang:monitor(process, Pid),
    {noreply, State};

handle_cast({die, Reason}, State = #state{group = Group}) ->
    _ = tell_all_peers_to_die(Group, Reason),
    {stop, Reason, State};

handle_cast(Msg, State) ->
    {stop, {unexpected_cast, Msg}, State}.

handle_info({'DOWN', _Ref, process, Pid, Reason},
            State = #state{delegate = Pid, group = Group}) ->
    %% Since the delegate is temporary, its death won't cause us to
    %% die. Since the overall supervisor kills processes in reverse
    %% order when shutting down "from above" and we started after the
    %% delegate, if we see the delegate die then that means it died
    %% "from below" i.e. due to the behaviour of its children, not
    %% because the whole app was being torn down.
    %%
    %% Therefore if we get here we know we need to cause the entire
    %% mirrored sup to shut down, not just fail over.
    _ = tell_all_peers_to_die(Group, Reason),
    {stop, Reason, State};

handle_info({'DOWN', _Ref, process, Pid, _Reason},
            State = #state{delegate = Delegate,
                           group    = Group,
                           overall  = O,
                           child_order = ChildOrder}) ->
    %% A peer mirroring process went down. If we sort first in the group, take
    %% over its children. This touches Khepri, which can be temporarily
    %% unavailable, for example during the leader election triggered by the
    %% very partition that caused this 'DOWN'. We must not crash here: crashing
    %% restarts the mirroring process and, on repeated failures, exhausts the
    %% supervisor's restart intensity and tears down the whole group. Instead
    %% we log and let the periodic reconciliation loop take over the orphaned
    %% children once Khepri is reachable again.
    %%
    %% No guarantee pg will have received the DOWN before us.
    try
        case lists:sort(pg:get_members(Group)) -- [Pid] of
            [O | _] ->
                case partition_status() of
                    {true, _, _} ->
                        %% We are in a minority partition. We must not take over
                        %% the children (the majority side owns them), and we
                        %% cannot: update_all writes to Khepri, which has no
                        %% quorum here, so it would block this process until it
                        %% times out - stalling every other message, including
                        %% the reconciliation that is supposed to stop our local
                        %% children. Skip the failover; reconciliation handles
                        %% the minority case.
                        ok;
                    {false, _, _} ->
                        case update_all(O, Pid) of
                            ChildSpecs when is_list(ChildSpecs) ->
                                Results = [start(Delegate, ChildSpec)
                                           || ChildSpec <- restore_child_order(
                                                             ChildSpecs, ChildOrder)],
                                case errors(Results) of
                                    [] when ChildSpecs =/= [] ->
                                        %% Log a successful failover: this is a
                                        %% rare, high-consequence event (a peer
                                        %% died and this node re-homed and started
                                        %% its children). The failure branches are
                                        %% already logged; without this the
                                        %% success case was silent.
                                        ?LOG_INFO("Mirrored supervisor: failover in group ~tp re-homed and started ~b child(ren) from dead peer on node ~tp",
                                                  [Group, length(ChildSpecs), node(Pid)]);
                                    []     -> ok;
                                    Errors ->
                                        ?LOG_WARNING("Mirrored supervisor: failover in group ~tp could not start some children, reconciliation will retry: ~tp",
                                                     [Group, Errors])
                                end;
                            {error, UpdateError} ->
                                ?LOG_WARNING("Mirrored supervisor: failover in group ~tp failed (~tp), reconciliation will retry",
                                             [Group, UpdateError])
                        end
                end;
            _ ->
                ok
        end
    catch
        Class:CatchReason:Stacktrace ->
            ?LOG_WARNING("Mirrored supervisor: failover in group ~tp raised ~tp:~tp, reconciliation will retry~n~tp",
                         [Group, Class, CatchReason, Stacktrace])
    end,
    {noreply, State};

handle_info(reconcile, State = #state{overall  = Overall,
                                      delegate = Delegate,
                                      group    = Group}) when Overall =/= undefined ->
    reconcile_children(Group, Overall, Delegate),
    erlang:send_after(?RECONCILE_INTERVAL, self(), reconcile),
    {noreply, State};

%% A debounced reconciliation triggered by a group membership change. Unlike
%% the periodic 'reconcile' it does not reschedule the periodic timer; it just
%% reconciles once and clears the debounce flag.
handle_info(reconcile_now, State = #state{overall  = Overall,
                                          delegate = Delegate,
                                          group    = Group}) when Overall =/= undefined ->
    reconcile_children(Group, Overall, Delegate),
    {noreply, State#state{reconcile_scheduled = false}};

%% Group membership changed (a peer joined on partition heal, or left on
%% partition). Schedule a single debounced reconciliation so that the minority
%% side sheds its children promptly and the majority side stops any duplicate
%% it has taken over, instead of waiting for the next periodic tick.
handle_info({PgRef, Event, _Group, _Pids},
            State = #state{pg_ref = PgRef, overall = Overall,
                           reconcile_scheduled = Scheduled})
  when (Event =:= join orelse Event =:= leave) ->
    case Overall =/= undefined andalso not Scheduled of
        true ->
            erlang:send_after(?RECONCILE_DEBOUNCE, self(), reconcile_now),
            {noreply, State#state{reconcile_scheduled = true}};
        false ->
            {noreply, State}
    end;

handle_info(Info, State) ->
    {stop, {unexpected_info, Info}, State}.

%% Determine whether this node is in a minority partition, along with the
%% reachable and total cluster member counts (for logging). A strict majority
%% of cluster members must be reachable; clusters smaller than three members
%% never qualify, since they cannot establish a majority. On an even split
%% (for example 2|2 of four nodes) neither side reaches the majority, so both
%% sides treat themselves as minority and stop their children. These counts
%% come from Erlang distribution and the locally-known cluster membership, both
%% of which stay available on a partitioned node (unlike Khepri writes).
partition_status() ->
    TotalSize = length(rabbit_nodes:list_members()),
    ReachableCount = length(rabbit_nodes:list_reachable()),
    IsMinority = (TotalSize >= 3) andalso (ReachableCount < (TotalSize div 2) + 1),
    {IsMinority, ReachableCount, TotalSize}.

reconcile_children(Group, Overall, Delegate) ->
    %% This runs periodically on every node, so it must tolerate Khepri being
    %% temporarily unavailable (for example during a leader election or a
    %% partition), which is precisely when this code is most needed. Any error
    %% is logged and swallowed; the next reconcile tick retries.
    try
        do_reconcile_children(Group, Overall, Delegate)
    catch
        Class:Reason:Stacktrace ->
            ?LOG_WARNING("Mirrored supervisor: reconciliation of group ~tp failed, will retry on the next tick: ~tp:~tp~n~tp",
                         [Group, Class, Reason, Stacktrace]),
            ok
    end.

do_reconcile_children(Group, Overall, Delegate) ->
    Children = ?SUPERVISOR:which_children(Delegate),
    RunningIds = [Id || {Id, Pid, _, _} <- Children, is_pid(Pid)],
    {IsMinority, ReachableCount, TotalSize} = partition_status(),
    case IsMinority of
        true ->
            lists:foreach(
              fun(Id) ->
                      ?LOG_WARNING("Mirrored supervisor: node is in a minority partition (~tp/~tp nodes reachable), stopping local instance of child ~tp in group ~tp",
                                   [ReachableCount, TotalSize, Id, Group]),
                      _ = try ?SUPERVISOR:terminate_child(Delegate, Id) catch _:_ -> ok end,
                      try ?SUPERVISOR:delete_child(Delegate, Id) catch _:_ -> ok end
              end, RunningIds);
        false ->
            lists:foreach(
              fun(Id) ->
                      case rabbit_db_msup:find_mirror(Group, Id) of
                          {ok, Owner} when Owner =/= Overall ->
                              ?LOG_WARNING("Mirrored supervisor: child ~tp in group ~tp is owned by another node ~tp (we are ~tp), stopping local instance",
                                           [Id, Group, node(Owner), node()]),
                              _ = try ?SUPERVISOR:terminate_child(Delegate, Id) catch _:_ -> ok end,
                              try ?SUPERVISOR:delete_child(Delegate, Id) catch _:_ -> ok end;
                          _ ->
                              ok
                      end
              end, RunningIds),
            %% Restart children we own but are not running, then reclaim those
            %% owned by dead or unreachable nodes.
            restart_owned_children(Group, Overall, Delegate, RunningIds),
            reclaim_orphans(Group, Overall, Delegate)
    end.

%% Reads all child spec records for the group from the store, as {Path, Record}
%% pairs. The #if_data_matches condition restricts the results to this group, so
%% the key's group element is always Group.
group_childspecs(Group) ->
    Pattern = #mirrored_sup_childspec{key = {Group, '_'}, _ = '_'},
    Conditions = [?KHEPRI_WILDCARD_STAR_STAR, #if_data_matches{pattern = Pattern}],
    PathPattern = rabbit_db_msup:khepri_mirrored_supervisor_path(
                    ?KHEPRI_WILDCARD_STAR,
                    #if_all{conditions = Conditions}),
    case rabbit_khepri:get_many(PathPattern) of
        {ok, Map} ->
            [{Path, S} || {Path, S} <- maps:to_list(Map),
                          is_record(S, mirrored_sup_childspec)];
        _ ->
            []
    end.

%% Ensure every child this node owns in the store is actually running locally.
%% A node can own a child without running it after it has left a minority
%% partition: while in the minority it stopped its children but could not give
%% up ownership in the store (it has no quorum), and if no majority node
%% reclaimed them before the partition healed, the owner is alive again so they
%% are not orphans and would otherwise never be restarted.
restart_owned_children(Group, Overall, Delegate, RunningIds) ->
    lists:foreach(
      fun({_Path, #mirrored_sup_childspec{mirroring_pid = OwnerPid,
                                          childspec = ChildSpec,
                                          key = {_, Id}}}) ->
              case OwnerPid =:= Overall andalso not lists:member(Id, RunningIds) of
                  true ->
                      ?LOG_NOTICE("Mirrored supervisor: restarting child ~tp in group ~tp which this node owns but is not running locally",
                                  [Id, Group]),
                      _ = try ?SUPERVISOR:start_child(Delegate, ChildSpec) catch _:_ -> ok end,
                      ok;
                  false ->
                      ok
              end
      end, group_childspecs(Group)).

reclaim_orphans(Group, Overall, Delegate) ->
    ActiveMembers = pg:get_members(Group),
    case lists:sort(ActiveMembers) of
        [Overall | _] ->
            lists:foreach(
              fun({Path, #mirrored_sup_childspec{mirroring_pid = OwnerPid,
                                                 childspec = ChildSpec,
                                                 key = {_, Id}} = S0}) ->
                  maybe
                      false ?= lists:member(OwnerPid, ActiveMembers),
                      ?LOG_NOTICE("Mirrored supervisor: reclaiming orphan child ~tp in group ~tp (previous owner ~tp was dead/unreachable)",
                                  [Id, Group, OwnerPid]),
                      NewS = S0#mirrored_sup_childspec{mirroring_pid = Overall},
                      ok ?= rabbit_khepri:put(Path, NewS),
                      try ?SUPERVISOR:start_child(Delegate, ChildSpec) catch _:_ -> ok end
                  else
                      _ -> ok
                  end
              end, group_childspecs(Group));
        _ ->
            ok
    end.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%----------------------------------------------------------------------------

tell_all_peers_to_die(Group, Reason) ->
    [cast(P, {die, Reason}) || P <- pg:get_members(Group) -- [self()]].

maybe_start(Group, Overall, Delegate, ChildSpec) ->
    ?LOG_DEBUG("Mirrored supervisor: asked to consider starting, group: ~tp",
                     [Group]),
    try check_start(Group, Overall, Delegate, ChildSpec) of
        start      ->
            ?LOG_DEBUG("Mirrored supervisor: check_start for group ~tp,"
                             " overall ~tp returned 'do start'", [Group, Overall]),
            start(Delegate, ChildSpec);
        undefined  ->
            ?LOG_DEBUG("Mirrored supervisor: check_start for group ~tp,"
                             " overall ~tp returned 'undefined'", [Group, Overall]),
            already_in_store;
        Pid ->
            ?LOG_DEBUG("Mirrored supervisor: check_start for group ~tp,"
                             " overall ~tp returned 'already running (~tp)'",
                             [Group, Overall, Pid]),
            {already_in_store, Pid}
    catch
        %% If we are torn down while in the transaction...
        {error, E} -> {error, E}
    end.

check_start(Group, Overall, Delegate, ChildSpec) ->
    Id = id(ChildSpec),
    ?LOG_DEBUG("Mirrored supervisor: check_start for group ~tp, id: ~tp, "
                     "overall: ~tp", [Group, Id, Overall]),
    case rabbit_db_msup:create_or_update(Group, Overall, Delegate, ChildSpec, Id) of
        Delegate0 when is_pid(Delegate0) ->
            child(Delegate0, Id);
        Other ->
            Other
    end.

supervisor(Pid) -> with_exit_handler(fun() -> dead end,
                                     fun() -> delegate(Pid) end).

start(Delegate, ChildSpec) ->
    apply(?SUPERVISOR, start_child, [Delegate, ChildSpec]).

stop(Group, Delegate, Id) ->
    try check_stop(Group, Delegate, Id) of
        deleted    -> apply(?SUPERVISOR, delete_child, [Delegate, Id]);
        running    -> {error, running}
    catch
        {error, E} -> {error, E}
    end.

check_stop(Group, Delegate, Id) ->
    case child(Delegate, Id) of
        undefined ->
            rabbit_db_msup:delete(Group, Id),
            deleted;
        _ ->
            running
    end.

id({Id, _, _, _, _, _}) -> Id.

update_all(Overall, OldOverall) ->
    rabbit_db_msup:update_all(Overall, OldOverall).

delete_all(Group) ->
    rabbit_db_msup:delete_all(Group).

errors(Results) -> [E || {error, E} <- Results].

%%----------------------------------------------------------------------------

with_exit_handler(Handler, Thunk) ->
    try
        Thunk()
    catch
        exit:{R, _} when R =:= noproc; R =:= nodedown;
                         R =:= normal; R =:= shutdown ->
            Handler();
        exit:{{R, _}, _} when R =:= nodedown; R =:= shutdown ->
            Handler()
    end.

add_proplists(P1, P2) ->
    add_proplists(lists:keysort(1, P1), lists:keysort(1, P2), []).
add_proplists([], P2, Acc) -> P2 ++ Acc;
add_proplists(P1, [], Acc) -> P1 ++ Acc;
add_proplists([{K, V1} | P1], [{K, V2} | P2], Acc) ->
    add_proplists(P1, P2, [{K, V1 + V2} | Acc]);
add_proplists([{K1, _} = KV | P1], [{K2, _} | _] = P2, Acc) when K1 < K2 ->
    add_proplists(P1, P2, [KV | Acc]);
add_proplists(P1, [KV | P2], Acc) ->
    add_proplists(P1, P2, [KV | Acc]).

child_order_from(ChildSpecs) ->
    lists:zipwith(fun(C, N) ->
                          {id(C), N}
                  end, ChildSpecs, lists:seq(1, length(ChildSpecs))).

restore_child_order(ChildSpecs, ChildOrder) ->
    lists:sort(fun(A, B) ->
                       proplists:get_value(id(A), ChildOrder)
                           < proplists:get_value(id(B), ChildOrder)
               end, ChildSpecs).

maybe_log_lock_acquisition_failure(undefined = _LockId, Group) ->
    ?LOG_WARNING("Mirrored supervisor: could not acquire lock for group ~ts", [Group]);
maybe_log_lock_acquisition_failure(_, _) ->
    ok.
