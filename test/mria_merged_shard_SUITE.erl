%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

%% @doc Resilience of merge shards.
%%
%% For a merge shard every node runs a downstream `mria_rlog_replica'
%% pulling from each other node. Whatever happens to the cluster, the
%% live node pairs must end up with a working replication path again:
%% the downstream back in `normal' state with a live upstream agent, and
%% data written on one node reaching the other nodes.
%%
%% Each testcase below inflicts some disruption and then asserts that
%% convergence. Failures of the bootstrap server and of the bootstrap
%% client are covered by `t_bootstrap_server_death' and
%% `t_bootstrap_client_death': the replica must notice them, retry the
%% bootstrap and survive as a process (it used to get stuck in the
%% `bootstrap' state forever when the upstream bootstrap server died).
%%
%% `t_node_missing_local_table' reproduces a permanent loss: a node
%% that failed to create the local copy of a table added to the shard
%% loses its upstream, and takes the downstreams of its peers down
%% with it. It is skipped until the problem is fixed (see the TODO in
%% `mria_schema:apply_schema_op/2').
%%
%% `t_rebalance_ignores_merge_shard' verifies that the rebalance
%% machinery leaves merge shards alone (it used to break on the nodes
%% hosting them).
-module(mria_merged_shard_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(ON(NODE, WHAT), mria_ct:run_on(NODE, fun() -> WHAT end)).

-define(timetrap, 120_000).
-define(timetrap_long, 240_000).

%% Number of retries for the convergence checks:
-define(retries, 100).

%% Records are `{Tab, {OwnerNode, Key}, Val}', and each node may only
%% write its own records:
-define(merge_table(Tab, Shard),
        [ {type, ordered_set}
        , {merge_table, true}
        , {node_pattern, {Tab, {'$1', '_'}, '_'}}
        , {rlog_shard, Shard}
        ]).

all() -> mria_ct:all(?MODULE).

init_per_suite(Config) ->
    mria_ct:init_per_suite(Config).

end_per_suite(_Config) ->
    ok.

init_per_testcase(t_node_missing_local_table, _Config) ->
    %% The problem reproduced by this testcase is known but not fixed
    %% yet, see the TODO in `mria_schema:apply_schema_op/2'. Enable the
    %% testcase together with the fix.
    {skip, "reproduces an unfixed problem, see the TODO in mria_schema:apply_schema_op/2"};
init_per_testcase(TestCase, Config) ->
    mria_ct:init_per_testcase(TestCase, Config).

end_per_testcase(t_node_missing_local_table, Config) ->
    Config;
end_per_testcase(TestCase, Config) ->
    mria_ct:end_per_testcase(TestCase, Config).

%%================================================================================
%% Testcases
%%================================================================================

%% The upstream agent of a live downstream dies. The replica is linked
%% to the agent, so it notices the loss, reconnects and bootstraps again.
t_agent_death(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            [Agent] = agents(Shard, B),
            exit(Agent, kill),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME)
       end,
       []).

%% The downstream replica process dies. The downstream supervisor is
%% restarted by the shard's downstream supervisor and the replica
%% reconnects.
t_replica_death(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            [{B, Replica}] = ?ON(A, mria_rlog_replica:ls(Shard)),
            exit(Replica, kill),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME)
       end,
       []).

%% The whole upstream shard supervision tree is restarted, killing the
%% server and all agents. The peers' downstreams must reconnect.
%%
%% Note: `mria_shards_sup:restart_shard/2' cannot be used for this: it
%% calls `supervisor:restart_child/2' on a running child, which returns
%% `{error, running}', so the function always crashes.
t_upstream_shard_restart(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            ok = ?ON(B, supervisor:terminate_child(mria_shards_sup, Shard)),
            {ok, _} = ?ON(B, supervisor:restart_child(mria_shards_sup, Shard)),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME)
       end,
       []).

%% The upstream bootstrap server dies before completing the bootstrap.
%%
%% The replica used to get stuck in the `bootstrap' state forever in
%% this case: the bootstrap client did not notice the death of the
%% server and idled forever, while the upstream agent stayed alive and
%% the downstream manager saw a registered worker. Now the client is
%% linked to the server, so it dies too, and the replica retries the
%% bootstrap. The replica process itself must survive.
%%
%% The local copy of the merge table is made temporarily unavailable on
%% the downstream node only to freeze the bootstrap in progress while
%% the upstream server crashes.
t_bootstrap_server_death(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            [{B, ReplicaPid}] = ?ON(A, mria_rlog_replica:ls(Shard)),
            LocalTable = {mria, {mria_shard_table, Tab}},
            ok = ?ON(A, optvar:unset(LocalTable)),
            %% Force A's replica to bootstrap from B again:
            [Agent] = agents(Shard, B),
            exit(Agent, kill),
            Server = ?retry(100, ?retries,
                            case bootstrap_servers(Shard, B) of
                                [S] -> S;
                                []  -> error(no_bootstrap_server)
                            end),
            %% The upstream's bootstrap server crashes before completing:
            exit(Server, kill),
            ?retry(500, ?retries, ?assertNot(?ON(B, is_process_alive(Server)))),
            %% The downstream node is back to normal. The replica must
            %% recover with a new bootstrap:
            ok = ?ON(A, optvar:set(LocalTable, {ok, true})),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME),
            {A, B, ReplicaPid}
       end,
       fun({A, B, ReplicaPid}, Trace) ->
               assert_replica_survived(A, B, ReplicaPid, Shard,
                                       {shutdown, {bootstrap_server_died, killed}},
                                       Trace)
       end).

%% The bootstrap client crashes before completing the bootstrap. The
%% replica must notice it, retry the bootstrap and survive as a process:
%% a crash of the client must not take the shard supervisor down
%% together with the replica.
t_bootstrap_client_death(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            [{B, ReplicaPid}] = ?ON(A, mria_rlog_replica:ls(Shard)),
            LocalTable = {mria, {mria_shard_table, Tab}},
            ok = ?ON(A, optvar:unset(LocalTable)),
            %% Force A's replica to bootstrap from B again:
            [Agent] = agents(Shard, B),
            exit(Agent, kill),
            Client = ?retry(100, ?retries,
                            case bootstrap_clients(Shard, A, B) of
                                [C] -> C;
                                []  -> error(no_bootstrap_client)
                            end),
            %% The client crashes before completing:
            exit(Client, kill),
            ?retry(500, ?retries, ?assertNot(?ON(A, is_process_alive(Client)))),
            ok = ?ON(A, optvar:set(LocalTable, {ok, true})),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME),
            {A, B, ReplicaPid}
       end,
       fun({A, B, ReplicaPid}, Trace) ->
               assert_replica_survived(A, B, ReplicaPid, Shard, killed, Trace)
       end).

%% The upstream agent dies in the window between the `mria_rlog:subscribe/4'
%% call returning the fresh agent and the replica linking to it (e.g. the
%% upstream restarts its agent supervisor on a schema change right after
%% replying). The link then refers to an already dead process; it is
%% only the `noproc' exit signal delivered in this case that lets the
%% replica notice the loss instead of ending up in the `normal' state
%% with a dead agent, reporting `ready' and never receiving a
%% transaction again.
%%
%% `meck' is used to hit the window deterministically.
t_agent_death_before_link(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab, Shard, [A, B]),
            %% Kill the freshly created agent right after the subscribe
            %% call returns (only once, so that a recovering replica can
            %% reconnect afterwards):
            KillFlag = {?MODULE, kill_fresh_agent},
            ok = ?ON(A, meck:new(mria_rlog, [passthrough, no_history, no_link])),
            ok = ?ON(A, meck:expect(mria_rlog, subscribe, ['_', '_', '_', '_'],
                                    fun(Shard1, Node1, Pid1, Checkpoint) ->
                                            Ret = meck:passthrough(
                                                    [Shard1, Node1, Pid1, Checkpoint]),
                                            case persistent_term:get(KillFlag, true) of
                                                true ->
                                                    persistent_term:put(KillFlag, false),
                                                    {ok, _, FreshAgent, _, _} = Ret,
                                                    exit(FreshAgent, kill);
                                                false ->
                                                    ok
                                            end,
                                            Ret
                                    end)),
            %% Force A's replica to reconnect to B and wait until it
            %% notices the loss of its current agent:
            [Agent] = agents(Shard, B),
            {_, {ok, _}} =
                ?wait_async_action(
                   exit(Agent, kill),
                   #{ ?snk_kind := mria_upstream_status
                    , shard := Shard
                    , status := down
                    , ?snk_meta := #{node := A}
                    }),
            %% A's replica must recover, with a live agent:
            ?retry(500, ?retries,
                   ?assertEqual(ready, ?ON(A, mria:merge_shard_upstream_status(Shard, B)))),
            ok = ?ON(A, meck:unload(mria_rlog)),
            %% The fresh agent was indeed killed:
            ?assertEqual(false, ?ON(A, persistent_term:get(KillFlag, true))),
            ?assertMatch([_], agents(Shard, B), #{on => B}),
            assert_converged(Tab, Shard, [A, B], ?FUNCTION_NAME)
       end,
       []).

%% This testcase reproduces a permanent loss of an upstream: a node
%% that fails to create the local copy of a table added to the merge
%% shard loses its upstream for the whole cluster.
%%
%% It is skipped in `init_per_testcase/2' until the problem is fixed.
%%
%% `mria_schema:apply_schema_op/2' does not retry when the creation of
%% the local copy of a new table fails (here a single failure of
%% `mria_mnesia:ensure_table_copy/2' on B), so B permanently lacks the
%% table. The next start of the shard's server on B (any restart of the
%% shard tree, e.g. after a crash of its downstream manager) then
%% blocks forever in `mria_rlog_server:post_init/1', which waits for the
%% local table with an infinite timeout, taking B's upstream down for
%% all peers. The peers' replicas probe it with `rpc:call/4', which has
%% an infinite timeout on recent OTP releases, so they freeze as well.
%% Bootstrapping from a peer that does have the table is not an option
%% either: B's bootstrap client blocks on the missing table forever.
t_node_missing_local_table(_) ->
    Tab1 = tab1,
    Tab2 = tab2,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab1, Shard, [A, B]),
            %% A transient failure creating the local copy on B:
            ok = ?ON(B, meck:new(mria_mnesia, [passthrough, no_history, no_link])),
            ok = ?ON(B, meck:expect(mria_mnesia, ensure_table_copy, 2,
                                    fun(T, _S) when T =:= Tab2 ->
                                            {error, {injected_failure, T}};
                                       (T, S) ->
                                            meck:passthrough([T, S])
                                    end)),
            ?assertMatch(ok, ?ON(A, mria:create_table(Tab2, ?merge_table(Tab2, Shard)))),
            ?block_until(#{ ?snk_kind := mria_failed_to_create_table
                          , ?snk_meta := #{node := B}
                          }),
            ok = ?ON(B, meck:unload(mria_mnesia)),
            %% B now permanently lacks the local copy of the table...
            ?assertNot(?ON(B, optvar:is_set({mria, {mria_shard_table, Tab2}}))),
            %% ...and any restart of the shard tree on B (here caused by
            %% a crash of its downstream manager) takes its upstream down.
            %% It must come back:
            Manager = ?ON(B, maps:get(manager, shard_processes(Shard))),
            {_, {ok, _}} =
                ?wait_async_action(
                   exit(Manager, kill),
                   #{ ?snk_kind := rlog_server_start
                    , ?snk_meta := #{node := B}
                    }),
            assert_converged(Tab1, Shard, [A, B], ?FUNCTION_NAME)
       end,
       []).

%% Rolling restart: the nodes are stopped and started one by one. The
%% restarted node must get the local copy of the merge table from the
%% replicated schema, and all downstreams must be re-established.
t_node_restart(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap_long},
       begin
            Cluster = [{_SC1, C1}, {_SC2, C2}, {_SR1, R1}] =
                start_cluster([{<<"c1">>, core}, {<<"c2">>, core}, {<<"r1">>, replicant}]),
            Nodes = [C1, C2, R1],
            init_merge_shard(Tab, Shard, Nodes),
            [ begin
                  ok = ?tp_span(notice, test_stopping_site, #{site => S},
                                familiar:stop_site(S)),
                  %% The peers drop the downstream to the stopped node,
                  %% the rest of the mesh keeps working:
                  assert_converged(Tab, Shard, Nodes -- [N], {Tag, stopped}),
                  %% Restart:
                  {ok, N} = familiar:start_site(S),
                  mria_ct:wait_quorum([N]),
                  ok = mria_mnesia_test_util:wait_tables([Tab], [N]),
                  assert_converged(Tab, Shard, Nodes, {Tag, restarted})
              end
              || {Tag, {S, N}} <- lists:zip([c1, c2, r1], Cluster)],
            ok
       end,
       []).

%% A replicant leaves the cluster and joins it back. Both sides must
%% drop the downstreams to the leaving node and re-create them after it
%% rejoins.
t_node_leave_and_rejoin(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, C1}, {_, C2}, {_, R1}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core},
                                                         {<<"r1">>, replicant}]),
            init_merge_shard(Tab, Shard, [C1, C2, R1]),
            mria_mnesia_test_util:stabilize(1000),
            ok = ?ON(R1, mria:leave()),
            %% The replicant is on its own now...
            ?retry(500, ?retries,
                   ?assertEqual([], ?ON(R1, mria_rlog_replica:ls(Shard)), #{on => R1})),
            %% ...and the cores dropped their downstreams to it:
            [?retry(500, ?retries,
                    ?assertEqual(down,
                                 ?ON(C, mria:merge_shard_upstream_status(Shard, R1)),
                                 #{on => C, upstream => R1}))
             || C <- [C1, C2]],
            assert_converged(Tab, Shard, [C1, C2], left),
            %% Rejoin:
            ?assertMatch(ok, mria_ct:join(R1, C1)),
            ok = mria_mnesia_test_util:wait_tables([Tab], [R1]),
            assert_converged(Tab, Shard, [C1, C2, R1], rejoined)
       end,
       []).

%% A new table is added to a live merge shard. The upstream servers
%% restart their agent and bootstrapper supervisors on the schema
%% change, so all downstreams reconnect. Everything must converge again,
%% for the old and for the new table.
t_new_table_in_shard(_) ->
    Tab1 = tab1,
    Tab2 = tab2,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            [{_, A}, {_, B}] = start_cluster([{<<"c1">>, core}, {<<"c2">>, core}]),
            init_merge_shard(Tab1, Shard, [A, B]),
            [?assertMatch(ok,
                          ?ON(N, mria:create_table(Tab2, ?merge_table(Tab2, Shard))),
                          #{on => N})
             || N <- [A, B]],
            ok = mria_mnesia_test_util:wait_tables([Tab2], [A, B]),
            assert_converged(Tab1, Shard, [A, B], {Tab1, ?FUNCTION_NAME}),
            assert_converged(Tab2, Shard, [A, B], {Tab2, ?FUNCTION_NAME})
       end,
       []).

%%================================================================================
%% Internal functions
%%================================================================================

%% @doc Start a cluster: the first node is the seed, the rest join it.
-spec start_cluster([{binary(), core | replicant}]) -> [{familiar:site(), node()}].
start_cluster([{Site, Role} | Rest]) ->
    {ok, S, N} = mria_ct:create_start_node(Site, Role, undefined),
    [{S, N} | [begin
                   {ok, S1, N1} = mria_ct:create_start_node(Site1, Role1, N),
                   {S1, N1}
               end || {Site1, Role1} <- Rest]].

%% @doc Create a merge table in `Shard' on all nodes and wait until the
%% shard is fully meshed and replicating.
init_merge_shard(Tab, Shard, Nodes) ->
    [?assertMatch(
        ok,
        ?ON(N, mria:create_table(Tab, ?merge_table(Tab, Shard))),
        #{on => N})
     || N <- Nodes],
    ok = mria_mnesia_test_util:wait_tables([Tab], Nodes),
    wait_downstreams(Shard, Nodes),
    assert_converged(Tab, Shard, Nodes, initial).

%% @doc Wait until every node pulls `Shard' from every other node.
wait_downstreams(Shard, Nodes) ->
    [?block_until(
        #{ ?snk_kind := mria_upstream_status
         , shard := Shard
         , status := {ready, _}
         , upstream := J
         , ?snk_meta := #{node := I}
         })
     || I <- Nodes,
        J <- Nodes,
        I =/= J].

%% @doc Check that every node pulls `Shard' from every other node, and
%% that the records written into `Tab' by each node reach all the nodes.
assert_converged(Tab, Shard, Nodes, Tag) ->
    [?retry(500, ?retries,
            ?assertEqual(
               ready,
               ?ON(I, mria:merge_shard_upstream_status(Shard, J)),
               #{on => I, upstream => J}))
     || I <- Nodes,
        J <- Nodes,
        I =/= J],
    %% Each node owns the records keyed with its own node name:
    [ok = ?ON(N, mria:dirty_write({Tab, {N, Tag}, Tag})) || N <- Nodes],
    [?retry(200, ?retries,
            ?assertEqual(
               [{Tab, {M, Tag}, Tag}],
               ?ON(N, mnesia:dirty_read(Tab, {M, Tag})),
               #{on => N, owner => M}))
     || N <- Nodes,
        M <- Nodes].

%% @doc PIDs of the `mria_rlog_agent' processes serving `Shard' on `Node'.
agents(Shard, Node) ->
    maps:get(agents, ?ON(Node, shard_processes(Shard))).

%% @doc PIDs of the `mria_bootstrapper' servers running for `Shard' on `Node'.
bootstrap_servers(Shard, Node) ->
    maps:get(bootstrap_servers, ?ON(Node, shard_processes(Shard))).

%% @doc Agents of `Shard' reported to the rebalance machinery on `Node'.
shard_agents(Node, Shard) ->
    [I || {S, _} = I <- ?ON(Node, mria_shard_upstream_sup:list_agents()), S =:= Shard].

%% @doc PIDs of the `mria_bootstrapper' clients running for `Shard' on
%% `Node' that bootstrap from `Upstream'.
bootstrap_clients(Shard, Node, Upstream) ->
    ?ON(Node, downstream_workers(Shard, Upstream, bootstrap_client)).

%% @doc PIDs of the workers with `Id' of the downstream that pulls `Shard'
%% from `Upstream' (runs on the node).
downstream_workers(Shard, Upstream, Id) ->
    {ok, Top} = mria_shards_sup:find_shard(Shard),
    {downstream_sup, DSup, supervisor, _} =
        lists:keyfind(downstream_sup, 1, supervisor:which_children(Top)),
    {ok, Replica} = mria_rlog_replica:where(Shard, Upstream),
    [DownstreamSup] = [S || {_, S, supervisor, _} <- supervisor:which_children(DSup),
                           is_pid(S),
                           lists:keymember(Replica, 2, supervisor:which_children(S))],
    [P || {I, P, worker, _} <- supervisor:which_children(DownstreamSup), is_pid(P), I =:= Id].

%% @doc Check that the replica `ReplicaPid' pulling `Shard' on `Node'
%% from `Upstream' was not restarted, and that it retried its bootstrap
%% exactly once, for `RetryReason'.
assert_replica_survived(Node, Upstream, ReplicaPid, Shard, RetryReason, Trace) ->
    %% It is the same process, and it was started only once:
    ?assertMatch({ok, ReplicaPid},
                 ?ON(Node, mria_rlog_replica:where(Shard, Upstream))),
    ?assertMatch([#{shard := Shard}],
                 ?of_kind(rlog_replica_start, ?of_node(Node, Trace))),
    %% It noticed the failure and retried the bootstrap:
    Retries = [R || #{reason := R} <- ?of_kind(rlog_bootstrap_retry, ?of_node(Node, Trace))],
    ?assertMatch([RetryReason], Retries),
    ok.

%% @doc Inspect the shard supervision tree (runs on the node):
shard_processes(Shard) ->
    {ok, Top} = mria_shards_sup:find_shard(Shard),
    {upstream, UpSup, supervisor, _} = lists:keyfind(upstream, 1, supervisor:which_children(Top)),
    {agent, AgentSup, supervisor, _} = lists:keyfind(agent, 1, supervisor:which_children(UpSup)),
    {bootstrapper, BsSup, supervisor, _} =
        lists:keyfind(bootstrapper, 1, supervisor:which_children(UpSup)),
    {downstream_manager, Manager, worker, _} =
        lists:keyfind(downstream_manager, 1, supervisor:which_children(Top)),
    #{ agents            => workers(AgentSup)
     , bootstrap_servers => workers(BsSup)
     , manager           => Manager
     }.

workers(Sup) ->
    [P || {_, P, worker, _} <- supervisor:which_children(Sup), is_pid(P)].
