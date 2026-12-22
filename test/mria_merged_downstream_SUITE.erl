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

%% @doc Reproduction of https://github.com/emqx/mria/issues/232
%%
%% "Merged-shard workers keep reconnecting to removed replicants"
%%
%% For a merge shard every node runs an `mria_rlog_replica' downstream
%% worker pulling from each other node of the cluster. When a node
%% leaves the cluster, `mria_rlog_merged_manager' is supposed to stop
%% the workers that pulled from it: it takes the worker PIDs from
%% `mria_rlog_replica:ls/1' and passes them to
%% `mria_shard_merged_sup:stop_downstream/2'.
%%
%% That function calls `supervisor:terminate_child/2' on the shard's
%% `downstream_sup' (a `simple_one_for_one' supervisor), but the direct
%% children of that supervisor are the per-upstream
%% `mria_shard_downstream_sup' processes, i.e. the _parents_ of the
%% replica workers. Passing a replica PID therefore yields
%% `{error, not_found}', which the manager ignores, and the stale
%% workers survive and keep retrying the dead upstream forever.
%%
%% The testcases assert the _expected_ behaviour: they fail on the
%% affected versions (reproducing the issue) and pass once the cleanup
%% is fixed.
-module(mria_merged_downstream_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(ON(NODE, WHAT), mria_ct:run_on(NODE, fun() -> WHAT end)).

-define(timetrap, 120_000).

-define(merge_table(Tab, Shard),
        [ {type, ordered_set}
        , {merge_table, true}
        , {node_pattern, {Tab, '$1', '_'}}
        , {rlog_shard, Shard}
        ]).

all() -> mria_ct:all(?MODULE).

init_per_suite(Config) ->
    mria_ct:init_per_suite(Config).

end_per_suite(_Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    mria_ct:init_per_testcase(TestCase, Config).

end_per_testcase(TestCase, Config) ->
    mria_ct:end_per_testcase(TestCase, Config).

%%================================================================================
%% Testcases
%%================================================================================

%% This testcase reproduces the scenario from the issue: a replicant is
%% replaced by a new node with a different name. The old node is gone
%% and is removed from the cluster, so the downstream workers that
%% pulled from it on the surviving nodes must be stopped.
%%
%% With the bug they stay registered in `mria_rlog_replica:ls/1' and
%% keep attempting to reconnect to the removed node; every rollout adds
%% another set of such orphaned workers.
t_stop_stale_downstream_on_node_removal(_) ->
    Tab = tab1,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            {ok, _S1, N1} = mria_ct:create_start_node(<<"c1">>, core, undefined),
            {ok, _S2, N2} = mria_ct:create_start_node(<<"c2">>, core, N1),
            {ok, S3, N3} = mria_ct:create_start_node(<<"r1">>, replicant, N1),
            OldNodes = [N1, N2, N3],
            [?assertMatch(
                ok,
                ?ON(N, mria:create_table(Tab, ?merge_table(Tab, Shard))),
                #{on => N})
             || N <- OldNodes],
            ok = mria_mnesia_test_util:wait_tables([Tab], OldNodes),
            %% Every node pulls the shard from every other node:
            wait_downstreams(Shard, OldNodes),
            [?assertEqual(
                lists:sort(OldNodes -- [I]),
                downstream_upstreams(Shard, I),
                #{on => I})
             || I <- OldNodes],
            %% The replicant is replaced under a new node name: the old
            %% node is gone...
            ok = ?tp_span(notice, test_stopping_site, #{site => S3},
                          familiar:stop_site(S3)),
            %% ...and it is removed from the cluster (by autoclean or by
            %% an operator):
            ok = ?ON(N1, mria:force_leave(N3)),
            [?retry(1000, 10,
                    ?assertNot(
                       lists:member(N3, ?ON(I, mria:cluster_nodes(all))),
                       #{on => I, removed => N3}))
             || I <- [N1, N2]],
            %% The workers that pulled from the removed node must be
            %% stopped. The manager polls every 5 seconds, so give it
            %% plenty of time:
            [?retry(1000, 15,
                    ?assertEqual(
                       [],
                       stale_downstreams(Shard, N3, I),
                       #{on => I, removed => N3}))
             || I <- [N1, N2]],
            %% The replacement replicant joins:
            {ok, _S4, N4} = mria_ct:create_start_node(<<"r2">>, replicant, N1),
            ?assertMatch(
               ok,
               ?ON(N4, mria:create_table(Tab, ?merge_table(Tab, Shard))),
               #{on => N4}),
            ok = mria_mnesia_test_util:wait_tables([Tab], [N4]),
            NewNodes = [N1, N2, N4],
            wait_downstreams(Shard, NewNodes),
            %% Every node must pull the shard from exactly its live peers:
            [?assertEqual(
                lists:sort(NewNodes -- [I]),
                downstream_upstreams(Shard, I),
                #{on => I})
             || I <- NewNodes],
            ok
       end,
       []).

%% This testcase checks the root cause directly.
%% `mria_shard_merged_sup:stop_downstream/2' is the function the manager
%% relies on to stop a downstream worker. It must terminate the worker,
%% but it hands the replica PID to `supervisor:terminate_child/2' while
%% the replica is a grandchild of the addressed supervisor, so it
%% returns `{error, not_found}' and terminates nothing. Both clauses of
%% the function (by replica PID and by upstream node) are affected.
t_stop_downstream(_) ->
    Tab = ?FUNCTION_NAME,
    Shard = merge_shard,
    ?check_trace(
       #{timetrap => ?timetrap},
       begin
            {ok, _S1, N1} = mria_ct:create_start_node(<<"c1">>, core, undefined),
            {ok, _S2, N2} = mria_ct:create_start_node(<<"c2">>, core, N1),
            Nodes = [N1, N2],
            [?assertMatch(
                ok,
                ?ON(N, mria:create_table(Tab, ?merge_table(Tab, Shard))),
                #{on => N})
             || N <- Nodes],
            ok = mria_mnesia_test_util:wait_tables([Tab], Nodes),
            wait_downstreams(Shard, Nodes),
            %% The worker on N1 pulls from N2 and the one on N2 pulls from N1:
            {ok, Replica1} = ?ON(N1, mria_rlog_replica:where(Shard, N2)),
            {ok, Replica2} = ?ON(N2, mria_rlog_replica:where(Shard, N1)),
            %% Stop by the replica PID, exactly like the manager does:
            ?assertEqual(
               ok,
               ?ON(N1, mria_shard_merged_sup:stop_downstream(Shard, Replica1)),
               #{on => N1, upstream => N2}),
            %% Stop by the upstream node, the other clause of the function:
            ?assertEqual(
               ok,
               ?ON(N2, mria_shard_merged_sup:stop_downstream(Shard, N1)),
               #{on => N2, upstream => N1}),
            %% The workers must be gone. The manager restarts them on the
            %% next poll, since the peers are still in the cluster, so only
            %% check that the old processes are no longer registered:
            ?assertNotEqual(
               {ok, Replica1},
               ?ON(N1, mria_rlog_replica:where(Shard, N2)),
               #{on => N1, upstream => N2}),
            ?assertNotEqual(
               {ok, Replica2},
               ?ON(N2, mria_rlog_replica:where(Shard, N1)),
               #{on => N2, upstream => N1}),
            ok
       end,
       []).

%%================================================================================
%% Internal functions
%%================================================================================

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

%% @doc Upstream nodes of the downstream workers of `Shard' running on `Node'.
downstream_upstreams(Shard, Node) ->
    lists:sort([Upstream || {Upstream, _} <- ?ON(Node, mria_rlog_replica:ls(Shard))]).

%% @doc Downstream workers of `Shard' on `Node' that pull from `Removed'.
stale_downstreams(Shard, Removed, Node) ->
    [Worker || {Upstream, Worker} <- ?ON(Node, mria_rlog_replica:ls(Shard)),
               Upstream =:= Removed].
