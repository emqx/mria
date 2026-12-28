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

%% @doc Verify that downstreams of merge shards are stopped when needed.
%% See https://github.com/emqx/mria/issues/232
-module(mria_merged_downstream_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("stdlib/include/assert.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(ON(NODE, WHAT), mria_ct:run_on(NODE, fun() -> WHAT end)).

-define(tab, merged_downstream_tab).
-define(shard, merged_downstream_shard).

all() -> mria_ct:all(?MODULE).

init_per_suite(Config) ->
    mria_ct:start_dist(),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(TestCase, Config) ->
    mria_ct:cleanup(TestCase),
    snabbkaffe:stop(),
    Config.

%%================================================================================
%% Testcases
%%================================================================================

%% Downstreams of a node that is gone must be stopped. Note: replicants
%% disappear from `mria:cluster_nodes(all)' as soon as they stop.
t_stop_stale_downstream(_) ->
    with_cluster(
      [core, core, replicant],
      fun(Nodes = [N1, N2, N3]) ->
              [?assertEqual(Nodes -- [I], upstreams(I), #{on => I}) || I <- Nodes],
              mria_ct:stop_slave(N3),
              %% The manager polls every 5 seconds:
              ?retry(500, 40, ?assertEqual([N2], upstreams(N1))),
              ?retry(500, 40, ?assertEqual([N1], upstreams(N2))),
              ok
      end).

%% Downstream can be stopped before it notices loss of the upstream. Data
%% of the upstream must be cleaned in this case too.
t_autoclean_after_stop(_) ->
    with_cluster(
      %% Mocks don't work reliably on the nodes that run cover:
      [#{role => core, cover => false} || _ <- [1, 2]],
      fun([N1, N2]) ->
              Record = {?tab, N2, 1},
              ok = ?ON(N2, mria:dirty_write(Record)),
              ?retry(100, 100, ?assertEqual([Record], ?ON(N1, ets:tab2list(?tab)))),
              %% Pretend that N2 left the cluster, while replication still works:
              ok = ?ON(N1, meck:new(mria, [passthrough, no_history, no_link])),
              ok = ?ON(N1, meck:expect(mria, cluster_nodes, fun(_) -> [node()] end)),
              ?retry(500, 40, ?assertEqual([], upstreams(N1))),
              ?retry(100, 100, ?assertEqual([], ?ON(N1, ets:tab2list(?tab)))),
              %% N2 is back:
              ok = ?ON(N1, meck:unload(mria)),
              ?retry(500, 40, ?assertEqual([Record], ?ON(N1, ets:tab2list(?tab)))),
              ok
      end).

%% `stop_downstream' must terminate the downstream given either PID of
%% the replica or name of the upstream.
t_stop_downstream(_) ->
    with_cluster(
      [core, core],
      fun([N1, N2]) ->
              {ok, Replica1} = ?ON(N1, mria_rlog_replica:where(?shard, N2)),
              {ok, Replica2} = ?ON(N2, mria_rlog_replica:where(?shard, N1)),
              ?assertEqual(ok, ?ON(N1, mria_shard_merged_sup:stop_downstream(?shard, Replica1))),
              ?assertEqual(ok, ?ON(N2, mria_shard_merged_sup:stop_downstream(?shard, N1))),
              ?assertNot(?ON(N1, is_process_alive(Replica1))),
              ?assertNot(?ON(N2, is_process_alive(Replica2))),
              ?assertEqual(
                 {error, not_found},
                 ?ON(N1, mria_shard_merged_sup:stop_downstream(?shard, Replica1))),
              %% The peers are still in the cluster, so the manager must
              %% start new downstreams:
              ?retry(500, 40, ?assertEqual([N2], upstreams(N1))),
              ?retry(500, 40, ?assertEqual([N1], upstreams(N2))),
              ok
      end).

%%================================================================================
%% Internal functions
%%================================================================================

with_cluster(Spec, Fun) ->
    Cluster = mria_ct:cluster(Spec, mria_mnesia_test_util:common_env()),
    ?check_trace(
       #{timetrap => 60_000},
       try
           Nodes = mria_ct:start_cluster(mria, Cluster),
           [?assertMatch(
               ok,
               ?ON(N, mria:create_table(?tab,
                                        [ {type, ordered_set}
                                        , {merge_table, true}
                                        , {node_pattern, {?tab, '$1', '_'}}
                                        , {rlog_shard, ?shard}
                                        , {auto_clean, true}
                                        ])))
            || N <- Nodes],
           ok = mria_mnesia_test_util:wait_tables([?tab], Nodes),
           [?retry(100, 200,
                   ?assertEqual(ready, ?ON(I, mria:merge_shard_upstream_status(?shard, J))))
            || I <- Nodes, J <- Nodes, I =/= J],
           Fun(Nodes)
       after
           mria_ct:teardown_cluster(Cluster)
       end,
       []).

upstreams(Node) ->
    lists:sort([Upstream || {Upstream, _} <- ?ON(Node, mria_rlog_replica:ls(?shard))]).
