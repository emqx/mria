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

%% @doc Verify that replicas recover when the bootstrap is interrupted.
%%
%% Every testcase breaks the bootstrap once and runs for two kinds of
%% shards: a regular one (replicant downloads data from the core) and a
%% merge shard (core downloads data from the replicant).
-module(mria_bootstrap_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("stdlib/include/assert.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(ON(NODE, WHAT), mria_ct:run_on(NODE, fun() -> WHAT end)).

-define(tab, bootstrap_test_tab).
-define(shard, bootstrap_test_shard).

all() ->
    [{group, regular}, {group, merge}].

groups() ->
    TCs = mria_ct:all(?MODULE),
    [ {regular, [], TCs}
    , {merge, [], TCs}
    ].

init_per_suite(Config) ->
    mria_ct:start_dist(),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(Group, Config) ->
    [{shard_type, Group} | Config].

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    %% Mocks don't work reliably on the nodes that run cover:
    Cover = lists:member(TestCase, [t_server_crash, t_client_crash]),
    [{cover, Cover} | Config].

end_per_testcase(TestCase, Config) ->
    mria_ct:cleanup(TestCase),
    snabbkaffe:stop(),
    Config.

%%================================================================================
%% Testcases
%%================================================================================

%% Bootstrap server crashes.
t_server_crash(Config) ->
    run(Config,
        fun(Up, _Down) ->
                ?inject_crash( #{ ?snk_kind := start_shard_table_bootstrap
                                , shard     := ?shard
                                , ?snk_meta := #{node := Up}
                                }
                             , snabbkaffe_nemesis:recover_after(1)
                             )
        end).

%% RPC from the server to the client fails while both are alive, and the
%% server stops gracefully.
t_push_batch_failure(Config) ->
    run(Config,
        fun(Up, _Down) ->
                mock_once(Up, mria_lib, rpc_call_nothrow, 4,
                          fun([_, _, do_push_batch, [_Client, {_, _, Records}]]) -> is_list(Records);
                             (_) -> false
                          end,
                          {badrpc, timeout})
        end).

%% The final RPC fails, so the client never learns that the data is complete.
t_complete_failure(Config) ->
    run(Config,
        fun(Up, _Down) ->
                mock_once(Up, mria_lib, rpc_call_nothrow, 4,
                          fun([_, _, Function, _]) -> Function =:= do_complete end,
                          {badrpc, timeout})
        end).

%% Bootstrap client crashes.
t_client_crash(Config) ->
    run(Config,
        fun(_Up, Down) ->
                ?inject_crash( #{ ?snk_kind := shard_bootstrap_complete
                                , ?snk_meta := #{node := Down, shard := ?shard}
                                }
                             , snabbkaffe_nemesis:recover_after(1)
                             )
        end).

%% Bootstrap client cannot start, because the upstream doesn't respond.
t_client_start_failure(Config) ->
    run(Config,
        fun(_Up, Down) ->
                mock_once(Down, mria_rlog_server, bootstrap_me, 2,
                          fun([_, Shard]) -> Shard =:= ?shard end,
                          {error, {badrpc, timeout}})
        end).

%% Downstream supervisor is stopped in the middle of the bootstrap. The
%% replica must terminate gracefully rather than get killed.
t_stop_during_bootstrap(Config) ->
    with_cluster(
      Config,
      fun(Up, Down, Replica) ->
              %% Make the server hang:
              ok = ?ON(Up, meck:new(mria_lib, [passthrough, no_history, no_link])),
              ok = ?ON(Up, meck:expect(mria_lib, rpc_call_nothrow,
                                       fun(_, _, do_push_batch, _) -> timer:sleep(infinity);
                                          (N, M, F, A) -> meck:passthrough([N, M, F, A])
                                       end)),
              {_, {ok, _}} =
                  ?wait_async_action(
                     restart_replication(Up),
                     #{ ?snk_kind := start_shard_table_bootstrap
                      , shard     := ?shard
                      , ?snk_meta := #{node := Up}
                      }),
              ?assertMatch({bootstrap, _}, ?ON(Down, sys:get_state(Replica))),
              MRef = monitor(process, Replica),
              ok = case proplists:get_value(shard_type, Config) of
                       regular -> ?ON(Down, supervisor:terminate_child(mria_shards_sup, ?shard));
                       merge   -> ?ON(Down, mria_shard_merged_sup:stop_downstream(?shard, Up))
                   end,
              receive
                  {'DOWN', MRef, process, _, Reason} ->
                      ?assertEqual(shutdown, Reason)
              end,
              ok = ?ON(Up, meck:unload(mria_lib)),
              ok
      end,
      []).

%%================================================================================
%% Internal functions
%%================================================================================

%% Interrupt the bootstrap once, and verify that the replica recovers:
run(Config, InjectFault) ->
    with_cluster(
      Config,
      fun(Up, Down, Replica) ->
              InjectFault(Up, Down),
              restart_replication(Up),
              write(Up, 2),
              wait_replicated(Up, Down, [1, 2]),
              ?retry(100, 100,
                     begin
                         [Pid] = replicas(Up, Down),
                         ?assertMatch({normal, _}, ?ON(Down, sys:get_state(Pid)))
                     end),
              %% The fault did happen:
              ?block_until(#{ ?snk_kind := rlog_replica_bootstrap_failed
                            , shard     := ?shard
                            , ?snk_meta := #{node := Down}
                            }),
              %% It is the same process:
              ?assertEqual([Replica], replicas(Up, Down)),
              %% Agent used by the failed attempt is gone:
              ?retry(100, 50, ?assertMatch([_], agents(Up, Down))),
              ok
      end,
      [fun mria_rlog_props:no_unexpected_events/1]).

with_cluster(Config, Fun, Props) ->
    Type = proplists:get_value(shard_type, Config),
    Cover = proplists:get_value(cover, Config),
    Cluster = mria_ct:cluster([#{role => Role, cover => Cover} || Role <- [core, replicant]],
                              mria_mnesia_test_util:common_env()),
    ?check_trace(
       #{timetrap => 30_000},
       try
           Nodes = [Core, Replicant] = mria_ct:start_cluster(mria, Cluster),
           [?assertMatch(ok, ?ON(N, mria:create_table(?tab, table_options(Type))))
            || N <- Nodes],
           ok = mria_mnesia_test_util:wait_tables([?tab], Nodes),
           {Up, Down} = case Type of
                            regular -> {Core, Replicant};
                            merge   -> {Replicant, Core}
                        end,
           write(Up, 1),
           wait_replicated(Up, Down, [1]),
           [Replica] = replicas(Up, Down),
           Fun(Up, Down, Replica)
       after
           mria_ct:teardown_cluster(Cluster)
       end,
       Props).

table_options(regular) ->
    [{type, ordered_set}, {rlog_shard, ?shard}, {storage, ram_copies}];
table_options(merge) ->
    [ {type, ordered_set}
    , {merge_table, true}
    , {node_pattern, {?tab, {'_', '$1'}, '_'}}
    , {rlog_shard, ?shard}
    ].

write(Node, Key) ->
    ok = ?ON(Node, mria:dirty_write({?tab, {Key, Node}, Key})).

wait_replicated(Up, Down, Keys) ->
    ?retry(100, 200,
           ?assertEqual(
              [{?tab, {K, Up}, K} || K <- Keys],
              ?ON(Down, ets:tab2list(?tab)))).

replicas(Up, Down) ->
    [Pid || {Upstream, Pid} <- ?ON(Down, mria_rlog_replica:ls(?shard)),
            Upstream =:= Up orelse not is_node_name(Upstream)].

is_node_name(Upstream) ->
    lists:member($@, atom_to_list(Upstream)).

%% Agents on the upstream node that serve the downstream node:
agents(Up, Down) ->
    [Agent || {agent, Sup} <- upstream_children(Up),
              {_, Agent, _, _} <- ?ON(Up, supervisor:which_children(Sup)),
              {_, #{subscriber := {Node, _}}} <- [agent_state(Up, Agent)],
              Node =:= Down].

agent_state(Up, Agent) ->
    {State, Data} = ?ON(Up, sys:get_state(Agent)),
    {d, _Shard, Subscriber, _Transport} = Data,
    {State, #{subscriber => Subscriber}}.

upstream_children(Up) ->
    ?ON(Up,
        begin
            {ok, Top} = mria_shards_sup:find_shard(?shard),
            Children = supervisor:which_children(Top),
            UpstreamSup = case lists:keyfind(upstream, 1, Children) of
                              {upstream, Pid, _, _} -> Pid;
                              false                 -> Top
                          end,
            [{Id, Pid} || {Id, Pid, _, _} <- supervisor:which_children(UpstreamSup)]
        end).

%% Make the replicas reconnect to the node:
restart_replication(Up) ->
    [exit(Agent, kill) || {agent, Sup} <- upstream_children(Up),
                          {_, Agent, _, _} <- ?ON(Up, supervisor:which_children(Sup))].

%% Replace result of the first call with matching arguments:
mock_once(Node, Mod, Fun, Arity, MatchArgs, Result) ->
    ?ON(Node,
        begin
            Counter = counters:new(1, []),
            ok = meck:new(Mod, [passthrough, no_history, no_link]),
            Mock = fun(Args) ->
                           case MatchArgs(Args) andalso counters:get(Counter, 1) =:= 0 of
                               true ->
                                   counters:add(Counter, 1, 1),
                                   Result;
                               false ->
                                   meck:passthrough(Args)
                           end
                   end,
            ok = meck:expect(Mod, Fun, mock_fun(Arity, Mock))
        end).

mock_fun(2, Mock) -> fun(A, B) -> Mock([A, B]) end;
mock_fun(4, Mock) -> fun(A, B, C, D) -> Mock([A, B, C, D]) end.
