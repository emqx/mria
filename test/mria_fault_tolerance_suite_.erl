%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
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

%% Random error injection suite.
%%
%% Tests that use error injection should go here, to avoid polluting
%% the logs and scaring people
-module(mria_fault_tolerance_suite_).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-compile(nowarn_underscore_match).

all() -> mria_ct:all(?MODULE).

init_per_suite(Config) ->
    mria_ct:init_per_suite(Config).

end_per_suite(_Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    mria_ct:init_per_testcase(TestCase, Config).

end_per_testcase(TestCase, Config) ->
    mria_ct:end_per_testcase(TestCase, Config).

t_agent_restart(_) ->
    CounterKey = counter,
    ?check_trace(
       #{timetrap => 60000},
       begin
           {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
           {ok, _, N2} = mria_ct:create_start_node(~"c2", core, N1),
           {ok, _, N3} = mria_ct:create_start_node(~"r1", replicant, N1),
           Nodes = [N1, N2, N3],
           mria_mnesia_test_util:wait_tables(Nodes),
           mria_mnesia_test_util:stabilize(1000),
           %% Everything in mria agent will crash
           CrashRef = ?inject_crash( #{?snk_meta := #{domain := [mria, rlog, agent|_]}}
                                   , snabbkaffe_nemesis:random_crash(0.4)
                                   ),
           ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, 100, 100]),
           complete_test(CrashRef, Nodes),
           N3
       end,
       fun(N3, Trace) ->
               ?assert(mria_rlog_props:replicant_bootstrap_stages(N3, Trace)),
               mria_rlog_props:counter_import_check(CounterKey, N3, Trace),
               ?assert(length(?of_kind(snabbkaffe_crash, Trace)) > 1),
               mria_rlog_props:no_unexpected_events(Trace)
       end).

%% Check that an agent dies if its subscriber dies.
t_rlog_agent_linked_to_subscriber(_) ->
    ?check_trace(
       #{timetrap => 60000},
       begin
           {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
           {ok, _, N2} = mria_ct:create_start_node(~"r1", replicant, N1),
           Nodes = [N1, N2],
           mria_mnesia_test_util:wait_tables(Nodes),
           [{_, ReplicantPid}] = erpc:call(N2, mria_rlog_replica, ls, [test_shard]),
           Ref = monitor(process, ReplicantPid),
           exit(ReplicantPid, kill),
           receive
               {'DOWN', Ref, process, ReplicantPid, killed} ->
                   ok
           end,
           ?block_until(#{?snk_kind := rlog_agent_started}),
           mria_mnesia_test_util:wait_tables(Nodes),
           ?tp(test_end, #{}),
           {N2, ReplicantPid}
       end,
       fun(Subscriber, Trace0) ->
               {Trace, _} = ?split_trace_at(#{?snk_kind := test_end}, Trace0),
               ?assertMatch(
                  [#{ ?snk_kind  := rlog_agent_terminating
                    , subscriber := Subscriber
                    , shard      := test_shard
                    , reason     := {shutdown, {subscriber_died, killed}}
                    }],
                  ?of_kind(rlog_agent_terminating, Trace)),
               mria_rlog_props:no_unexpected_events(Trace),
               ok
       end).

t_rand_error_injection(_) ->
    CounterKey = counter,
    ?check_trace(
       #{timetrap => 60000},
       begin
           {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
           {ok, _, N2} = mria_ct:create_start_node(~"c2", core, N1),
           {ok, _, N3} = mria_ct:create_start_node(~"r1", replicant, N1),
           Nodes = [N1, N2, N3],

           mria_mnesia_test_util:wait_tables(Nodes),
           mria_mnesia_test_util:stabilize(1000),
           %% Everything in mria RLOG will crash
           CrashRef = ?inject_crash( #{?snk_meta := #{domain := [mria, rlog|_]}}
                                   , snabbkaffe_nemesis:random_crash(0.01)
                                   ),
           %% Crash the bootstrappers more often, as they are rarely active:
           CrashRef = ?inject_crash( #{?snk_meta := #{domain := [mria, rlog, bootstrapper|_]}}
                                   , snabbkaffe_nemesis:random_crash(0.1)
                                   ),
           ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, 300, 100]),
           complete_test(CrashRef, Nodes),
           N3
       end,
       fun(N3, Trace) ->
               ?assert(mria_rlog_props:replicant_bootstrap_stages(N3, Trace)),
               ?assert(mria_rlog_props:counter_import_check(CounterKey, N3, Trace) > 0),
               mria_rlog_props:no_unexpected_events(Trace)
       end).

%% This testcase verifies verifies various modes of mria:ro_transaction
t_sum_verify(_) ->
    NTrans = 100,
    ?check_trace(
       #{timetrap => 60000},
       begin
           {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
           {ok, _, N2} = mria_ct:create_start_node(~"r1", replicant, N1),
           Nodes = [N1, N2],

           mria_mnesia_test_util:wait_tables(Nodes),
           %% Everything in mria RLOG will crash
           ?inject_crash( #{?snk_meta := #{domain := [mria, rlog|_]}}
                        , snabbkaffe_nemesis:random_crash(0.1)
                        ),
           [rpc:async_call(N, mria_transaction_gen, verify_trans_sum, [NTrans, 100])
            || N <- lists:reverse(Nodes)],
           [?block_until(#{?snk_kind := verify_trans_sum, node := N})
            || N <- Nodes]
       end,
       fun(Trace) ->
               ?assertMatch( [ok, ok]
                           , ?projection(result, ?of_kind(verify_trans_sum, Trace))
                           )
       end).

t_rlog_replica_reconnect(_) ->
    NTrans = 200,
    CounterKey = counter_key,
    ?check_trace(
       #{timetrap => NTrans * 10 + 30000},
       begin
           {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
           {ok, _, N2} = mria_ct:create_start_node(~"r1", replicant, N1),
           Nodes = [N1, N2],

           ok = mria_mnesia_test_util:wait_tables(Nodes),
           {atomic, _} = rpc:call(N1, mria_transaction_gen, create_data, []),
           %% consume a few transactions in the first incarnation
           ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, NTrans - 101]),
           mria_mnesia_test_util:stabilize(1000),
           mria_mnesia_test_util:compare_table_contents(test_tab, Nodes),
           CrashRef = ?inject_crash( #{?snk_meta := #{domain := [mria, rlog, replica | _]}}
                                   , snabbkaffe_nemesis:recover_after(1)
                                   ),
           %% consume a few more in the second incarnation
           ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, NTrans]),
           mria_mnesia_test_util:stabilize(5000),
           snabbkaffe_nemesis:fix_crash(CrashRef),
           mria_mnesia_test_util:wait_full_replication(Nodes),
           mria_mnesia_test_util:compare_table_contents(test_tab, Nodes),
           Nodes
       end,
       fun(Trace) ->
               Seqnos = [SN || #{?snk_kind := "Connected to the core node", shard := test_shard, seqno := SN} <- Trace],
               snabbkaffe:increasing(Seqnos),
               mria_rlog_props:no_unexpected_events(Trace)
       end).

%% The bootstrap server running on the core node dies before completing
%% the bootstrap. The client on the replicant is linked to the server,
%% so it dies too, and the replica retries the bootstrap instead of
%% waiting for the completion forever. The replica process itself must
%% survive.
t_bootstrap_server_crash(_) ->
    CounterKey = counter,
    ?check_trace(
       #{timetrap => 60000},
       begin
            {N1, N2, Nodes, ReplicaPid} = start_core_replicant(),
            %% The server crashes once, when it is about to complete:
            CrashRef = ?inject_crash( #{?snk_kind := complete_shard_table_bootstrap}
                                    , snabbkaffe_nemesis:recover_after(1)
                                    ),
            ok = force_rebootstrap(N1, N2),
            snabbkaffe_nemesis:fix_crash(CrashRef),
            ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, 100, 100]),
            complete_test(CrashRef, Nodes),
            {N2, ReplicaPid}
        end,
        fun({N2, ReplicaPid}, Trace) ->
                %% The replica survived:
                ?assertMatch({ok, ReplicaPid}, replica_pid(N2)),
                %% The server crashed, the client noticed it and died, the replica retried:
                ?assertMatch([#{shard := test_shard}], ?of_kind(snabbkaffe_crash, Trace)),
                ?assertMatch([_], ?of_kind(rlog_bootstrap_server_died, Trace)),
                ?assertMatch([#{reason := {shutdown, {bootstrap_server_died, notmyday}}}],
                             ?of_kind(rlog_bootstrap_retry, Trace)),
                mria_rlog_props:no_unexpected_events(Trace),
                ok
        end).

%% The bootstrap client on the replicant crashes before reporting the
%% completion to the replica. The replica must notice it and retry the
%% bootstrap instead of waiting for the completion forever, and the
%% replica process itself must survive the crash.
t_bootstrap_client_crash(_) ->
    CounterKey = counter,
    ?check_trace(
       #{timetrap => 60000},
       begin
            {N1, N2, Nodes, ReplicaPid} = start_core_replicant(),
            %% The client crashes once, when the bootstrap is complete but
            %% not yet reported to the replica:
            CrashRef = ?inject_crash( #{?snk_kind := shard_bootstrap_complete}
                                    , snabbkaffe_nemesis:recover_after(1)
                                    ),
            ok = force_rebootstrap(N1, N2),
            snabbkaffe_nemesis:fix_crash(CrashRef),
            ok = rpc:call(N1, mria_transaction_gen, counter, [CounterKey, 100, 100]),
            complete_test(CrashRef, Nodes),
            {N2, ReplicaPid}
        end,
        fun({N2, ReplicaPid}, Trace) ->
                %% The replica survived:
                ?assertMatch({ok, ReplicaPid}, replica_pid(N2)),
                %% The client crashed, the replica noticed it and retried:
                ?assertMatch([_], ?of_kind(snabbkaffe_crash, Trace)),
                ?assertMatch([#{reason := notmyday}], ?of_kind(rlog_bootstrap_retry, Trace)),
                mria_rlog_props:no_unexpected_events(Trace),
                ok
        end).

%% @doc Start a core node and a replicant pulling `test_shard' from it.
%% The replicant retries failed bootstrap attempts quickly.
start_core_replicant() ->
    {ok, _, N1} = mria_ct:create_start_node(~"c1", core, undefined),
    {ok, _, N2} = mria_ct:create_node( ~"r1"
                                     , replicant
                                     , #{rlog_replica_reconnect_interval => 100}
                                     , []
                                     , N1
                                     , #{start => true}
                                     ),
    Nodes = [N1, N2],
    mria_mnesia_test_util:wait_tables(Nodes),
    mria_mnesia_test_util:stabilize(1000),
    {ok, ReplicaPid} = replica_pid(N2),
    {N1, N2, Nodes, ReplicaPid}.

replica_pid(Node) ->
    erpc:call(Node, mria_rlog_replica, where, [test_shard, any_core]).

%% @doc Kill the agent serving the replicant on the core node, forcing
%% the replicant to bootstrap again, and wait until its replica is back
%% in the `normal' state.
force_rebootstrap(N1, N2) ->
    Agents = rpc:call(N1, mria_shard_upstream_sup, list_agents, []),
    {test_shard, [Agent]} = lists:keyfind(test_shard, 1, Agents),
    {_, {ok, _}} =
        ?wait_async_action( exit(Agent, kill)
                          , #{ ?snk_kind := "Shard replica ready"
                             , shard := test_shard
                             , ?snk_meta := #{node := N2}
                             }
                          ),
    ok.

%% Remove the injected errors and check table consistency
complete_test(CrashRef, Nodes) ->
    mria_mnesia_test_util:stabilize(5100),
    snabbkaffe_nemesis:fix_crash(CrashRef),
    mria_mnesia_test_util:wait_full_replication(Nodes),
    mria_mnesia_test_util:compare_table_contents(test_tab, Nodes).
