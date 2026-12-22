%%--------------------------------------------------------------------
%% Copyright (c) 2021-2023, 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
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

%% Supervision tree for the shard.
%% Runs on replicant nodes under `mria_shards_sup'
-module(mria_shard_downstream_sup).

-behaviour(supervisor).

%% API:
-export([ start_link/3
        , start_importer_worker/5
        , stop_importer_worker/1
        , start_bootstrap_client/4
        ]).

%% Supervisor callbacks:
-export([init/1]).

-define(shutdown, 5000).

%%================================================================================
%% API funcions
%%================================================================================

-spec start_link(mria_rlog:shard(), mria_rlog_replica:upstream(), mria_rlog:maybe_run_level()) -> {ok, pid()}.
start_link(Shard, Upstream, MaybeRunLevel) ->
    supervisor:start_link(?MODULE, {Shard, Upstream, MaybeRunLevel}).

-spec start_importer_worker(pid(), mria_rlog:shard(), mria_rlog_replica:upstream(), boolean(), integer()) -> pid().
start_importer_worker(SupPid, Shard, Upstream, IsMergeShard, SeqNo) ->
    Id = importer_worker,
    Spec = #{ id          => Id
            , start       => {mria_replica_importer_worker, start_link, [Shard, Upstream, IsMergeShard, SeqNo]}
            , restart     => permanent
            , significant => false
            , type        => worker
            , shutdown    => ?shutdown
            },
    {ok, Pid} = start_worker(SupPid, Id, Spec),
    Pid.

-spec stop_importer_worker(pid()) -> ok.
stop_importer_worker(SupPid) ->
    stop_worker(SupPid, importer_worker).

-spec start_bootstrap_client(pid(), mria_rlog:shard(), node(), pid()) ->
          {ok, pid()} | {error, term()}.
start_bootstrap_client(SupPid, Shard, RemoteNode, ReplicaPid) ->
    Id = bootstrap_client,
    Spec = #{ id       => Id
            , start    => {mria_bootstrapper, start_link_client, [Shard, RemoteNode, ReplicaPid]}
            , restart  => temporary
            , type     => worker
            , shutdown => ?shutdown
            },
    start_worker(SupPid, Id, Spec).

%%================================================================================
%% Supervisor callbacks
%%================================================================================

init({Shard, Upstream, MaybeRunLevel}) ->
    SupFlags = #{ strategy      => one_for_all
                , intensity     => 0
                , period        => 1
                , auto_shutdown => any_significant
                },
    Children = [ #{ id          => replica
                  , start       => {mria_rlog_replica, start_link, [self(), Shard, Upstream, MaybeRunLevel]}
                  , restart     => transient
                  , significant => true
                  , shutdown    => ?shutdown
                  , type        => worker
                  }
               ],
    {ok, {SupFlags, Children}}.

%%================================================================================
%% Internal functions
%%================================================================================

start_worker(SupPid, Id, Spec) ->
    stop_worker(SupPid, Id),
    supervisor:start_child(SupPid, Spec).

stop_worker(SupPid, Id) ->
    _ = supervisor:terminate_child(SupPid, Id),
    _ = supervisor:delete_child(SupPid, Id),
    ok.
