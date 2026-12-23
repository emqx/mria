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

%% Supervision tree for the merged shard.
%% Runs on both core and replicant nodes.
-module(mria_shard_merged_sup).

-behaviour(supervisor).

%% API:
-export([start_link/1, start_link/2, ensure_downstream/2, stop_downstream/2]).

%% Internal exports:
-export([start_link_downstream_sup/1, start_link_downstream_sup/2, start_downstream/3]).

%% Supervisor callbacks:
-export([init/1]).

%%================================================================================
%% Type declarations
%%================================================================================

-define(name(SHARD), {n, l, {?MODULE, SHARD}}).
-define(via(SHARD), {via, gproc, ?name(SHARD)}).

%%================================================================================
%% API funcions
%%================================================================================

-spec start_link(mria_rlog:shard()) -> {ok, pid()}.
start_link(Shard) ->
    start_link(Shard, undefined).

-spec start_link(mria_rlog:shard(), mria_rlog:maybe_run_level()) -> {ok, pid()}.
start_link(Shard, MaybeRunLevel) ->
    supervisor:start_link(?MODULE, {top, Shard, MaybeRunLevel}).

-spec ensure_downstream(mria_rlog:shard(), mria_rlog_replica:upstream()) -> {ok, pid()} | {error, _}.
ensure_downstream(Shard, Upstream) ->
    case supervisor:start_child(?via(Shard), [Upstream]) of
        {ok, _} = Ok ->
            Ok;
        {ok, Pid, _} ->
            {ok, Pid};
        {error, {already_started, Pid}} ->
            {ok, Pid};
        Err ->
            Err
    end.

%% @doc Stop the downstream that replicates `Shard' from `Upstream'.
%%
%% `Pid' is either the `mria_rlog_replica' worker process, as returned
%% by `mria_rlog_replica:ls/1', or its parent `mria_shard_downstream_sup'
%% process. Only the latter is a child of the downstream supervisor, so
%% the worker PID has to be mapped to it before terminating the child
%% (see https://github.com/emqx/mria/issues/232).
-spec stop_downstream(mria_rlog:shard(), mria_rlog_replica:upstream() | pid()) -> ok | {error, not_found}.
stop_downstream(Shard, Pid) when is_pid(Pid) ->
    case downstream_sup(Shard, Pid) of
        {ok, SupPid} ->
            supervisor:terminate_child(?via(Shard), SupPid);
        undefined ->
            {error, not_found}
    end;
stop_downstream(Shard, Upstream) ->
    case mria_rlog_replica:where(Shard, Upstream) of
        {ok, Pid} ->
            stop_downstream(Shard, Pid);
        undefined ->
            {error, not_found}
    end.

%%================================================================================
%% Supervisor callbacks
%%================================================================================

init({top, Shard, MaybeRunLevel}) ->
    SupFlags = #{ strategy      => one_for_all
                , intensity     => 0
                , period        => 1
                },
    Children = [ #{ id          => upstream
                  , start       => {mria_shard_upstream_sup, start_link, [Shard, MaybeRunLevel]}
                  , restart     => permanent
                  , shutdown    => infinity
                  , type        => supervisor
                  }
               , #{ id          => downstream_sup
                  , start       => {?MODULE, start_link_downstream_sup, [Shard, MaybeRunLevel]}
                  , restart     => permanent
                  , shutdown    => infinity
                  , type        => supervisor
                  }
               , #{ id          => downstream_manager
                  , start       => {mria_rlog_merged_manager, start_link, [Shard]}
                  , restart     => permanent
                  , shutdown    => 5_000
                  , type        => worker
                  }
               ],
    {ok, {SupFlags, Children}};
init({downstream, Shard, MaybeRunLevel}) ->
    SupFlags = #{ strategy  => simple_one_for_one
                , intensity => 100
                , period    => 10
                },
    Children = #{ id       => downstream
                , restart  => permanent
                , shutdown => infinity
                , type     => supervisor
                , start    => {?MODULE, start_downstream, [Shard, MaybeRunLevel]}
                },
    {ok, {SupFlags, [Children]}}.

%%================================================================================
%% Internal exports
%%================================================================================

-spec start_link_downstream_sup(mria_rlog:shard()) -> {ok, pid()}.
start_link_downstream_sup(Shard) ->
    start_link_downstream_sup(Shard, undefined).

-spec start_link_downstream_sup(mria_rlog:shard(), mria_rlog:maybe_run_level()) -> {ok, pid()}.
start_link_downstream_sup(Shard, MaybeRunLevel) ->
    supervisor:start_link(?via(Shard), ?MODULE, {downstream, Shard, MaybeRunLevel}).

-spec start_downstream(mria_rlog:shard(), mria_rlog:maybe_run_level(), mria_rlog_replica:upstream()) -> {ok, pid()} | {error, _}.
start_downstream(Shard, MaybeRunLevel, Upstream) ->
    mria_shard_downstream_sup:start_link(Shard, Upstream, MaybeRunLevel).

%%================================================================================
%% Internal functions
%%================================================================================

%% @doc Find the `mria_shard_downstream_sup' child of the shard's downstream
%% supervisor that is `Pid' itself or the parent of `Pid'.
-spec downstream_sup(mria_rlog:shard(), pid()) -> {ok, pid()} | undefined.
downstream_sup(Shard, Pid) ->
    %% Children of a `simple_one_for_one' supervisor have no IDs:
    Children = [SupPid || {_, SupPid, supervisor, _} <- supervisor:which_children(?via(Shard)),
                          is_pid(SupPid)],
    case [SupPid || SupPid <- Children, is_downstream_sup_of(SupPid, Pid)] of
        [SupPid] -> {ok, SupPid};
        []       -> undefined
    end.

%% @doc Check if `SupPid' is `Pid' itself or the supervisor of `Pid'
-spec is_downstream_sup_of(pid(), pid()) -> boolean().
is_downstream_sup_of(SupPid, Pid) ->
    SupPid =:= Pid orelse lists:keymember(Pid, 2, supervisor:which_children(SupPid)).
