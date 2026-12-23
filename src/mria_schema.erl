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

%% Functions related to the management and synchronization of the mria
%% schema.
%%
%% This server serializes all schema operations on a local node
%% (effectively it means that all `mria:create_table' calls are
%% executed sequentially. Not a big deal since we don't expect this to
%% be a hotspot).
-module(mria_schema).

-behaviour(gen_server).

%% API:
-export([ create_table/2
        , subscribe_to_shard_schema_updates/1
        , ensure_local_table/1

        , tables_of_shard/1
        , shard_of_table/1
        , table_specs_of_shard/1
        , shards/0

        , start_link/0

        , wait_for_tables/1
        , is_merge_shard/1
        , is_merge_table/1
        , get_merged_table_node_pattern/1
        , get_merged_table_check_spec/1
        , get_merged_table_auto_clean/1
        ]).

%% gen_server callbacks
-export([ init/1
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , terminate/2
        ]).

-include("mria_rlog.hrl").
-include_lib("snabbkaffe/include/trace.hrl").

-type entry() ::
        #?schema{ mnesia_table :: mria:table()
                , shard        :: mria_rlog:shard()
                , storage      :: mria:storage()
                , config       :: list()
                }.

-type subscribers() :: #{mria_rlog:shard() => [pid()]}.

-type event() :: {schema_event, subscription(),
                  {new_table, mria_rlog:shard(), entry()}}.

-opaque subscription() :: pid().

-type node_pattern() :: [#{match := tuple(), owner := term()}, ...].

-define(SERVER, ?MODULE).

-define(pterm, mria_schema_data).

-export_type([entry/0, subscription/0, event/0, node_pattern/0]).

%%================================================================================
%% Type declarations
%%================================================================================

%%================================================================================
%% API
%%================================================================================

%% @private Add a table to the shard. Warning: table may not be ready
%% for the writes after this function returns. One should wait for it
%% using `mria_schema:ensure_local_table/1'
%%
%% Note: currently it's the only schema operation that we support. No
%% removal and no handover of the table between the shards is
%% possible.
%%
%% These operations are too rare and expensive to implement, because
%% they require precise coordination of the shard processes across the
%% entire cluster.
%%
%% Adding an API to remove or modify schema would open possibility to
%% move a table from one shard to another. This requires restarting
%% both shards in a synchronized manner to avoid a race condition when
%% the replicant processes from the old shard import in-flight
%% transactions while the new shard is bootstrapping the table.
%%
%% This is further complicated by the fact that the replicant nodes
%% may consume shard transactions from different core nodes.
%%
%% So the operation of removing a table from the shard would look like
%% this:
%%
%% 1. Do an RPC call to all core nodes to stop the shard
%% 2. Each core node synchronously stops all the attached replicant
%%    processes
%% 3. Only then we are sure that we can avoid data corruption
%%
%% Currently there is no requirement to implement this, so we can get
%% away with managing each shard separately
-spec create_table(mria:table(), _Properties :: list()) -> mria:t_result(ok).
create_table(Table, TabDef) ->
    core = mria_cluster:role(), % assert
    gen_server:call(?MODULE, {create_table, Table, TabDef}, infinity).

%% @private Return the list of tables that belong to the shard and their
%% properties:
-spec table_specs_of_shard(mria_rlog:shard()) -> [mria_schema:entry()].
table_specs_of_shard(Shard) ->
    Pattern = #?schema{mnesia_table = '_', shard = Shard, storage = '_', config = '_'},
    {atomic, Result} = mnesia:transaction(fun mnesia:match_object/1, [Pattern]),
    Result.

%% @private Return the list of tables that belong to the shard.
-spec tables_of_shard(mria_rlog:shard()) -> [mria:table()].
tables_of_shard(Shard) ->
    [Tab || #?schema{mnesia_table = Tab} <- table_specs_of_shard(Shard)].

%% @private Subscribe to the schema events
%%
%% The subscriber will get events of type `event()' every time a new
%% table is added to the shard.
-spec subscribe_to_shard_schema_updates(mria_rlog:shard()) -> {ok, subscription()}.
subscribe_to_shard_schema_updates(Shard) ->
    gen_server:call(?SERVER, {subscribe_to_shard_schema_updates, Shard, self()}).

%% @private Ensure the local mnesia table is ready to accept writes
-spec ensure_local_table(mria:table()) -> true | {error, ?mria_stopping}.
ensure_local_table(Table) ->
    ?tp_span(debug, ?FUNCTION_NAME, #{table => Table},
             mria_status:local_table_present(Table)).

%% @private Get the shard of a table
-spec shard_of_table(mria:table()) -> {ok, mria_rlog:shard()} | undefined.
shard_of_table(Table) ->
    case mnesia:dirty_read(?schema, Table) of
        [#?schema{shard = Shard}] ->
            {ok, Shard};
        [] ->
            undefined
    end.

%% @private Return the list of known shards
-spec shards() -> [mria_rlog:shard()].
shards() ->
    MS = { #?schema{mnesia_table = '_', shard = '$1', config = '_', storage = '_'}
         , [{'=/=', '$1', ?LOCAL_CONTENT_SHARD}]
         , ['$1']
         },
    lists:usort(ets:select(?schema, [MS])).

-spec wait_for_tables([mria:table()]) -> ok | {error, _Reason}.
wait_for_tables(Tables) ->
    [mria_status:local_table_present(T) || T <- Tables],
    mria_mnesia:wait_for_tables(Tables).

-spec start_link() -> {ok, pid()}.
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec is_merge_shard(mria_rlog:shard()) -> {ok, boolean()} | {aborted, _}.
is_merge_shard(Shard) ->
    maybe
        #{merge_shards := MS} ?= persistent_term:get(?pterm, undefined),
        #{Shard := Val} ?= MS,
        {ok, Val}
    else
        _ ->
            {aborted, {unknown_shard, Shard}}
    end.

-spec is_merge_table(mria:table()) -> {ok, boolean()} | undefined.
is_merge_table(Table) ->
    maybe
        [Entry] ?= mnesia:dirty_read(?schema, Table),
        {ok, entry_is_merge_table(Entry)}
    else
        _ -> undefined
    end.

-spec get_merged_table_node_pattern(mria:table()) -> {ok, node_pattern()} | undefined.
get_merged_table_node_pattern(Table) ->
    maybe
        [Entry] ?= mnesia:dirty_read(?schema, Table),
        {ok, Pat} ?= entry_get_node_pattern(Entry),
        {ok, Pat}
    else
        _ -> undefined
    end.

-spec get_merged_table_check_spec(mria:table()) -> {ok, ets:compiled_match_spec()} | undefined.
get_merged_table_check_spec(Table) ->
    case persistent_term:get(?pterm) of
        #{merge_table_check_spec := #{Table := CMS}} ->
            {ok, CMS};
        #{merge_table_check_spec := _} ->
            undefined
    end.

-spec get_merged_table_auto_clean(mria:table()) -> boolean().
get_merged_table_auto_clean(Table) ->
    maybe
        [#?schema{config = Conf}] ?= mnesia:dirty_read(?schema, Table),
        proplists:get_value(auto_clean, Conf, false)
    else
        _ -> false
    end.

%%================================================================================
%% gen_server callbacks
%%================================================================================

-record(s,
        { %% We cache the contents of the schema in the process state to notify the local
          %% processes about the schema updates. Note that we cannot
          %% simply use the `?schema' table for it: it can be updated
          %% remotely at unpredicatable time
          specs :: [entry()]
        , subscribers = #{} :: subscribers()
        }).

init([]) ->
    process_flag(trap_exit, true),
    %% logger:set_process_metadata(#{domain => [mria, rlog, schema]}),
    ?tp(debug, rlog_schema_init, #{}),
    State0 = bootstrap(),
    {ok, _} = mnesia:subscribe({table, ?schema, simple}),
    %% Recreate all the known tables:
    ?tp(info, "Converging schema", #{}),
    Specs = table_specs_of_shard('_'),
    State = converge_schema(Specs, State0),
    update_persistent_term(State),
    {ok, State}.

handle_call({subscribe_to_shard_schema_updates, Shard, Pid}, _From, State0 = #s{subscribers = Subs0}) ->
    Pids0 = maps:get(Shard, Subs0, []),
	Pids = case lists:member(Pid, Pids0) of
               true ->
                   Pids0;
               false ->
                   _MRef = monitor(process, Pid),
                   [Pid|Pids0]
           end,
    State = State0#s{subscribers = Subs0#{Shard => Pids}},
    {reply, {ok, self()}, State};
handle_call({create_table, Table, TabDef}, _From, State) ->
    {reply, do_create_table(Table, TabDef), State};
handle_call(Call, From, State) ->
    ?unexpected_event_tp(#{call => Call, from => From, state => State}),
    {reply, {error, unknown_call}, State}.

handle_cast(Cast, State) ->
    ?unexpected_event_tp(#{cast => Cast, state => State}),
    {noreply, State}.

handle_info({'EXIT', _, shutdown}, State) ->
    {stop, shutdown, State};
handle_info({mnesia_table_event, Event}, State0) ->
    case Event of
        {write, Entry = #?schema{}, _ActivityId} ->
            ?tp(mria_schema_apply_schema_op, #{entry => Entry, activity_id => _ActivityId}),
            {noreply, apply_schema_op(Entry, State0)};
        _SchemaEvent ->
            {noreply, State0}
    end;
handle_info({'DOWN', _MRef, process, Pid, _Info}, State = #s{subscribers = Subs0}) ->
    Subs = maps:map(fun(_Shard, Pids) ->
                            lists:delete(Pid, Pids)
                    end,
                    Subs0),
    {noreply, State#s{subscribers = Subs}};
handle_info(Info, State) ->
    ?unexpected_event_tp(#{info => Info, state => State}),
    {noreply, State}.

terminate(_Reason, _State) ->
    persistent_term:erase(?pterm).

%%================================================================================
%% Internal functions
%%================================================================================

-spec is_merge_shard_trans(mria_rlog:shard()) -> boolean() | undefined.
is_merge_shard_trans(?LOCAL_CONTENT_SHARD) ->
    false;
is_merge_shard_trans(Shard) ->
    MS = {#?schema{shard = Shard,  _ = '_'}, [], ['$_']},
    TablesOfShard = mnesia:select(?schema, [MS]),
    case TablesOfShard of
        [] ->
            undefined;
        _ ->
            lists:any(
              fun(Spec) ->
                      entry_is_merge_table(Spec)
              end,
              TablesOfShard)
    end.

-spec do_create_table(mria:table(), list()) -> mria:t_result(ok).
do_create_table(Table, TabDef) ->
    case make_entry(Table, TabDef) of
        {ok, Entry} ->
            case create_table(Entry) of
                ok ->
                    add_entry(Entry);
                Err ->
                    {aborted, Err}
            end;
        {error, Err} ->
            {aborted, Err}
    end.

-spec add_entry(entry()) -> mria:t_result(ok).
add_entry(Entry) ->
    core = mria_cluster:role(), %% assert
    mnesia:transaction(
      fun() ->
              #?schema{ mnesia_table = Table
                      , shard        = Shard
                      } = Entry,
              verify_merge_table(Entry),
              case mnesia:wread({?schema, Table}) of
                  [] ->
                      ?tp(info, "Adding table to a shard",
                          #{ shard => Shard
                           , table => Table
                           }),
                      mnesia:write(?schema, Entry, write),
                      ok;
                  [#?schema{shard = Shard}] ->
                      ok;
                  Prev ->
                      %% We already have the definition of the table and
                      %% it's incompatible with the new one (changed
                      %% shard)
                      Info = #{ reason => incompatible_schema
                              , shard => Shard
                              , table => Table
                              , new_spec => Entry
                              , prev_spec => Prev
                              },
                      mnesia:abort(Info)
              end
      end).

verify_merge_table(#?schema{mnesia_table = Table, shard = Shard, storage = Storage} = Entry) ->
    case {entry_is_merge_table(Entry),
          is_merge_shard_trans(Shard)} of
        {true, _} when Storage =/= ram_copies ->
            mnesia:abort(#{ reason => incompatible_options
                          , table => Table
                          , merge_table => true
                          , storage => Storage
                          });
        {MergeTab, MergeShard} when is_boolean(MergeShard),
                                    MergeTab =/= MergeShard ->
            mnesia:abort(#{ reason => incompatible_shard
                          , shard => Shard
                          , table => Table
                          , merge_table => MergeTab
                          , merge_shard => MergeShard
                          });
        _ ->
            ok
    end.

-spec make_entry(mria:table(), _Properties :: list()) -> {ok, entry()} | {error, map()}.
make_entry(Table, TabDef) ->
    Storage = proplists:get_value(storage, TabDef, ram_copies),
    Options = lists:filter(fun({Key, _}) ->
                                   not lists:member(Key,
                                                    [ ram_copies, disc_copies, disc_only_copies
                                                    , rocksdb_copies, storage, rlog_shard
                                                    ]);
                             (_) ->
                                  true
                           end,
                           TabDef),
    case {proplists:get_value(rlog_shard, TabDef, ?LOCAL_CONTENT_SHARD),
          proplists:get_value(local_content, TabDef, false)} of
        {?LOCAL_CONTENT_SHARD, false} ->
            {error, #{ reason => missing_shard
                     , table => Table
                     }};
        {Shard, _} ->
            Entry = #?schema{ mnesia_table = Table
                            , shard        = Shard
                            , storage      = Storage
                            , config       = Options
                            },
            validate_entry(Entry)
    end.

validate_entry(#?schema{mnesia_table = Table} = Entry) ->
    case {entry_is_merge_table(Entry),
          entry_get_node_pattern(Entry)} of
        {true, undefined} ->
            {error, #{ reason => node_pattern_required
                     , table => Table
                     , merge_table => true
                     }};
        {_, undefined} ->
            {ok, Entry};
        {false, {ok, Value}} ->
            {error, #{ reason => unexpected_node_pattern
                     , table => Table
                     , node_pattern => Value
                     }};
        {true, {ok, Clauses}} ->
            case check_node_pattern(Table, Clauses) of
                true -> {ok, Entry};
                false ->
                    {error, #{ reason => invalid_node_pattern
                             , table => Table
                             , node_pattern => Clauses
                             }}
            end
    end.

%%%%% Mnesia schema initialization at the startup

%% @private Init mnesia tables.
-spec converge_schema([entry()], #s{}) -> #s{}.
converge_schema(Entries, InitialState) ->
    lists:foldl(fun apply_schema_op/2, InitialState, Entries).

%% @private Create schema of the schema table and the meta shard. This
%% is needed so we can replicate schema updates just like regular
%% transactions.
bootstrap() ->
    Opts = [{type, ordered_set},
            {record_name, ?schema},
            {attributes, record_info(fields, ?schema)}
           ],
    MetaSpec = #?schema{ mnesia_table = ?schema
                       , shard = ?mria_meta_shard
                       , storage = ram_copies
                       , config = Opts
                       },
    %% Create (or copy) the mnesia table and wait for it:
    ok = create_table(MetaSpec),
    %% Ensure replicas are available before starting copy:
    ok = mria_mnesia:wait_for_tables([?schema]),
    ok = copy_table(?schema, ram_copies),
    RlogSyncOpts = [{record_name, ?rlog_sync},
                    {attributes, record_info(fields, ?rlog_sync)}
                   ],
    RlogSyncSpec = #?schema{ mnesia_table = ?rlog_sync
                           , shard = ?mria_meta_shard
                           , storage = null_copies
                           , config = RlogSyncOpts
                           },
    ok = create_table(RlogSyncSpec),
    %% Contents of this table are irrelevant, so force load:
    force_load(?rlog_sync),
    %% Ensure replicas are available before starting copy:
    %% If we've managed to sync only mnesia schema up to this point, `copy_table/2` may
    %% fail if other nodes suddenly become unavailable.
    ok = copy_table(?rlog_sync, null_copies),
    %% Seed the table with the metadata:
    {atomic, _} = mnesia:transaction(fun mnesia:write/3, [?schema, MetaSpec, write], infinity),
    {atomic, _} = mnesia:transaction(fun mnesia:write/3, [?schema, RlogSyncSpec, write], infinity),
    apply_schema_op(MetaSpec, #s{specs = []}).

%%%%% Handling of the online schema updates

-spec apply_schema_op(entry(), #s{}) -> #s{}.
apply_schema_op( #?schema{mnesia_table = Table, storage = Storage, shard = Shard} = Entry
               , #s{specs = OldEntries, subscribers = Subscribers} = State0
               ) ->
    case lists:keyfind(Table, #?schema.mnesia_table, OldEntries) of
        false -> % new entry
            maybe
                ok ?= case mria_cluster:role() of
                          core ->
                              copy_table(Table, Storage);
                          replicant ->
                              create_table(Entry)
                      end,
                Tables = tables_of_shard(Shard),
                mria_config:load_shard_config(Shard, Tables),
                State = State0#s{specs = [Entry|OldEntries]},
                update_persistent_term(State),
                mria_status:notify_local_table(Table),
                notify_change(Shard, Entry, Subscribers),
                State
            else
                Other ->
                    %% TODO: A failure to create the local copy of a table
                    %% is never retried: the node permanently lacks the
                    %% table until it is restarted. For a merge shard this
                    %% also takes the node's upstream down for the whole
                    %% cluster the next time its shard server starts (see
                    %% `mria_rlog_server:post_init/1'), since the server
                    %% waits for the local tables forever, the peers'
                    %% replicas freeze in `mria_rlog:subscribe/4' (their
                    %% RPCs have no timeout), and the node's own bootstrap
                    %% clients block in `ensure_local_table/1'. Consider
                    %% retrying the operation, or making the waiting sides
                    %% give up after a timeout.
                    ?tp(critical, mria_failed_to_create_table,
                        #{ table => Table
                         , storage => Storage
                         , reason => Other
                         }),
                State0
            end;
        _CachedEntry ->
            State0
    end.

-spec notify_change(mria_rlog:shard(), entry(), subscribers()) -> ok.
notify_change(Shard, Entry, Subscribers) ->
    Pids = maps:get(Shard, Subscribers, []),
    [Pid ! {schema_event, self(),
            {new_table, Shard, Entry}} || Pid <- Pids],
    ok.

%% @doc Try to create a mnesia table according to the spec
-spec create_table(entry()) -> ok | _.
create_table(#?schema{mnesia_table = Table, storage = Storage, config = Config0}) ->
    Config2 = case lists:keytake(merge_table, 1, Config0) of
                  {value, {_, IsMerge}, Config1} ->
                      [I || I <- Config1,
                            element(1, I) =/= node_pattern,
                            element(1, I) =/= auto_clean];
                  false ->
                      IsMerge = false,
                      Config0
              end,
    Config3 = case IsMerge of
                  true  -> [{local_content, true} | Config2];
                  false -> Config2
              end,
    Config = [{Storage, [node()]} | Config3],
    case mnesia:create_table(Table, Config) of
        {atomic, ok} ->
            ok;
        {aborted, {already_exists, _Name}} ->
            ok;
        {aborted, {already_exists, _Name, _Node}} ->
            ok;
        {aborted, Err} ->
            {error, {failed_to_create_table, Err}}
    end.

%% @doc Force load a table. Note: mnesia waits for table implicitly.
force_load(Table) ->
    case mnesia:force_load_table(Table) of
        yes ->
            ok;
        Other ->
            logger:error("Failed to force loading table ~p: ~p", [Table, Other])
    end.

update_persistent_term(#s{specs = Specs}) ->
    TablesPerShard = maps:groups_from_list(
                       fun(#?schema{shard = Shard}) -> Shard end,
                       Specs),
    MergeShards = maps:map(
                    fun(_, [Entry | _]) ->
                            entry_is_merge_table(Entry)
                    end,
                    TablesPerShard),
    CheckSpecs = #{Table => create_shard_check_spec(Table, NodePattern)
                   || Entry = #?schema{mnesia_table = Table} <- Specs,
                      {ok, NodePattern} <- [entry_get_node_pattern(Entry)]
                  },
    persistent_term:put(
      ?pterm,
      #{ merge_shards           => MergeShards
       , merge_table_check_spec => CheckSpecs
       }),
    ok.

-spec create_shard_check_spec(mria:table(), node_pattern()) -> ets:compiled_match_spec().
create_shard_check_spec(_Table, NodePattern) ->
    MS = [{Head, [{'=:=', Operand, node()}], [true]}
          || #{match := Head, owner := Operand} <- NodePattern],
    ets:match_spec_compile(MS).

entry_is_merge_table(#?schema{config = Conf}) ->
    proplists:get_value(merge_table, Conf, false).

-spec entry_get_node_pattern(#?schema{}) -> {ok, node_pattern()} | undefined.
entry_get_node_pattern(#?schema{config = Conf}) ->
    case proplists:lookup(node_pattern, Conf) of
        {node_pattern, Pat} when is_tuple(Pat); is_map(Pat) ->
            {ok, [mk_node_pattern_clause(Pat)]};
        {node_pattern, Pat} when is_list(Pat) ->
            {ok, [mk_node_pattern_clause(P) || P <- Pat]};
        none ->
            undefined
    end.

mk_node_pattern_clause(Head) when is_tuple(Head) ->
    #{match => Head, owner => '$1'};
mk_node_pattern_clause(Pat) when is_map(Pat) ->
    Pat.

check_node_pattern(Table, NodePattern) ->
    maybe
        true ?= lists:all(fun check_node_pattern_clause/1, NodePattern),
        try create_shard_check_spec(Table, NodePattern) of
            _ -> true
        catch
            error:badarg -> false
        end
    end.

check_node_pattern_clause(#{match := Head, owner := Owner}) when is_tuple(Head) ->
    %% NOTE
    %% Owner check is imprecise: counts `$1' inside `{const, ...}' and skips map keys.
    node_var_count(Head) =:= 1 andalso node_var_count(Owner) > 0;
check_node_pattern_clause(_) ->
    false.

node_var_count('$1') ->
    1;
node_var_count(Tuple) when is_tuple(Tuple) ->
    node_var_count(tuple_to_list(Tuple));
node_var_count(Map) when is_map(Map) ->
    node_var_count(maps:values(Map));
node_var_count([Head | Tail]) ->
    node_var_count(Head) + node_var_count(Tail);
node_var_count(_) ->
    0.

copy_table(Table, Storage) ->
    case mria_rlog:role() of
        core ->
            case mria_mnesia:ensure_table_copy(Table, Storage) of
                ok  ->
                    ok;
                {error, Reason} ->
                    {error, {failed_to_copy_table, Reason}}
            end;
        replicant ->
            ok
    end.
