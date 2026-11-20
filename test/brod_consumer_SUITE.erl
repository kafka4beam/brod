%%%
%%%   Copyright (c) 2015-2021, Klarna Bank AB (publ)
%%%
%%%   Licensed under the Apache License, Version 2.0 (the "License");
%%%   you may not use this file except in compliance with the License.
%%%   You may obtain a copy of the License at
%%%
%%%       http://www.apache.org/licenses/LICENSE-2.0
%%%
%%%   Unless required by applicable law or agreed to in writing, software
%%%   distributed under the License is distributed on an "AS IS" BASIS,
%%%   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%%%   See the License for the specific language governing permissions and
%%%   limitations under the License.
%%%

%% @private
-module(brod_consumer_SUITE).

%% Test framework
-export([ init_per_suite/1
        , end_per_suite/1
        , init_per_testcase/2
        , end_per_testcase/2
        , all/0
        , suite/0
        ]).

%% Test cases
-export([ t_drop_aborted/1
        , t_drop_aborted_same_producer/1
        , t_wait_for_unstable_offsets/1
        , t_fetch_aborted_from_the_middle/1
        , t_direct_fetch/1
        , t_fold/1
        , t_fold_transactions/1
        , t_direct_fetch_with_small_max_bytes/1
        , t_direct_fetch_expand_max_bytes/1
        , t_resolve_offset/1
        , t_consumer_max_bytes_too_small/1
        , t_consumer_connection_restart_0/1
        , t_consumer_connection_restart_1/1
        , t_consumer_connection_restart_2/1
        , t_consumer_leader_migration_0/1
        , t_consumer_leader_migration_1/1
        , t_consumer_resubscribe/1
        , t_consumer_resubscribe_earliest/1
        , t_subscriber_restart/1
        , t_subscribe_with_unknown_offset/1
        , t_offset_reset_policy/1
        , t_stop_kill/1
        , t_smoke_list_groups/1
        , t_check_connectivity/1
        , t_fenced_leader_epoch_shared_conn/1
        , t_fenced_leader_epoch_own_conn/1
        , t_stale_leader_shared_conn/1
        , t_stale_leader_own_conn/1
        , t_resubscribe_without_committed_leader_epoch/1
        , t_resubscribe_without_committed_leader_epoch_shared_conn/1
        ]).

%% logger handler callback
-export([log/2]).


-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include("brod_int.hrl").

-define(HOSTS, [{"localhost", 9092}]).
-define(TOPIC, list_to_binary(atom_to_list(?MODULE))).
-define(REPLICATED_TOPIC, <<"brod_consumer_SUITE_replicated">>).

-define(config(Name), proplists:get_value(Name, Config)).

-define(WAIT(Pattern, Expr),
        fun() ->
          receive Pattern -> Expr
          after 5000 -> erlang:error({timeout, ??Pattern})
          end
        end()).
-define(WAIT_ONLY(Pattern, Expr),
        fun() ->
            Msg = receive X -> X
                  after 5000 -> erlang:error({timeout, ??Pattern})
                  end,
            case Msg of
              Pattern ->
                Expr;
              _ ->
                ct:pal("exp: ~s\ngot: ~p\n", [??Pattern, Msg]),
                erlang:error({unexpected_msg, Msg})
            end
        end()).

-define(RETRY(EXPR, Timeout),
        retry(
          fun() ->
              case EXPR of
                {ok, R} ->
                  {ok, R};
                {error, _} ->
                  false
              end
          end, Timeout)).

%%%_* ct callbacks =============================================================

suite() -> [{timetrap, {seconds, 30}}].

init_per_suite(Config) ->
  {ok, _} = application:ensure_all_started(brod),
  Config.

end_per_suite(_Config) -> ok.

init_per_testcase(Case, Config0) ->
  ct:pal("=== ~p begin ===", [Case]),
  Client = Case,
  Topic = ?TOPIC,
  CooldownSecs = 1,
  ProducerRestartDelay = 1,
  ClientConfig0 = [{reconnect_cool_down_seconds, CooldownSecs}],
  ProducerConfig = [ {partition_restart_delay_seconds, ProducerRestartDelay}
                   , {max_retries, 0}],
  Config =
    try
      ?MODULE:Case({init, Config0})
    catch
      error : function_clause ->
        Config0
    end,
  ClientConfig1 = proplists:get_value(client_config, Config, []),
  brod:stop_client(Client),
  ClientConfig = kafka_test_helper:client_config() ++ ClientConfig0 ++ ClientConfig1,
  ok = brod:start_client(?HOSTS, Client, ClientConfig),
  ok = brod:start_producer(Client, Topic, ProducerConfig),
  try ?MODULE:Case(standalone_consumer) of
    true ->
      ok
  catch
    error : function_clause ->
      ConsumerCfg = consumer_config(),
      ok = brod:start_consumer(Client, Topic, ConsumerCfg)
  end,
  [{client, Client}, {client_config, ClientConfig} | Config].

end_per_testcase(Case, Config) ->
  try
    ?MODULE:Case({'end', Config})
  catch
    error : function_clause ->
      ok
  end,
  ct:pal("=== ~p end ===", [Case]),
  Client = ?config(client),
  try
    Ref = erlang:monitor(process, whereis(Client)),
    brod:stop_client(Client),
    receive
      {'DOWN', Ref, process, _Pid, _} -> ok
    end
  catch _ : _ ->
    ok
  end.

all() ->
  Cases = [F || {F, _A} <- module_info(exports),
                  case atom_to_list(F) of
                    "t_" ++ _ -> true;
                    _         -> false
                  end],
  Filter = fun(Case) ->
               try
                 ?MODULE:Case(kafka_version_match)
               catch
                 _:_ ->
                   true
               end
           end,
  lists:filter(Filter, Cases).

%%%_* Test functions ===========================================================

%% produce two transactions, abort the first and commit the second
%% messages fetched back should only contain the committed message
%% i.e. aborted messages (testing with isolation_level=read_committed)
%% should be dropped, control messages (transaction abort) should be dropped
t_drop_aborted(kafka_version_match) ->
  has_txn();
t_drop_aborted(Config) when is_list(Config) ->
  test_drop_aborted(Config, true),
  case kafka_test_helper:kafka_version() of
    {Major, _} when Major < 1 ->
      test_drop_aborted(Config, false);
    _ ->
      ok
  end.

%% When QueryApiVsn is set to false,
%% brod will use lowest supported API version.
%% This is to test fethcing transactional messages using old version API
test_drop_aborted(Config, QueryApiVsn) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  TxnProduceFun =
    fun(CommitOrAbort) ->
        TxnId = make_transactional_id(),
        {ok, Conn} = connect_txn_coordinator(TxnId, ?config(client_config)),
        {ok, TxnCtx} = ?RETRY(kpro:txn_init_ctx(Conn, TxnId), 10),
        ok = kpro:txn_send_partitions(TxnCtx, [{Topic, Partition}]),
        Key = bin([atom_to_list(CommitOrAbort), "-", make_unique_key()]),
        Vsn = 3, %% lowest API version which supports transactional produce
        Opts = #{txn_ctx => TxnCtx, first_sequence => 0},
        Batch = [#{key => Key, value => <<>>}],
        ProduceReq = kpro_req_lib:produce(Vsn, Topic, Partition, Batch, Opts),
        {ok, LeaderConn} =
          brod_client:get_leader_connection(Client, Topic, Partition),
        {ok, ProduceRsp} = kpro:request_sync(LeaderConn, ProduceReq, 5000),
        {ok, Offset} = brod_utils:parse_rsp(ProduceRsp),
        case CommitOrAbort of
          commit -> ok = kpro:txn_commit(TxnCtx);
          abort -> ok = kpro:txn_abort(TxnCtx)
        end,
        ok = kpro:close_connection(Conn),
        {Offset, Key}
    end,
  {Offset1, Key1} = TxnProduceFun(abort),
  {Offset2, Key2} = TxnProduceFun(commit),
  Cfg = [{query_api_versions, QueryApiVsn} | ?config(client_config)],
  Fetch =
    fun(Offset, Opts) ->
        {ok, {_HighWmOffset, Msgs}} =
          brod:fetch({?HOSTS, Cfg}, Topic, Partition, Offset, Opts),
          Msgs
    end,
  case QueryApiVsn of
    true ->
      %% Always expect only one message in fetch result: the committed
      [Msg] = Fetch(Offset1, #{}),
      [Msg] = Fetch(Offset1, #{min_bytes => 0, max_bytes => 1}),
      [Msg] = Fetch(Offset1, #{min_bytes => 0, max_bytes => 12}),
      [Msg] = Fetch(Offset1 + 1, #{}),
      [Msg] = Fetch(Offset2, #{}),
      ?assertMatch(#kafka_message{offset = Offset2, key = Key2}, Msg);
    false ->
      %% Kafka sends aborted batches to old version clients!
      Msgs = Fetch(Offset1, #{max_bytes => 1000}),
      ?assertMatch([#kafka_message{offset = Offset1, key = Key1},
                    #kafka_message{offset = Offset2, key = Key2}
                   ], Msgs)
  end.

%% produce three transactions in the order: commit, abort, commit
%% with read_committed isolation, only the two committed messages should
%% be visible — the aborted message in between (and both control batches)
%% must be dropped
t_drop_aborted_same_producer(kafka_version_match) ->
  has_txn();
t_drop_aborted_same_producer(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  %% the same producer_id is reused for all three transactions.
  TxnId = make_transactional_id(),
  {ok, Conn} = connect_txn_coordinator(TxnId, ?config(client_config)),
  TxnProduceFun =
    fun(CommitOrAbort) ->
        {ok, TxnCtx} = ?RETRY(kpro:txn_init_ctx(Conn, TxnId), 10),
        ok = kpro:txn_send_partitions(TxnCtx, [{Topic, Partition}]),
        Key = bin([atom_to_list(CommitOrAbort), "-", make_unique_key()]),
        Vsn = 3, %% lowest API version which supports transactional produce
        Opts = #{txn_ctx => TxnCtx, first_sequence => 0},
        Batch = [#{key => Key, value => <<>>}],
        ProduceReq = kpro_req_lib:produce(Vsn, Topic, Partition, Batch, Opts),
        {ok, LeaderConn} =
          brod_client:get_leader_connection(Client, Topic, Partition),
        {ok, ProduceRsp} = kpro:request_sync(LeaderConn, ProduceReq, 5000),
        {ok, Offset} = brod_utils:parse_rsp(ProduceRsp),
        case CommitOrAbort of
          commit -> ok = kpro:txn_commit(TxnCtx);
          abort -> ok = kpro:txn_abort(TxnCtx)
        end,
        {Offset, Key}
    end,
  {Offset1, Key1} = TxnProduceFun(commit),
  {_OffsetA, _KeyA} = TxnProduceFun(abort),
  {Offset3, Key3} = TxnProduceFun(commit),
  ok = kpro:close_connection(Conn),
  Cfg = [{query_api_versions, true} | ?config(client_config)],
  Fetch =
    fun(Offset, Opts) ->
        {ok, {_HighWmOffset, Msgs}} =
          brod:fetch({?HOSTS, Cfg}, Topic, Partition, Offset, Opts),
        Msgs
    end,
  ?assertMatch([#kafka_message{offset = Offset1, key = Key1},
                #kafka_message{offset = Offset3, key = Key3}],
               Fetch(Offset1, #{max_bytes => 1000})),
  ?assertMatch([#kafka_message{offset = Offset3, key = Key3}],
               Fetch(Offset1 + 1, #{max_bytes => 1000})),
  ?assertMatch([#kafka_message{offset = Offset3, key = Key3}],
               Fetch(Offset3, #{max_bytes => 1000})).

t_wait_for_unstable_offsets(kafka_version_match) ->
  has_txn();
t_wait_for_unstable_offsets(Config) when is_list(Config) ->
  t_wait_for_unstable_offsets({run, Config});
t_wait_for_unstable_offsets({run, Config}) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  TxnId = make_transactional_id(),
  {ok, Conn} = connect_txn_coordinator(TxnId, ?config(client_config)),
  %% ensure we have enough time to test before expire
  TxnOpts = #{txn_timeout => timer:seconds(30)},
  {ok, TxnCtx} = ?RETRY(kpro:txn_init_ctx(Conn, TxnId, TxnOpts), 10),
  ok = kpro:txn_send_partitions(TxnCtx, [{Topic, Partition}]),
  %% Send one message in this transaction, return the offset in kafka
  ProduceFun =
    fun(Seqno, Msg) ->
      Vsn = 3, %% lowest API version which supports transactional produce
      Opts = #{txn_ctx => TxnCtx, first_sequence => Seqno},
      Batch = [#{value => Msg}],
      ProduceReq = kpro_req_lib:produce(Vsn, Topic, Partition, Batch, Opts),
      {ok, LeaderConn} =
          brod_client:get_leader_connection(Client, Topic, Partition),
      {ok, ProduceRsp} = kpro:request_sync(LeaderConn, ProduceReq, 5000),
      {ok, Offset} = brod_utils:parse_rsp(ProduceRsp),
      Offset
    end,
  Seqnos = lists:seq(0, 100),
  Msgs = [{Seqno, iolist_to_binary(make_ts_str())} || Seqno <- Seqnos],
  Offsets = [{Seqno, ProduceFun(Seqno, Msg)} || {Seqno, Msg} <- Msgs],
  {_, BaseOffset} = hd(Offsets),
  {_, LastOffset} = lists:last(Offsets),
  Cfg = ?config(client_config),
  Fetch = fun(O) ->
              {ok, {StableOffset, MsgL}} =
                brod:fetch({?HOSTS, Cfg}, Topic, Partition, O,
                           #{max_wait_time => 100}),
              {StableOffset, MsgL}
          end,
  %% Transaction is not committed yet, fetch should not see anything
  ?assertMatch({BaseOffset, []}, Fetch(BaseOffset)),
  ?assertMatch({BaseOffset, []}, Fetch(BaseOffset + 1)),
  ?assertMatch({BaseOffset, []}, Fetch(LastOffset)),
  ?assertMatch({BaseOffset, []}, Fetch(LastOffset + 1)),
  ok = kpro:txn_commit(TxnCtx),
  ok = kpro:close_connection(Conn),
  %% A commit batch is appended behind last message
  %% commit batch is empty but takes one offset, hence + 2
  StableOffset = LastOffset + 2,
  {FetchedStableOffset, [FetchedFirstMsg | _]} = Fetch(BaseOffset),
  {_, ExpectedMsg} = hd(Msgs),
  ?assertMatch(#kafka_message{value = ExpectedMsg}, FetchedFirstMsg),
  ?assertEqual(StableOffset, FetchedStableOffset),
  ?assertMatch({StableOffset, [_ | _]}, Fetch(BaseOffset + 1)),
  ?assertMatch({StableOffset, []}, Fetch(StableOffset)),
  ok.

%% Produce large(-ish) transactional batches, then abort them all
%% try fetch from offsets in the middle of large batches,
%% expect no delivery of any aborted batches.
t_fetch_aborted_from_the_middle(kafka_version_match) ->
  has_txn();
t_fetch_aborted_from_the_middle(Config) when is_list(Config) ->
  test_fetch_aborted_from_the_middle(Config).

test_fetch_aborted_from_the_middle(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  TxnId = make_transactional_id(),
  {ok, Conn} = connect_txn_coordinator(TxnId, ?config(client_config)),
  {ok, TxnCtx} = ?RETRY(kpro:txn_init_ctx(Conn, TxnId), 10),
  ok = kpro:txn_send_partitions(TxnCtx, [{Topic, Partition}]),
  %% make a large-ish message
  MkMsg = fun(Key) ->
              #{ key => Key
               , value => bin(lists:duplicate(10000, 0))
               }
          end,
  %% produce a non-transactional message
  Send =
    fun() ->
        Key = make_unique_key(),
        {ok, Offset} =
          brod:produce_sync_offset(Client, Topic, Partition, Key, <<>>),
        {Offset, Key}
    end,
  %% Send a transactional batch and return base offset
  SendTxn =
    fun(N) ->
        Keys = [make_unique_key() || _ <- lists:duplicate(N, 0)],
        Batch = [MkMsg(Key) || Key <- Keys],
        Seqno = case get({seqno, TxnId}) of
                  undefined -> 0;
                  S -> S
                end,
        put({seqno, TxnId}, Seqno + length(Batch)),
        Opts = #{txn_ctx => TxnCtx, first_sequence => Seqno},
        Vsn = 3, %% lowest API version which supports transactional produce
        Req = kpro_req_lib:produce(Vsn, Topic, Partition, Batch, Opts),
        {ok, Leader} =
          brod_client:get_leader_connection(Client, Topic, Partition),
        {ok, Rsp} = kpro:request_sync(Leader, Req, 5000),
        {ok, Offset} = brod_utils:parse_rsp(Rsp),
        {Offset, Keys}
    end,
  Cfg = ?config(client_config),
  Fetch =
    fun(Offset, Opts) ->
        {ok, {_HighWmOffset, Msgs}} =
          brod:fetch({?HOSTS, Cfg}, Topic, Partition, Offset, Opts),
        lists:map(fun(#kafka_message{key = Key, offset = OffsetX}) ->
                      {OffsetX, Key}
                  end, Msgs)
    end,
  {OffsetBgn, KeyBgn} = Send(), %% the begin mark
  {Offset1, _Keys1} = SendTxn(10),
  {Offset2, _Keys2} = SendTxn(20),
  ok = kpro:txn_abort(TxnCtx),
  ok = kpro:close_connection(Conn),
  {OffsetEnd, KeyEnd} = Send(), %% the end mark
  ?assertEqual([{OffsetBgn, KeyBgn}], Fetch(OffsetBgn, #{max_bytes => 12})),
  ?assertEqual([{OffsetEnd, KeyEnd}], Fetch(OffsetEnd, #{max_bytes => 100000})),
  ?assertEqual([{OffsetEnd, KeyEnd}], Fetch(Offset1, #{max_bytes => 12})),
  ?assertEqual([{OffsetEnd, KeyEnd}], Fetch(Offset1 + 1, #{max_bytes => 12})),
  ?assertEqual([{OffsetEnd, KeyEnd}], Fetch(Offset2, #{max_bytes => 12})),
  ok.

t_direct_fetch(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Key = make_unique_key(),
  Value = <<>>,
  ok = brod:produce_sync(Client, ?TOPIC, Partition, Key, Value),
  {ok, Offset} = brod:resolve_offset(?HOSTS, Topic, Partition,
                                     ?OFFSET_LATEST, ?config(client_config)),
  {ok, {_, [Msg]}} = brod:fetch({?HOSTS, ?config(client_config)},
                                 Topic, Partition, Offset - 1),
  {ok, {_, [Msg]}} = brod:fetch(Client, Topic, Partition, Offset - 1),
  ?assertEqual(Key, Msg#kafka_message.key),
  ok.

t_resolve_offset(Config) when is_list(Config) ->
  % Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  {ok, Offset} = brod:resolve_offset(?HOSTS, Topic, Partition,
                                     ?OFFSET_LATEST, ?config(client_config),
                                     #{timeout => timer:seconds(45)}),
  ?assert(is_integer(Offset)).

t_fold(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Nums = lists:seq(1, 100),
  Batch = [#{value => integer_to_binary(I)} || I <- Nums],
  {ok, Offset} =
    brod:produce_sync_offset(Client, ?TOPIC, Partition, <<>>, Batch),
  FoldF =
    fun F(#kafka_message{value = V}, Acc) -> {ok, F(binary_to_integer(V), Acc)};
        F(I, Acc) -> I + Acc
    end,
  Sum = lists:foldl(FoldF, 0, Nums),
  FetchOpts = #{max_bytes => 12},
  ?assertMatch({Sum, O, reached_end_of_partition}
                 when O =:= Offset + length(Nums),
    brod:fold(Client, Topic, Partition, Offset, FetchOpts, 0, FoldF, #{})),
  ?assertMatch({10, O, reached_message_count_limit}
                when O =:= Offset + 4,
    brod:fold(Client, Topic, Partition, Offset, FetchOpts,
              0, FoldF, #{message_count => 4})),
  ?assertMatch({SumX, O, reached_end_of_partition}
                when O =:= Offset + length(Nums) andalso SumX =:= Sum - 10,
    brod:fold(Client, Topic, Partition, Offset + 4, FetchOpts, 0, FoldF, #{})),
  ?assertMatch({10, _, reached_target_offset},
    brod:fold({?HOSTS, ?config(client_config)}, Topic, Partition, Offset,
              FetchOpts, 0, FoldF, #{reach_offset => Offset + 3})),
  ErrorFoldF =
    fun(#kafka_message{value = <<"5">>}, _) -> {error, <<"stop now">>};
       (#kafka_message{value = V}, Acc) -> {ok, binary_to_integer(V) + Acc}
    end,
  ?assertMatch({10, _, <<"stop now">>},
    brod:fold(Client, Topic, Partition, Offset, #{},
              0, ErrorFoldF, #{})),
  BadOffset = 1 bsl 63 - 1,
  ?assertMatch({0, BadOffset, {fetch_failure, offset_out_of_range}},
    brod:fold(Client, Topic, Partition, BadOffset, #{},
              0, ErrorFoldF, #{})),
  ok.

t_fold_transactions(kafka_version_match) ->
  has_txn();
t_fold_transactions(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Batch = [#{value => <<"one">>}, #{value => <<"two">>}],
  {ok, Tx} = brod:transaction(Client, <<"some_transaction">>, []),
  {ok, Offset} = brod:txn_produce(Tx, ?TOPIC, Partition, Batch),
  ok = brod:commit(Tx),
  FoldF =
    fun F(#kafka_message{value = V}, Acc) -> {ok, F(V, Acc)};
        F(V, Acc) -> [V | Acc]
    end,
  FetchOpts = #{max_bytes => 1},
  ?assertMatch({Result, O, reached_end_of_partition}
                when O =:= Offset + length(Batch) + 1 andalso length(Result) =:= 2,
    brod:fold(Client, Topic, Partition, Offset, FetchOpts, [], FoldF, #{})),
  ok.

%% This test case does not work with Kafka 0.9, not sure aobut 0.10 and 0.11
%% since all 0.x versions are old enough, we only try to verify this against
%% 1.x or newer
t_direct_fetch_with_small_max_bytes(kafka_version_match) ->
  {Major, _Minor} = kafka_test_helper:kafka_version(),
  Major > 1;
t_direct_fetch_with_small_max_bytes(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Key = make_unique_key(),
  Value = crypto:strong_rand_bytes(100),
  ok = brod:produce_sync(Client, ?TOPIC, Partition, Key, Value),
  {ok, Offset} = brod:resolve_offset(?HOSTS, Topic, Partition,
                                     ?OFFSET_LATEST, ?config(client_config)),
  {ok, {_, [Msg]}} =
    brod:fetch({?HOSTS, ?config(client_config)},
               Topic, Partition, Offset - 1, #{max_bytes => 1}),
  ?assertEqual(Key, Msg#kafka_message.key),
  ok.

%% Starting from version 3, Kafka no longer returns incomplete batch
%% for Fetch request v0, cannot test max_bytes expansion anymore.
t_direct_fetch_expand_max_bytes(kafka_version_match) ->
  {Major, _Minor} = kafka_test_helper:kafka_version(),
  Major < 3;
t_direct_fetch_expand_max_bytes({init, Config}) when is_list(Config) ->
  %% kafka returns empty message set when it's 0.9
  %% or when fetch request sent was version 0
  %% Avoid querying api version will make brod send v0 requests
  [{client_config, [{query_api_versions, false}]} | Config];
t_direct_fetch_expand_max_bytes(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Key = make_unique_key(),
  Value = crypto:strong_rand_bytes(100),
  ok = brod:produce_sync(Client, ?TOPIC, Partition, Key, Value),
  {ok, Offset} = brod:resolve_offset(?HOSTS, Topic, Partition,
                                    ?OFFSET_LATEST, ?config(client_config)),
  {ok, {_, [Msg]}} = brod:fetch({?HOSTS, ?config(client_config)},
                                Topic, Partition, Offset - 1,
                                #{max_bytes => 13}),
  ?assertEqual(Key, Msg#kafka_message.key),
  ok.

%% @doc Consumer should be smart enough to try greater max_bytes
%% when it's not great enough to fetch one single message
t_consumer_max_bytes_too_small(kafka_version_match) ->
  {Major, _Minor} = kafka_test_helper:kafka_version(),
  Major < 3;
t_consumer_max_bytes_too_small({init, Config}) ->
  meck:new(brod_kafka_request, [passthrough, no_passthrough_cover, no_history]),
  %% kafka returns empty message set when it's 0.9
  %% or when fetch request sent was version 0
  %% Avoid querying api version will make brod send v0 requests
  [{client_config, [{query_api_versions, false}]} | Config];
t_consumer_max_bytes_too_small({'end', _Config}) ->
  meck:unload(brod_kafka_request);
t_consumer_max_bytes_too_small(Config) ->
  Client = ?config(client),
  Partition = 0,
  brod:unsubscribe(Client, ?TOPIC, Partition),
  Key = make_unique_key(),
  ValueBytes = 2000,
  MaxBytes1 = 12, %% too small for even the header
  MaxBytes2 = size(Key) + ValueBytes,
  Tester = self(),
  F = fun(Conn, Topic, Partition1, BeginOffset, MaxWait,
          MinBytes, MaxBytes, IsolationLevel, LeaderEpoch) ->
        Tester ! {max_bytes, MaxBytes},
        meck:passthrough([Conn, Topic, Partition1, BeginOffset,
                          MaxWait, MinBytes, MaxBytes, IsolationLevel,
                          LeaderEpoch])
      end,
  %% Expect the fetch_request construction function called twice
  meck:expect(brod_kafka_request, fetch, F),
  Value = make_bytes(ValueBytes),
  Options = [{max_bytes, MaxBytes1}],
  {ok, ConsumerPid} =
    brod:subscribe(Client, self(), ?TOPIC, Partition, Options),
  ok = brod:produce_sync(Client, ?TOPIC, Partition, Key, Value),
  ok = wait_for_max_bytes_sequence([{'=', MaxBytes1},
                                    {'>', MaxBytes2}],
                                   _TriedCount = 0),
  ?WAIT_ONLY(
     {ConsumerPid, #kafka_message_set{messages = Messages}},
     begin
       [#kafka_message{key = KeyReceived, value = ValueReceived}] = Messages,
       ?assertEqual(Key, KeyReceived),
       ?assertEqual(Value, ValueReceived)
     end).

%% @doc Consumer should auto recover from connection down, subscriber should not
%% notice a thing except for a few seconds of break in data streaming.
%% Covers the case when connection is shared with other partition leaders
t_consumer_connection_restart_0(Config) ->
  ConsumerConfig = [{share_leader_conn, true} | consumer_config()],
  consumer_connection_restart(Config, ConsumerConfig).

%% @doc Consumer should auto recover from connection down, subscriber should not
%% notice a thing except for a few seconds of break in data streaming.
%% Covers the case when connection is NOT shared with other partition leaders
t_consumer_connection_restart_1(Config) ->
  ConsumerConfig = [{share_leader_conn, false} | consumer_config()],
  consumer_connection_restart(Config, ConsumerConfig).

consumer_connection_restart(Config, ConsumerConfig) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  %% ensure slow fetch
  ConsumerCfg = [ {prefetch_count, 0}
                , {prefetch_bytes, 0}
                , {min_bytes, 1}
                , {max_bytes, 12} %% ensure fetch exactly one message at a time
                | ConsumerConfig
                ],
  {ok, ConsumerPid} =
    brod_consumer:start_link(whereis(Client), Topic, Partition, ConsumerCfg),
  ProduceFun =
    fun(I) ->
      Value = Key= integer_to_binary(I),
      {ok, Offset} =
        brod:produce_sync_offset(Client, Topic, Partition, Key, Value),
      Offset
    end,
  NumsCnt = 100,
  Nums = lists:seq(1, NumsCnt),
  Offsets = lists:map(ProduceFun, Nums),
  ok = brod_consumer:subscribe(ConsumerPid, self(),
                               [{begin_offset, hd(Offsets)}]),
  ConnPid = brod_consumer:get_connection(ConsumerPid),
  MatchNum = fun(#kafka_message{key = N, value = N}, [H | T]) ->
                 ?assertEqual(binary_to_integer(N), H),
                 T
             end,
  Receive =
    fun(NumsIn, Timeout) ->
        receive
          {ConsumerPid, #kafka_message_set{messages = Msgs}} ->
            lists:foldl(MatchNum, NumsIn, Msgs)
        after Timeout -> error(timeout)
        end
    end,
  %% Match exactly one message
  Nums1 = Receive(Nums, 5000),
  ?assertError(timeout, Receive(Nums1, 100)),
  ?assertEqual(NumsCnt - 1, length(Nums1)),
  %% kill connection, expect a restart later
  exit(ConnPid, kill),
  ok = brod:consume_ack(ConsumerPid, hd(Offsets)),
  NewConnPid = wait_for_consumer_connection(ConsumerPid, ConnPid),
  Nums2 = Receive(Nums1, 5000),
  ?assertError(timeout, Receive(Nums2, 100)),
  ?assertEqual(NumsCnt - 2, length(Nums2)),
  case proplists:get_bool(share_leader_conn, ConsumerConfig) of
    true ->
      ?assertEqual({ok, NewConnPid},
                   brod_client:get_leader_connection(Client, Topic, Partition)),
      ok = brod_consumer:stop(ConsumerPid),
      ?assertNot(is_process_alive(ConsumerPid)),
      ?assert(is_process_alive(NewConnPid));
    false ->
      %% assert the consumer stops normally and kills its own connection
      Ref1 = erlang:monitor(process, NewConnPid),
      Ref2 = erlang:monitor(process, ConsumerPid),
      %% assert connection linked to consumer
      {links, Links} = process_info(ConsumerPid, links),
      ?assert(lists:member(NewConnPid, Links)),
      ok = brod_consumer:stop(ConsumerPid),
      Wait = fun() ->
        ?WAIT_ONLY({'DOWN', Ref, process, _, Reason},
        case Ref of
          Ref1 -> ?assertEqual(killed, Reason);
          Ref2 -> ?assertEqual(normal, Reason)
        end)
      end,
    Wait(),
    Wait()
  end,
  ok.

%% @doc same as t_consumer_connection_restart,
%% but test with brod_consumer started standalone.
%% i.e. not under brod_client's management
t_consumer_connection_restart_2(standalone_consumer) ->
  true;
t_consumer_connection_restart_2(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  %% ensure slow fetch
  ConsumerCfg = [ {prefetch_count, 0}
                , {prefetch_bytes, 0}
                , {min_bytes, 1}
                , {max_bytes, 12} %% ensure fetch exactly one message at a time
                | consumer_config()
                ],
  Bootstrap = {?HOSTS, ?config(client_config)},
  {ok, ConsumerPid} =
    brod_consumer:start_link(Bootstrap, Topic, Partition, ConsumerCfg),
  ProduceFun =
    fun(I) ->
      Value = Key= integer_to_binary(I),
      {ok, Offset} =
        brod:produce_sync_offset(Client, Topic, Partition, Key, Value),
      Offset
    end,
  NumsCnt = 100,
  Nums = lists:seq(1, NumsCnt),
  Offsets = lists:map(ProduceFun, Nums),
  ok = brod_consumer:subscribe(ConsumerPid, self(),
                               [{begin_offset, hd(Offsets)}]),
  ConnPid = brod_consumer:get_connection(ConsumerPid),
  MatchNum = fun(#kafka_message{key = N, value = N}, [H | T]) ->
                 ?assertEqual(binary_to_integer(N), H),
                 T
             end,
  Receive =
    fun(NumsIn, Timeout) ->
        receive
          {ConsumerPid, #kafka_message_set{messages = Msgs}} ->
            lists:foldl(MatchNum, NumsIn, Msgs)
        after Timeout -> error(timeout)
        end
    end,
  %% Match exactly one message
  Nums1 = Receive(Nums, 5000),
  ?assertError(timeout, Receive(Nums1, 100)),
  ?assertEqual(NumsCnt - 1, length(Nums1)),
  %% kill connection, expect a restart later
  exit(ConnPid, kill),
  ok = brod:consume_ack(ConsumerPid, hd(Offsets)),
  NewConnPid = wait_for_consumer_connection(ConsumerPid, ConnPid),
  Nums2 = Receive(Nums1, 5000),
  ?assertError(timeout, Receive(Nums2, 100)),
  ?assertEqual(NumsCnt - 2, length(Nums2)),
  %% assert the consumer stops normally and kills its own connection
  Ref1 = erlang:monitor(process, NewConnPid),
  Ref2 = erlang:monitor(process, ConsumerPid),
  %% assert connection linked to consumer
  {links, Links} = process_info(ConsumerPid, links),
  ?assert(lists:member(NewConnPid, Links)),
  ok = brod_consumer:stop(ConsumerPid),
  Wait = fun() ->
             ?WAIT_ONLY({'DOWN', Ref, process, _, Reason},
                        case Ref of
                          Ref1 -> ?assertEqual(killed, Reason);
                          Ref2 -> ?assertEqual(normal, Reason)
                        end)
         end,
  Wait(),
  Wait(),
  ok.

%% @doc Consumer should follow the partition leader to another broker,
%% consumers of other partitions should not notice a thing.
%% Covers the case when connection is shared with other partition leaders,
%% the connection to the old leader is kept.
t_consumer_leader_migration_0(kafka_version_match) ->
  has_leader_election_cli();
t_consumer_leader_migration_0({init, Config}) ->
  init_replicated_topic(Config);
t_consumer_leader_migration_0(Config) when is_list(Config) ->
  ConsumerConfig = [{share_leader_conn, true} | consumer_config()],
  consumer_leader_migration(Config, ConsumerConfig).

%% @doc Consumer should follow the partition leader to another broker,
%% consumers of other partitions should not notice a thing.
%% Covers the case when connection is NOT shared with other partition leaders,
%% the connection to the old leader is closed.
t_consumer_leader_migration_1(kafka_version_match) ->
  has_leader_election_cli();
t_consumer_leader_migration_1({init, Config}) ->
  init_replicated_topic(Config);
t_consumer_leader_migration_1(Config) when is_list(Config) ->
  %% share_leader_conn is not set, not shared is the default
  consumer_leader_migration(Config, consumer_config()).

consumer_leader_migration(Config, ConsumerConfig) ->
  Client = ?config(client),
  Topic = ?REPLICATED_TOPIC,
  IsShared = proplists:get_bool(share_leader_conn, ConsumerConfig),
  ok = brod:start_producer(Client, Topic, []),
  StartConsumer =
    fun(Partition) ->
        start_subscribed_consumer(Client, Topic, Partition, ConsumerConfig, 10)
    end,
  Endpoint = fun(Conn) ->
                 {ok, Ep} = kpro_connection:get_endpoint(Conn),
                 Ep
             end,
  ProduceAndReceive =
    fun(Consumer, Partition) ->
        {ok, Offset} =
          brod:produce_sync_offset(Client, Topic, Partition, <<"k">>, <<"v">>),
        ?WAIT({Consumer, #kafka_message_set{messages = [#kafka_message{offset = Offset}]}}, ok)
    end,
  Consumer0 = StartConsumer(0),
  Consumer1 = StartConsumer(1),
  Conn0 = brod_consumer:get_connection(Consumer0),
  Conn1 = brod_consumer:get_connection(Consumer1),
  OldLeader = Endpoint(Conn0),
  ?assertEqual(OldLeader, Endpoint(Conn1)),
  %% one connection to the leader when shared,
  %% otherwise each consumer is linked to its own
  ?assertEqual(IsShared, Conn0 =:= Conn1),
  ?assertEqual(not IsShared, is_linked(Consumer0, Conn0)),
  ?assertEqual(not IsShared, is_linked(Consumer1, Conn1)),
  _ = kafka_test_helper:migrate_partition_leader(Topic, 0),
  NewConn0 = wait_for_consumer_connection(Consumer0, Conn0),
  ?assertNotEqual(OldLeader, Endpoint(NewConn0)),
  ?assertEqual(Conn1, brod_consumer:get_connection(Consumer1)),
  ok = ProduceAndReceive(Consumer0, 0),
  ok = ProduceAndReceive(Consumer1, 1),
  ?assertEqual(IsShared, is_process_alive(Conn0)),
  ?assertNot(is_linked(Consumer0, Conn0)),
  ok = brod_consumer:stop(Consumer0),
  ok = brod_consumer:stop(Consumer1).

%% @doc Data stream should resume after re-subscribe starting from the
%% the last acked offset
t_consumer_resubscribe(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  ProduceFun =
    fun(I) ->
      Value = Key = integer_to_binary(I),
      brod:produce_sync(Client, Topic, Partition, Key, Value)
    end,
  ReceiveFun =
    fun(ExpectedSeqNo, Line) ->
      receive
        {_ConsumerPid, #kafka_message_set{messages = Messages}} ->
          #kafka_message{ offset = Offset
                        , key    = SeqNoBin
                        , value  = SeqNoBin
                        } = hd(Messages),
          SeqNo = list_to_integer(binary_to_list(SeqNoBin)),
          case SeqNo =:= ExpectedSeqNo of
            true  -> Offset;
            false -> ct:fail("unexpected message at line ~p, "
                             "key=value=~p, offset=~p",
                             [Line, SeqNo, Offset])
          end
      after 2000 ->
        ct:fail("timed out receiving kafka message set at line ~p", [Line])
      end
    end,
  {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition, []),
  ok = ProduceFun(0),
  ok = ProduceFun(1),
  Offset0 = ReceiveFun(0, ?LINE),
  ok = brod:consume_ack(ConsumerPid, Offset0),
  %% unsubscribe after ack 0
  ok = brod:unsubscribe(Client, Topic, Partition),
  {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition, []),
  Offset1 = ReceiveFun(1, ?LINE),
  %% unsubscribe before ack 1
  ok = brod:unsubscribe(Client, Topic, Partition),
  {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition, []),
  %% message 1 should be redelivered
  Offset1 = ReceiveFun(1, ?LINE),
  ok.

%% @doc brod_consumer should allow re-subscribing with a 'earliest'
%% offset even though the default begin_offset 'lastest'.
t_consumer_resubscribe_earliest(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  ProduceFun =
    fun(I) ->
      Value = Key = integer_to_binary(I),
      brod:produce_sync(Client, Topic, Partition, Key, Value)
    end,
  ReceiveFun =
    fun() ->
      receive
        {_ConsumerPid, #kafka_message_set{messages = Messages}} ->
          case hd(Messages) of
            #kafka_message{ offset = Offset
                          , key    = SeqNoBin
                          , value  = SeqNoBin
                          } ->
              {Offset, list_to_integer(binary_to_list(SeqNoBin))};
            #kafka_message{offset = Offset} ->
              {Offset, false}
          end
      after 2000 ->
        ct:fail("timed out receiving kafka message set", [])
      end
    end,
  {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition,
                                     [{begin_offset, ?OFFSET_LATEST}]),
  SeqBase = erlang:monotonic_time(),
  ok = ProduceFun(SeqBase),
  ok = ProduceFun(SeqBase + 1),
  {Offset0, SeqNoRec0} = ReceiveFun(),
  ?assertEqual(SeqNoRec0, SeqBase),
  ok = brod:consume_ack(ConsumerPid, Offset0),
  {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition,
                                     [{begin_offset, ?OFFSET_EARLIEST}]),
  {Offset1, SeqNoRec1} = ReceiveFun(),
  ?assert(Offset1 =< Offset0),
  ?assert(SeqNoRec1 =:= false orelse SeqNoRec1 =< SeqNoRec0),
  ok.

t_subscriber_restart(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  ProduceFun =
    fun(I) ->
      Value = Key = integer_to_binary(I),
      brod:produce_sync(Client, Topic, Partition, Key, Value)
    end,
  Parent = self(),
  %% function to consume one message then exit(normal)
  SubscriberFun =
    fun() ->
      {ok, ConsumerPid} = brod:subscribe(Client, self(), Topic, Partition, []),
      Parent ! {subscribed, self()},
      receive
        {ConsumerPid, #kafka_message_set{messages = Messages}} ->
          #kafka_message{ offset = Offset
                        , key    = SeqNoBin
                        , value  = SeqNoBin
                        } = hd(Messages),
          Parent ! {self(), binary_to_integer(SeqNoBin)},
          ok = brod:consume_ack(ConsumerPid, Offset),
          exit(normal)
      after 2000 ->
        ct:pal("timed out receiving kafka message set", []),
        exit(timeout)
      end
    end,
  {Subscriber0, _} = erlang:spawn_monitor(SubscriberFun),
  receive {subscribed, Subscriber0} -> ok end,
  ReceiveFun =
    fun(Subscriber, ExpectedSeqNo) ->
      receive {Subscriber, ExpectedSeqNo} -> ok
      after 3000 -> ct:fail("timed out receiving seqno ~p", [ExpectedSeqNo])
      end
    end,
  ok = ProduceFun(0),
  ok = ProduceFun(1),
  ok = ReceiveFun(Subscriber0, 0),
  receive {'DOWN', _, process, Subscriber0, normal} -> ok
  after 2000 -> ct:fail("timed out waiting for Subscriber0 to exit")
  end,
  {Subscriber1, _} = erlang:spawn_monitor(SubscriberFun),
  receive {subscribed, Subscriber1} -> ok end,
  ok = ReceiveFun(Subscriber1, 1),
  ok.

t_subscribe_with_unknown_offset(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Key = make_unique_key(),
  %% produce some random data just to make sure the partition is not empty
  ok = brod:produce_sync(Client, Topic, Partition, Key, Key),
  Options1 = [{begin_offset, 10000000000}],
  Options2 = [{sleep_ms, 0}, {begin_offset, -2}],
  {ok, Consumer} = brod:subscribe(Client, self(), Topic, Partition, Options1),
  {ok, Consumer} = brod:subscribe(Client, self(), Topic, Partition, Options2),
  receive
    {Consumer, #kafka_message_set{}} ->
      ok
  after 1000 ->
    ct:fail("timed out receiving kafka message set", [])
  end.

t_offset_reset_policy(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  Key0 = make_unique_key(),
  %% produce some random data just to make sure the partition is not empty
  ok = brod:produce_sync(Client, Topic, Partition, Key0, Key0),
  Options = [{sleep_ms, 0},
             {begin_offset, 10000000000}, %% make sure it's an unknown offset
             {offset_reset_policy, reset_to_earliest}],
  {ok, Consumer} = brod:subscribe(Client, self(), Topic, Partition, Options),
  receive
    {Consumer, #kafka_message_set{}} ->
      ok
  after 2000 ->
    ct:fail("timed out receiving kafka message set", [])
  end.

t_stop_kill(Config) when is_list(Config) ->
  {Pid, Mref} = spawn_monitor(fun() -> timer:sleep(100000) end),
  ?assert(is_process_alive(Pid)),
  ok = brod_consumer:stop_maybe_kill(Pid, 100),
  ?WAIT_ONLY({'DOWN', Mref, process, Pid, killed}, ok),
  ok = brod_consumer:stop_maybe_kill(Pid, 100).

%% Smoke test for `ListGroups` API.
t_smoke_list_groups(Config) when is_list(Config) ->
  [Endpoint] = ?HOSTS,
  ConnOpts = kafka_test_helper:client_config(),
  ?assertMatch({ok, Groups} when is_list(Groups), brod:list_groups(Endpoint, ConnOpts)),
  ok.

%% @doc Test check_connectivity function for brod_consumer.
t_check_connectivity(Config) when is_list(Config) ->
  Client = ?config(client),
  Topic = ?TOPIC,
  Partition = 0,
  ConsumerCfg = consumer_config(),
  {ok, ConsumerPid} =
    brod_consumer:start_link(whereis(Client), Topic, Partition, ConsumerCfg),
  %% Subscribe to establish connection
  {ok, Offset} = brod:resolve_offset(?HOSTS, Topic, Partition,
                                     ?OFFSET_LATEST, ?config(client_config)),
  ok = brod_consumer:subscribe(ConsumerPid, self(), [{begin_offset, Offset}]),
  Timeout = 5000,
  %% Wait for connection to be established
  WaitForConnection = fun() ->
    case brod_consumer:get_connection(ConsumerPid) of
      undefined -> false;
      Pid when is_pid(Pid) -> is_process_alive(Pid)
    end
  end,
  ?assertEqual(true, retry(WaitForConnection, 5)),
  %% Test 1: When connection is alive, should return ok
  ?assertEqual(ok, brod_consumer:check_connectivity(ConsumerPid, Timeout)),
  %% Verify connection exists
  ConnPid = brod_consumer:get_connection(ConsumerPid),
  ?assert(is_pid(ConnPid)),
  ?assert(is_process_alive(ConnPid)),
  %% Test 2: Kill connection, should return {error, disconnected}
  exit(ConnPid, kill),
  %% Wait for the consumer to detect the connection is dead
  %% Use retry mechanism similar to other tests
  WaitForDisconnected = fun() ->
    case brod_consumer:check_connectivity(ConsumerPid, 1000) of
      {error, disconnected} -> true;
      _ -> false
    end
  end,
  ?assertEqual(true, retry(WaitForDisconnected, 5)),
  %% Test 3: Suspend the pid, assert {error, {timeout, ...}}
  sys:suspend(ConsumerPid),
  ?assertMatch({error, {timeout, _}}, brod_consumer:check_connectivity(ConsumerPid, 100)),
  sys:resume(ConsumerPid),
  %% Wait for connection to be re-established after resuming
  WaitForReconnected = fun() ->
    case brod_consumer:check_connectivity(ConsumerPid, 1000) of
      ok -> true;
      _ -> false
    end
  end,
  ?assertEqual(true, retry(WaitForReconnected, 5)),
  %% Test 4: Test with non-existent PID, should return {error, Reason}
  FakePid = list_to_pid("<0.999.0>"),
  ?assertMatch({error, _}, brod_consumer:check_connectivity(FakePid, 1000)),
  %% Cleanup
  ok = brod_consumer:stop(ConsumerPid),
  ok.

%%%_* Help functions ===========================================================

%% os:timestamp should be unique enough for testing
make_unique_key() ->
  iolist_to_binary(["key-", make_ts_str()]).

make_ts_str() ->
  Ts = os:timestamp(),
  {{Y,M,D}, {H,Min,Sec}} = calendar:now_to_universal_time(Ts),
  {_, _, Micro} = Ts,
  S = io_lib:format("~4.4.0w-~2.2.0w-~2.2.0w:~2.2.0w:~2.2.0w:~2.2.0w.~6.6.0w",
                    [Y, M, D, H, Min, Sec, Micro]),
  lists:flatten(S).

make_bytes(Bytes) ->
  iolist_to_binary(lists:duplicate(Bytes, 0)).

%% Wait in a loop for the max_bytes to be tried in brod_consumer
%% The trigger of sending fetch request is non-deterministic
%% but the retry sequence should be at most 3 elements and monotonic
wait_for_max_bytes_sequence([], _Cnt) ->
  %% all expected max_bytes have been tried
  ok;
wait_for_max_bytes_sequence(_, 10) ->
  %% default sleep is 1 second, makes no sese to wait longer
  erlang:error(timeout);
wait_for_max_bytes_sequence([{Compare, MaxBytes} | Rest] = Waiting, Cnt) ->
  receive
    {max_bytes, Bytes} ->
      case Compare of
        '=' when Bytes =:= MaxBytes ->
          wait_for_max_bytes_sequence(Rest, 0);
        '>' when Bytes > MaxBytes ->
          wait_for_max_bytes_sequence(Rest, 0);
        _ when Bytes < MaxBytes ->
          %% still trying the old amx_bytes
          wait_for_max_bytes_sequence(Waiting, Cnt + 1);
        _ ->
          ct:fail("unexpected ~p, expecting ~p", [Bytes, {Compare, MaxBytes}])
      end;
    Other ->
      error(Other)
  after
    3000 ->
      ct:fail("timeout", [])
  end.

%% Make a random transactional id, so test cases would not interfere each other.
make_transactional_id() ->
  bin([atom_to_list(?MODULE), "-txn-", bin(rand())]).

bin(I) when is_integer(I) -> integer_to_binary(I);
bin(X) -> iolist_to_binary(X).

rand() -> rand:uniform(1000000).

connect_txn_coordinator(TxnId, Config) ->
  connect_txn_coordinator(TxnId, Config, 5, false).

%% Freshly setup kafka often fails on first few attempts for transaction
%% coordinator discovery, use a fail-retry loop to workaround
connect_txn_coordinator(_TxnId, _Config, 0, LastError) ->
  error({failed_to_connect_transaction_coordinator, LastError});
connect_txn_coordinator(TxnId, Config, RetriesLeft, _LastError) ->
  Args = #{type => txn, id => TxnId},
  case kpro:connect_coordinator(?HOSTS, Config, Args) of
    {ok, Conn} ->
      {ok, Conn};
    {error, Reason} ->
      timer:sleep(1000),
      connect_txn_coordinator(TxnId, Config, RetriesLeft - 1, Reason)
  end.

%% @doc A partition leader rejects fetch requests with an older leader epoch
%% than its own (fenced_leader_epoch), e.g. from a consumer with stale
%% metadata. The consumer looks up the leader again and continues from the
%% same offset, without a restart and without an offset reset.
%% Covers the case when the connection is shared with other partition workers.
t_fenced_leader_epoch_shared_conn(kafka_version_match) ->
  can_move_leader();
t_fenced_leader_epoch_shared_conn(Config) when is_list(Config) ->
  fenced_leader_epoch(Config, true).

%% @doc Same as t_fenced_leader_epoch_shared_conn, but the consumer
%% has its own connection to the partition leader.
t_fenced_leader_epoch_own_conn(kafka_version_match) ->
  can_move_leader();
t_fenced_leader_epoch_own_conn(Config) when is_list(Config) ->
  fenced_leader_epoch(Config, false).

fenced_leader_epoch(Config, ShareConn) ->
  ct:timetrap({seconds, 60}),
  Client = ?config(client),
  {Topic, Offsets} = prepare_leader_epoch_topic(Client),
  %% Move the leader, so that there is an older leader epoch to use
  Epoch = move_leader(Client, Topic),
  ?assert(Epoch > 0),
  %% The first leader lookup returns the old leader epoch
  ok = mock_leader_epochs(ShareConn, [Epoch - 1]),
  LogLevel = capture_fetch_errors(),
  try
    ConsumerPid = start_consumer(Client, Topic, ShareConn, hd(Offsets)),
    ?WAIT({fetch_error, Topic, 0, ?fenced_leader_epoch}, ok),
    %% The consumer is linked to this process: a restart fails the test.
    %% All messages arrive from the subscribed offset on: no offset reset.
    ?assertEqual(Offsets, receive_offsets(ConsumerPid, length(Offsets))),
    ok = assert_no_fetch_error(ConsumerPid),
    %% One lookup with the old epoch, then one that returns the real epoch
    ?assertEqual([], ets:lookup_element(?MODULE, stale_epochs, 2)),
    ok = brod_consumer:stop(ConsumerPid)
  after
    stop_capture_fetch_errors(LogLevel),
    meck:unload(kpro),
    ets:delete(?MODULE)
  end.

%% @doc A stale partition leader, which has not learned that another broker
%% has become the leader, rejects fetch requests with a newer leader epoch
%% than its own (unknown_leader_epoch). Here the newer epoch comes from a
%% committed offset, given as a subscribe option.
%% The consumer keeps its offset and waits until it finds the new leader,
%% even when the leader lookup returns the stale leader with its old epoch.
%% Covers the case when the connection is shared with other partition workers.
t_stale_leader_shared_conn(kafka_version_match) ->
  can_move_leader();
t_stale_leader_shared_conn(Config) when is_list(Config) ->
  stale_leader(Config, true).

%% @doc Same as t_stale_leader_shared_conn, but the consumer
%% has its own connection to the partition leader.
t_stale_leader_own_conn(kafka_version_match) ->
  can_move_leader();
t_stale_leader_own_conn(Config) when is_list(Config) ->
  stale_leader(Config, false).

%% @doc A consumer keeps its connection across subscriptions.
%% Without a committed leader epoch to fence a stale leader with,
%% it looks up the partition leader again on subscribe, and reconnects
%% if the leader has moved.
t_resubscribe_without_committed_leader_epoch(Config) when is_list(Config) ->
  Client = ?config(client),
  {Topic, [Offset | _]} = prepare_leader_epoch_topic(Client),
  ConsumerPid = start_consumer(Client, Topic, false, Offset),
  ResubscribeWith =
    fun(Options) ->
        ok = brod_consumer:unsubscribe(ConsumerPid, self()),
        ok = brod_consumer:subscribe(ConsumerPid, self(),
                                     [{begin_offset, Offset} | Options]),
        brod_consumer:get_connection(ConsumerPid)
    end,
  Resubscribe = fun() -> ResubscribeWith([]) end,
  Conn1 = brod_consumer:get_connection(ConsumerPid),
  meck:new(kpro, [passthrough, no_link]),
  try
    %% no committed leader epoch, the leader has not moved:
    %% the connection is kept
    ?assertEqual(Conn1, Resubscribe()),
    ?assertEqual(1, meck:num_calls(kpro, discover_partition_leader, '_')),
    %% the lookup fails: the connection is kept
    meck:expect(kpro, discover_partition_leader,
                fun(_, _, _, _) -> {error, timeout} end),
    ?assertEqual(Conn1, Resubscribe()),
    %% the leader has moved: a new connection to the leader
    meck:expect(kpro, discover_partition_leader,
                fun(_, _, _, _) -> {ok, {<<"moved.example">>, 9092}} end),
    Mref = erlang:monitor(process, Conn1),
    Conn2 = Resubscribe(),
    ?assert(is_pid(Conn2)),
    ?assertNotEqual(Conn1, Conn2),
    %% the old connection, owned by the consumer, is closed
    ?WAIT({'DOWN', Mref, process, Conn1, _}, ok),
    %% committed leader epoch known: no lookup, the connection is kept
    LeaderEpoch = max(0, leader_epoch(Client, Topic)),
    meck:reset(kpro),
    ?assertEqual(Conn2,
                 ResubscribeWith([{leader_epoch, LeaderEpoch}])),
    ?assertEqual(0, meck:num_calls(kpro, discover_partition_leader, '_'))
  after
    meck:unload(kpro)
  end,
  ok = brod_consumer:stop(ConsumerPid).

%% @doc Same as t_resubscribe_without_committed_leader_epoch, but the
%% consumer uses the client's connection to the leader.
t_resubscribe_without_committed_leader_epoch_shared_conn(Config)
  when is_list(Config) ->
  Client = ?config(client),
  {Topic, [Offset | _]} = prepare_leader_epoch_topic(Client),
  ConsumerPid = start_consumer(Client, Topic, true, Offset),
  ResubscribeWith =
    fun(Options) ->
        ok = brod_consumer:unsubscribe(ConsumerPid, self()),
        ok = brod_consumer:subscribe(ConsumerPid, self(),
                                     [{begin_offset, Offset} | Options]),
        brod_consumer:get_connection(ConsumerPid)
    end,
  Resubscribe = fun() -> ResubscribeWith([]) end,
  Conn = brod_consumer:get_connection(ConsumerPid),
  ?assert(is_pid(Conn)),
  meck:new(brod_client, [passthrough, no_link]),
  try
    %% no committed leader epoch, the leader has not moved:
    %% the connection is kept
    ?assertEqual(Conn, Resubscribe()),
    ?assertEqual(1, meck:num_calls(brod_client, get_leader_connection, '_')),
    %% the lookup fails: the connection is kept
    meck:expect(brod_client, get_leader_connection,
                fun(_, _, _) -> {error, timeout} end),
    ?assertEqual(Conn, Resubscribe()),
    %% committed leader epoch known: no lookup, the connection is kept
    LeaderEpoch = max(0, leader_epoch(Client, Topic)),
    meck:reset(brod_client),
    ?assertEqual(Conn, ResubscribeWith([{leader_epoch, LeaderEpoch}])),
    ?assertEqual(0, meck:num_calls(brod_client, get_leader_connection, '_'))
  after
    meck:unload(brod_client)
  end,
  ok = brod_consumer:stop(ConsumerPid).

stale_leader(Config, ShareConn) ->
  ct:timetrap({seconds, 60}),
  Client = ?config(client),
  {Topic, Offsets} = prepare_leader_epoch_topic(Client),
  Epoch = leader_epoch(Client, Topic),
  LogLevel = capture_fetch_errors(),
  try
    %% Another group member consumed from a newer leader and committed
    %% an offset with the newer leader epoch.
    ConsumerPid = start_consumer(Client, Topic, ShareConn, hd(Offsets),
                                 [{leader_epoch, Epoch + 1}]),
    %% The leader lookup keeps finding the old leader with the old epoch,
    %% the consumer keeps sending the newer one.
    ?WAIT({fetch_error, Topic, 0, ?unknown_leader_epoch}, ok),
    ?WAIT({fetch_error, Topic, 0, ?unknown_leader_epoch}, ok),
    ?WAIT({fetch_error, Topic, 0, ?unknown_leader_epoch}, ok),
    %% Reconnecting does not leak connections owned by the consumer
    {links, Links} = erlang:process_info(ConsumerPid, links),
    ?assert(length(Links -- [self()]) =< 1),
    receive
      {ConsumerPid, Msg} -> ct:fail("unexpected message: ~p", [Msg])
    after 0 ->
      ok
    end,
    %% The new leader takes over
    ?assert(move_leader(Client, Topic) > Epoch),
    %% All messages arrive from the subscribed offset on: no offset reset.
    ?assertEqual(Offsets, receive_offsets(ConsumerPid, length(Offsets))),
    ok = assert_no_fetch_error(ConsumerPid),
    ok = brod_consumer:stop(ConsumerPid)
  after
    stop_capture_fetch_errors(LogLevel)
  end.

%% Leader epochs are in Kafka 2.1 and later (Fetch v9, Metadata v7),
%% AlterPartitionReassignments in 2.4 and later.
can_move_leader() ->
  kafka_test_helper:kafka_version() >= {2, 4}.

%% Create a topic with one partition and one replica,
%% and produce some messages to it.
prepare_leader_epoch_topic(Client) ->
  Topic = iolist_to_binary(["brod_consumer_SUITE_leader_epoch_",
                            integer_to_list(rand())]),
  0 = kafka_test_helper:create_topic(Topic, 1, 1),
  ok = brod:start_producer(Client, Topic, []),
  ProduceFun =
    fun(I) ->
        Value = Key = integer_to_binary(I),
        {ok, Offset} = ?RETRY(brod:produce_sync_offset(Client, Topic, 0,
                                                       Key, Value), 10),
        Offset
    end,
  {Topic, lists:map(ProduceFun, lists:seq(1, 5))}.

start_consumer(Client, Topic, ShareConn, BeginOffset) ->
  start_consumer(Client, Topic, ShareConn, BeginOffset, []).

start_consumer(Client, Topic, ShareConn, BeginOffset, Options) ->
  ConsumerCfg = [{share_leader_conn, ShareConn} | consumer_config()],
  {ok, ConsumerPid} =
    brod_consumer:start_link(whereis(Client), Topic, 0, ConsumerCfg),
  ok = brod_consumer:subscribe(ConsumerPid, self(),
                               [{begin_offset, BeginOffset} | Options]),
  ConsumerPid.

leader_epoch(Client, Topic) ->
  {ok, {_Conn, Epoch}} =
    brod_client:get_leader_connection_and_epoch(Client, Topic, 0),
  Epoch.

%% Move partition 0 of the topic to another broker.
%% Return the new leader epoch.
move_leader(Client, Topic) ->
  {ok, Metadata} = brod_client:get_metadata(Client, Topic),
  [TopicMetadata] = kpro:find(topics, Metadata),
  [PartitionMetadata] = kpro:find(partitions, TopicMetadata),
  Leader = kpro:find(leader_id, PartitionMetadata),
  NewLeader = hd([kpro:find(node_id, B) || B <- kpro:find(brokers, Metadata),
                                           kpro:find(node_id, B) =/= Leader]),
  Epoch0 = leader_epoch(Client, Topic),
  Body = #{ timeout_ms => 10000
          , topics => [#{ name => Topic
                        , partitions => [#{ partition_index => 0
                                          , replicas => [NewLeader]
                                          }]
                        }]
          },
  Req = kpro:make_request(alter_partition_reassignments, 0, Body),
  {ok, Controller} = kpro:connect_controller(?HOSTS, #{}),
  try
    {ok, #kpro_rsp{msg = Rsp}} = kpro:request_sync(Controller, Req, 10000),
    ?assertMatch(#{ error_code := no_error
                  , responses := [#{partitions := [#{error_code := no_error}]}]
                  }, Rsp)
  after
    kpro:close_connection(Controller)
  end,
  %% Wait until the new leader is in the metadata and serves fetches:
  %% right after the move it may still answer not_leader_for_partition.
  WaitFun =
    fun() ->
        case brod_client:get_leader_connection_and_epoch(Client, Topic, 0) of
          {ok, {Conn, Epoch}} when Epoch > Epoch0 ->
            case brod:fetch(Conn, Topic, 0, 0) of
              {ok, _} -> {ok, Epoch};
              {error, Reason} -> {error, Reason}
            end;
          _ ->
            {error, Epoch0}
        end
    end,
  {ok, Epoch} = ?RETRY(WaitFun(), 30),
  ct:pal("~s-0 moved from broker ~p to ~p, leader epoch ~p -> ~p",
         [Topic, Leader, NewLeader, Epoch0, Epoch]),
  Epoch.

%% Replace the leader epoch in the next leader lookups with the given ones.
mock_leader_epochs(ShareConn, StaleEpochs) ->
  ?MODULE = ets:new(?MODULE, [named_table, public]),
  true = ets:insert(?MODULE, {stale_epochs, StaleEpochs}),
  ok = meck:new(kpro, [passthrough, no_link]),
  case ShareConn of
    true ->
      %% brod_client looks up the leader for consumers that share
      %% its connections
      meck:expect(kpro, discover_partition_leader_with_epoch,
                  fun(Conn, Topic, Partition, Timeout) ->
                      use_stale_epoch(
                        meck:passthrough([Conn, Topic, Partition, Timeout]))
                  end);
    false ->
      meck:expect(kpro, connect_partition_leader_with_epoch,
                  fun(Endpoints, ConnCfg, Topic, Partition) ->
                      use_stale_epoch(
                        meck:passthrough([Endpoints, ConnCfg, Topic,
                                          Partition]))
                  end)
  end.

use_stale_epoch({ok, {LeaderOrConn, Epoch}}) ->
  case ets:lookup_element(?MODULE, stale_epochs, 2) of
    [StaleEpoch | Rest] ->
      true = ets:insert(?MODULE, {stale_epochs, Rest}),
      ct:pal("leader epoch ~p replaced with ~p", [Epoch, StaleEpoch]),
      {ok, {LeaderOrConn, StaleEpoch}};
    [] ->
      {ok, {LeaderOrConn, Epoch}}
  end;
use_stale_epoch(Error) ->
  Error.

%% Fetch errors handled by the consumer never reach the subscriber.
assert_no_fetch_error(ConsumerPid) ->
  receive
    {ConsumerPid, #kafka_fetch_error{} = FetchError} ->
      ct:fail("unexpected fetch error: ~p", [FetchError])
  after 0 ->
    ok
  end.

%% Send the consumer's fetch errors to this process.
%% Return the previous primary log level.
capture_fetch_errors() ->
  #{level := Level} = logger:get_primary_config(),
  ok = logger:set_primary_config(level, info),
  ok = logger:add_handler(?MODULE, ?MODULE,
                          #{config => #{pid => self()}, level => info}),
  Level.

stop_capture_fetch_errors(LogLevel) ->
  ok = logger:remove_handler(?MODULE),
  ok = logger:set_primary_config(level, LogLevel).

log(#{msg := {"Fetch error ~s-~p: ~p", [Topic, Partition, ErrorCode]}},
    #{config := #{pid := Pid}}) ->
  Pid ! {fetch_error, Topic, Partition, ErrorCode},
  ok;
log(_Event, _Config) ->
  ok.

receive_offsets(ConsumerPid, Count) ->
  receive_offsets(ConsumerPid, Count, []).

receive_offsets(_ConsumerPid, Count, Acc) when length(Acc) >= Count ->
  lists:sublist(Acc, Count);
receive_offsets(ConsumerPid, Count, Acc) ->
  receive
    {ConsumerPid, #kafka_message_set{messages = Msgs}} ->
      Offsets = [O || #kafka_message{offset = O} <- Msgs],
      ok = brod:consume_ack(ConsumerPid, lists:last(Offsets)),
      receive_offsets(ConsumerPid, Count, Acc ++ Offsets)
  after 5000 ->
    error({timeout, Acc})
  end.

consumer_config() -> [{max_wait_time, 1000}, {sleep_timeout, 10}].

retry(_F, 0) -> error(timeout);
retry(F, Seconds) ->
  case F() of
    false ->
      timer:sleep(1000),
      retry(F, Seconds - 1);
    Value ->
      Value
  end.

%% The topic setup moves partition leaders. Right after that, the first
%% leader lookup may still reach the old leader, and resolving the begin
%% offset fails with not_leader_for_partition. Start the consumer again.
start_subscribed_consumer(Client, Topic, Partition, ConsumerConfig, Retries) ->
  {ok, Pid} = brod_consumer:start_link(whereis(Client), Topic,
                                       Partition, ConsumerConfig),
  case brod_consumer:subscribe(Pid, self(), [{begin_offset, latest}]) of
    ok ->
      Pid;
    {error, _Reason} when Retries > 0 ->
      ok = brod_consumer:stop(Pid),
      timer:sleep(1000),
      start_subscribed_consumer(Client, Topic, Partition, ConsumerConfig,
                                Retries - 1);
    {error, Reason} ->
      error({subscribe_failed, Topic, Partition, Reason})
  end.

wait_for_consumer_connection(Consumer, OldConn) ->
  F = fun() ->
          Pid = brod_consumer:get_connection(Consumer),
          Pid =/= undefined andalso Pid =/= OldConn andalso Pid
      end,
  retry(F, 5).

is_linked(Pid, OtherPid) ->
  {links, Links} = process_info(Pid, links),
  lists:member(OtherPid, Links).

has_leader_election_cli() ->
  {Major, _} = kafka_test_helper:kafka_version(),
  Major >= 3.

%% Partition 0 and 1 get the same leader
init_replicated_topic(Config) ->
  Topic = ?REPLICATED_TOPIC,
  _ = kafka_test_helper:delete_topic(Topic),
  0 = kafka_test_helper:create_topic(Topic, 2, 2),
  Leader0 = kafka_test_helper:partition_leader(Topic, 0),
  case kafka_test_helper:partition_leader(Topic, 1) of
    Leader0 ->
      ok;
    _ ->
      {_, Leader0} = kafka_test_helper:migrate_partition_leader(Topic, 1),
      ok
  end,
  Config.

has_txn() ->
  case kafka_test_helper:kafka_version() of
    {0, Minor} when Minor < 11 ->
      false;
    _ ->
      true
  end.

%%%_* Emacs ====================================================================
%%% Local Variables:
%%% allout-layout: t
%%% erlang-indent-level: 2
%%% End:
