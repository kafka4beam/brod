%%%
%%%   Copyright (c) 2015-2021 Klarna Bank AB (publ)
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
-module(brod_group_coordinator_SUITE).
-define(CLIENT_ID, ?MODULE).
-define(OTHER_CLIENT_ID, other_coordinator_id).
-define(TOPIC, <<"brod-group-coordinator">>).
-define(TOPIC1, <<"brod-group-coordinator-1">>).
-define(GROUP, <<"brod-group-coordinator">>).
-define(PARTITION, 0).

%% Test framework
-export([ init_per_suite/1
        , end_per_suite/1
        , common_init_per_testcase/2
        , common_end_per_testcase/2
        , suite/0
        ]).

%% brod coordinator callbacks
-export([ assignments_revoked/1
        , assignments_received/4
        ]).

-export([ init/2
        , handle_message/4
        ]).

%% Test cases
-export([ t_acks_during_revoke/1
        , t_subscriber_commit_during_revoke/1
        , t_commit_offsets_without_connection/1
        , t_update_topics_triggers_rebalance/1
        , t_offset_fetch_minus_one_falls_back_to_reset_policy/1
        , t_committed_offset_zero_starts_from_earliest/1
        , t_member_id_required_dynamic_member/1
        , t_static_member_falls_back_on_old_broker/1
        , t_static_member_does_not_leave_group/1
        , t_fenced_static_member_retries_by_default/1
        , t_fenced_static_member_stops/1
        , t_commit_leader_epoch/1
        ]).

-define(assert_receive(Pattern, Return),
  receive
    Pattern -> Return
  after
    30000 -> ct:fail(erlang:process_info(self(), messages))
  end).

-include_lib("snabbkaffe/include/ct_boilerplate.hrl").
-include_lib("kafka_protocol/include/kpro.hrl").
-include("brod.hrl").

%%%_* ct callbacks =============================================================

suite() -> [{timetrap, {seconds, 60}}].

init_per_suite(Config) -> Config.
end_per_suite(_Config) -> ok.

common_init_per_testcase(_Case, Config) ->
  {ok, _} = application:ensure_all_started(brod),
  BootstrapHosts = kafka_test_helper:bootstrap_hosts(),
  ClientConfig   = client_config(),
  ok = brod:start_client(BootstrapHosts, ?CLIENT_ID, ClientConfig),
  ok = brod:start_client(BootstrapHosts, ?OTHER_CLIENT_ID, ClientConfig),
  ok = brod:start_producer(?CLIENT_ID, ?TOPIC, _ProducerConfig = []),
  Config.

common_end_per_testcase(_Case, Config) when is_list(Config) ->
  ok = brod:stop_client(?CLIENT_ID),
  ok = brod:stop_client(?OTHER_CLIENT_ID),
  ok = application:stop(brod).

client_config() ->
  kafka_test_helper:client_config().

%%%_* Group coordinator callbacks ==============================================

assignments_revoked({Pid, Count}) ->
  Pid ! {assignments_revoked, Count},
  receive continue -> ok end,
  ok.

assignments_received({Pid, Count}, _MemberId, GenerationId, TopicAssignments) ->
  Pid ! {assignments_received, Count, GenerationId, TopicAssignments},
  ok.

init(_GroupId, {Parent, Marker}) ->
  {ok, {Parent, Marker}}.

handle_message(_Topic, _Partition, #kafka_message{value = Marker},
               {Parent, Marker} = State) ->
  Parent ! {handling_marker, self()},
  receive commit -> ok end,
  ok = brod_group_subscriber:commit(self()),
  {ok, ack, State};
handle_message(_Topic, _Partition, _Message, State) ->
  {ok, ack, State}.

%%%_* Test functions ===========================================================

t_subscriber_commit_during_revoke(Config) when is_list(Config) ->
  GroupId = iolist_to_binary(
              ["brod-grp-coord-commit-during-revoke-",
               integer_to_list(erlang:system_time())]),
  Marker = term_to_binary(make_ref()),
  {ok, Offset} =
    brod:produce_sync_offset(?CLIENT_ID, ?TOPIC, ?PARTITION, <<>>, Marker),
  {ok, Subscriber} =
    brod_group_subscriber:start_link(
      ?CLIENT_ID, GroupId, [?TOPIC],
      [{offset_commit_interval_seconds, 60}],
      [{begin_offset, earliest}], ?MODULE, {self(), Marker}),
  Coordinator = linked_coordinator(Subscriber),
  ?assert_receive({handling_marker, Subscriber}, ok),
  ok = sys:suspend(Coordinator),
  ok = brod_group_coordinator:update_topics(Coordinator, [?TOPIC]),
  Subscriber ! commit,
  wait_until(fun() -> has_commit_request(Coordinator) end),
  ok = sys:resume(Coordinator),
  wait_until(fun() -> committed_offset(GroupId) =:= Offset + 1 end),
  ?assert(is_process_alive(Subscriber)),
  ?assert(is_process_alive(Coordinator)),
  ok = brod_group_subscriber:stop(Subscriber).

linked_coordinator(Subscriber) ->
  {links, Links} = process_info(Subscriber, links),
  [Coordinator] =
    [Pid || Pid <- Links, is_pid(Pid),
            is_coordinator(proc_lib:initial_call(Pid))],
  Coordinator.

is_coordinator({brod_group_coordinator, init, _Args}) -> true;
is_coordinator(_) -> false.

has_commit_request(Coordinator) ->
  {messages, Messages} = process_info(Coordinator, messages),
  lists:any(fun({'$gen_cast', commit_offsets}) -> true;
               ({'$gen_call', _, {commit_offsets, _}}) -> true;
               (_) -> false
            end, Messages).

committed_offset(GroupId) ->
  {ok, Topics} = brod:fetch_committed_offsets(?CLIENT_ID, GroupId),
  Offsets = [O || T <- Topics, topic_name(T) =:= ?TOPIC,
                  P <- topic_partitions(T),
                  {?PARTITION, O} <- [partition_offset(P)]],
  case Offsets of
    [Offset] -> Offset;
    [] -> undefined
  end.

topic_name(#{name := Name}) -> Name;
topic_name(#{topic := Name}) -> Name.

topic_partitions(#{partitions := Partitions}) -> Partitions;
topic_partitions(#{partition_responses := Partitions}) -> Partitions.

partition_offset(#{partition_index := P, committed_offset := O}) -> {P, O};
partition_offset(#{partition := P, offset := O}) -> {P, O};
partition_offset(_) -> undefined.

wait_until(Fun) ->
  wait_until(Fun, 200).

wait_until(_Fun, 0) ->
  ct:fail(condition_not_met);
wait_until(Fun, Attempts) ->
  case Fun() of
    true -> ok;
    false ->
      timer:sleep(50),
      wait_until(Fun, Attempts - 1)
  end.


t_acks_during_revoke(Config) when is_list(Config) ->
  {ok, GroupCoordinator1Pid} =
    brod_group_coordinator:start_link(?CLIENT_ID, ?GROUP, [?TOPIC],
                                      _Config = [], ?MODULE, {self(), 1}),

  ?assert_receive({assignments_revoked, 1}, ok),
  GroupCoordinator1Pid ! continue,
  GenerationId = ?assert_receive({assignments_received, 1, GId, _}, GId),

  {ok, Offset} =
    brod:produce_sync_offset(?CLIENT_ID, ?TOPIC, ?PARTITION, <<>>, <<1, 2, 3>>),

  {ok, {_, [_]}} = brod:fetch(?CLIENT_ID, ?TOPIC, ?PARTITION, Offset),

  {ok, GroupCoordinator2Pid} =
    brod_group_coordinator:start_link(?OTHER_CLIENT_ID, ?GROUP, [?TOPIC],
                                      [], ?MODULE, {self(), 2}),

  %% Allow new partition to be started
  ?assert_receive({assignments_revoked, 2}, ok),
  GroupCoordinator2Pid ! continue,

  %% We only ack when we are inside assignments_revoked
  ?assert_receive({assignments_revoked, 1}, ok),
  brod_group_coordinator:ack(GroupCoordinator1Pid, GenerationId,
                             ?TOPIC, ?PARTITION, Offset),
  GroupCoordinator1Pid ! continue,

  TopicAssignments1 = ?assert_receive({assignments_received, 1, _, TA1}, TA1),
  TopicAssignments2 = ?assert_receive({assignments_received, 2, _, TA2}, TA2),
  Assignments = TopicAssignments1 ++ TopicAssignments2,

  %% The assignment needs to start at the chosen offset.
  ?assertMatch( [ok]
              , [ok || #brod_received_assignment{
                         partition=?PARTITION,
                         begin_offset=BeginOffset
                       } <- Assignments,
                       BeginOffset == Offset + 1]
              ),

  ok.

t_commit_offsets_without_connection(Config) when is_list(Config) ->
  GroupId = list_to_binary(
              "brod-grp-coord-no-connection-" ++
              integer_to_list(erlang:unique_integer([positive]))),
  {ok, CoordinatorPid} =
    brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                      _Config = [], ?MODULE, {self(), 1}),
  unlink(CoordinatorPid),
  try
    ?assert_receive({assignments_revoked, 1}, ok),
    CoordinatorPid ! continue,
    ?assert_receive({assignments_received, 1, _, _}, ok),
    %% `connection` is the seventh state record field, at tuple index 8.
    _ = sys:replace_state(
          CoordinatorPid, fun(State) -> setelement(8, State, undefined) end),
    ?assertEqual(
       {error, {connection_down, noproc}},
       brod_group_coordinator:commit_offsets(
         CoordinatorPid, [{{?TOPIC, ?PARTITION}, 0}])),
    ?assert(is_process_alive(CoordinatorPid)),
    ?assert_receive({assignments_revoked, 1}, ok)
  after
    MRef = erlang:monitor(process, CoordinatorPid),
    exit(CoordinatorPid, kill),
    receive {'DOWN', MRef, process, CoordinatorPid, _} -> ok end
  end.

t_update_topics_triggers_rebalance(Config) when is_list(Config) ->
  {ok, GroupCoordinatorPid} =
    brod_group_coordinator:start_link(?CLIENT_ID, ?GROUP, [?TOPIC],
                                      _Config = [], ?MODULE, {self(), 1}),
  ?assert_receive({assignments_revoked, 1}, ok),
  GroupCoordinatorPid ! continue,
  GenerationId1 = ?assert_receive({assignments_received, 1, GId1, _}, GId1),
  brod_group_coordinator:update_topics(GroupCoordinatorPid, [?TOPIC1]),
  ?assert_receive({assignments_revoked, 1}, ok),
  GroupCoordinatorPid ! continue,
  {GenerationId2, TopicAssignments} =
    ?assert_receive({assignments_received, 1, GId2, TA}, {GId2, TA}),
  ?assert(GenerationId2 > GenerationId1),
  ?assert(lists:all(
            fun(#brod_received_assignment{topic=Topic}) ->
              Topic == ?TOPIC1
            end, TopicAssignments)).

%% When Kafka's OffsetFetch returns committed_offset=-1 (error_code=NONE), it
%% means "no committed offset exists" (e.g. new group, topic recreated,
%% offsets.retention.minutes expired). Previously the partition was silently
%% dropped, begin_offset became `undefined', and brod_group_subscriber fell
%% back to the consumer's default begin_offset with no log.
%%
%% After the fix the assignment carries begin_offset=undefined for those
%% partitions and the subscriber resolves it via the consumer config's
%% begin_offset / offset_reset_policy with a log entry. With
%% reset_to_earliest, the consumer's first Fetch request must target
%% offset 0, not "latest".
t_offset_fetch_minus_one_falls_back_to_reset_policy({init, Config}) ->
  meck:new(brod_utils, [passthrough]),
  meck:new(brod_kafka_request, [passthrough]),
  Config;
t_offset_fetch_minus_one_falls_back_to_reset_policy({'end', _Config}) ->
  meck:unload(brod_kafka_request),
  meck:unload(brod_utils),
  ok;
t_offset_fetch_minus_one_falls_back_to_reset_policy(Config) when is_list(Config) ->
  Topic = ?TOPIC,
  %% Topic has 3 partitions (created by setup-test-env.sh).
  Partitions = [0, 1, 2],
  %% Produce a message so the partition has a non-zero high-watermark.
  %% earliest is still offset 0 regardless of HWM.
  {ok, _} = brod:produce_sync_offset(?CLIENT_ID, Topic, ?PARTITION,
                                     <<>>, <<"msg">>),
  %% Inject a fake OffsetFetch response: committed_offset=-1 for every
  %% partition ("no committed offset").
  FakeBody = fake_offset_fetch_minus_one_body(Topic, Partitions),
  meck:expect(brod_utils, request_sync,
    fun(_Conn, #kpro_req{api = offset_fetch}, _Timeout) ->
        {ok, FakeBody};
       (Conn, Req, Timeout) ->
        meck:passthrough([Conn, Req, Timeout])
    end),
  %% Capture the offset arg of the first Kafka Fetch request per partition.
  Self = self(),
  meck:expect(brod_kafka_request, fetch,
    fun(Pid, T, P, Offset, WT, MinB, MaxB, IL, LeaderEpoch) ->
        Self ! {fetch, T, P, Offset},
        meck:passthrough([Pid, T, P, Offset, WT, MinB, MaxB, IL, LeaderEpoch])
    end),
  %% Start a real v2 subscriber with reset_to_earliest. A unique group id is
  %% not strictly required (the OffsetFetch meck overrides), but it avoids
  %% interacting with offsets committed by earlier test cases.
  GroupId = list_to_binary(
              "brod-grp-coord-no-commit-" ++
              integer_to_list(erlang:unique_integer([positive]))),
  ConsumerConfig = [{offset_reset_policy, reset_to_earliest}],
  {ok, SubscriberPid} =
    brod:start_link_group_subscriber_v2(
      #{ client          => ?CLIENT_ID
       , group_id        => GroupId
       , topics          => [Topic]
       , group_config    => []
       , consumer_config => ConsumerConfig
       , cb_module       => brod_test_group_subscriber
       , init_data       => #{}
       }),
  try
    FetchOffset = receive
                    {fetch, Topic, ?PARTITION, O} -> O
                  after 30000 ->
                    ct:fail({no_fetch_observed,
                             erlang:process_info(self(), messages)})
                  end,
    %% offset_reset_policy=reset_to_earliest => first fetch at offset 0.
    %% Pre-fix: would have been the HWM (>=1) since "latest" is the consumer
    %% default begin_offset.
    ?assertEqual(0, FetchOffset)
  after
    ok = brod_group_subscriber_v2:stop(SubscriberPid)
  end.

%% A committed offset of 0 (e.g. after an external reset to the start of a
%% partition that still begins at offset 0) must start the v2 subscriber at
%% the start of the partition. The worker turns a committed offset into an
%% acked offset by subtracting 1, and -1 is read as 'latest', so before the
%% fix the subscriber silently skipped everything already in the partition.
t_committed_offset_zero_starts_from_earliest({init, Config}) ->
  meck:new(brod_kafka_request, [passthrough]),
  Config;
t_committed_offset_zero_starts_from_earliest({'end', _Config}) ->
  meck:unload(brod_kafka_request),
  ok;
t_committed_offset_zero_starts_from_earliest(Config) when is_list(Config) ->
  Topic = ?TOPIC,
  %% A message in the partition makes 'latest' differ from its start.
  {ok, _} = brod:produce_sync_offset(?CLIENT_ID, Topic, ?PARTITION,
                                     <<>>, <<"msg">>),
  GroupId = list_to_binary(
              "brod-grp-coord-commit-zero-" ++
              integer_to_list(erlang:unique_integer([positive]))),
  %% Commit offset 0 to Kafka, as an external reset to earliest does.
  ok = brod_cg_commits:run(?CLIENT_ID, [ {id, GroupId}
                                       , {topic, Topic}
                                       , {offsets, [{?PARTITION, 0}]}
                                       ]),
  Self = self(),
  meck:expect(brod_kafka_request, fetch,
    fun(Pid, T, P, Offset, WT, MinB, MaxB, IL, LeaderEpoch) ->
        Self ! {fetch, T, P, Offset},
        meck:passthrough([Pid, T, P, Offset, WT, MinB, MaxB, IL, LeaderEpoch])
    end),
  %% No begin_offset in consumer config: the consumer default is 'latest',
  %% which is where the subscriber started before the fix.
  {ok, SubscriberPid} =
    brod:start_link_group_subscriber_v2(
      #{ client          => ?CLIENT_ID
       , group_id        => GroupId
       , topics          => [Topic]
       , group_config    => []
       , consumer_config => []
       , cb_module       => brod_test_group_subscriber
       , message_type    => message
       , init_data       => #{}
       }),
  try
    FetchOffset = receive
                    {fetch, Topic, ?PARTITION, O} -> O
                  after 30000 ->
                    ct:fail({no_fetch_observed,
                             erlang:process_info(self(), messages)})
                  end,
    {ok, Earliest} = brod:resolve_offset(kafka_test_helper:bootstrap_hosts(),
                                         Topic, ?PARTITION, earliest,
                                         client_config()),
    ?assertEqual(Earliest, FetchOffset)
  after
    ok = brod_group_subscriber_v2:stop(SubscriberPid)
  end.

%% KIP-394 / KAFKA-7950: when a dynamic member sends JoinGroup with an
%% empty `member_id', the broker (any Kafka >= 2.2 speaking JoinGroup v4+)
%% replies `error_code=MEMBER_ID_REQUIRED' with a freshly allocated id in
%% the body. brod must capture that id and retry; the previous behavior
%% threw the EC and discarded the id, then re-sent the JoinGroup with an
%% empty `member_id' again, looping until `max_rejoin_attempts'.
%%
%% Forcing `{group_instance_id, null}' here is what makes this case
%% exercise the dynamic-member path on every broker version brod CIs
%% against. With brod's default static `group_instance_id', Kafka 2.3+
%% takes the KIP-345 fast path and never sends MEMBER_ID_REQUIRED.
%% On Kafka 2.2 (no KIP-345) the path is taken regardless, but the
%% explicit `null' here keeps the case meaningful on the 3.x / 4.x CI
%% rows too.
t_member_id_required_dynamic_member(Config) when is_list(Config) ->
  GroupId = list_to_binary(
              "brod-grp-coord-member-id-required-" ++
              integer_to_list(erlang:unique_integer([positive]))),
  GroupConfig = [ {group_instance_id, null}
                  %% Allow the first attempt to fail with MEMBER_ID_REQUIRED
                  %% (expected KIP-394 handshake) and one retry to succeed.
                  %% Without the fix, the retry uses an empty member_id and
                  %% the broker replies MEMBER_ID_REQUIRED again — the cap
                  %% trips quickly so the case fails fast (<5s).
                , {max_rejoin_attempts, 3}
                ],
  {ok, CoordinatorPid} =
    brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                      GroupConfig, ?MODULE, {self(), 1}),
  try
    %% Without the fix: coordinator dies with `max_rejoin_attempts' before
    %% the first JoinGroup retry can succeed, and `assignments_received'
    %% never fires (test times out and ct:fails).
    ?assert_receive({assignments_revoked, 1}, ok),
    CoordinatorPid ! continue,
    ?assert_receive({assignments_received, 1, _, _}, ok)
  after
    unlink(CoordinatorPid),
    exit(CoordinatorPid, shutdown)
  end.

t_static_member_falls_back_on_old_broker(Config) when is_list(Config) ->
  case kafka_test_helper:kafka_version() of
    Vsn when Vsn >= {2, 3} ->
      {skip, "broker supports static group membership"};
    _ ->
      GroupId = unique_group_id("static-fallback"),
      GroupConfig = [{group_instance_id, <<"member-1">>}],
      {ok, CoordinatorPid} =
        brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                          GroupConfig, ?MODULE, {self(), 1}),
      try
        ?assert_receive({assignments_revoked, 1}, ok),
        CoordinatorPid ! continue,
        ?assert_receive({assignments_received, 1, _, _}, ok)
      after
        unlink(CoordinatorPid),
        exit(CoordinatorPid, shutdown)
      end
  end.

t_static_member_does_not_leave_group(Config) when is_list(Config) ->
  case kafka_test_helper:kafka_version() of
    Vsn when Vsn < {2, 3} ->
      {skip, "no static group membership"};
    _ ->
      GroupId = unique_group_id("static-restart"),
      StaticMemberID = <<"member-1">>,
      GroupConfig = [{group_instance_id, StaticMemberID}],
      {ok, Coordinator1} =
        brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                          GroupConfig, ?MODULE, {self(), 1}),
      ?assert_receive({assignments_revoked, 1}, ok),
      Coordinator1 ! continue,
      GenerationID1 =
        ?assert_receive({assignments_received, 1, GID1, _}, GID1),

      Ref = monitor(process, Coordinator1),
      unlink(Coordinator1),
      exit(Coordinator1, shutdown),
      ?assert_receive({'DOWN', Ref, process, Coordinator1, shutdown}, ok),

      {ok, Coordinator2} =
        brod_group_coordinator:start_link(?OTHER_CLIENT_ID, GroupId, [?TOPIC],
                                          GroupConfig, ?MODULE, {self(), 2}),
      try
        ?assert_receive({assignments_revoked, 2}, ok),
        Coordinator2 ! continue,
        GenerationID2 =
          ?assert_receive({assignments_received, 2, GID2, _}, GID2),
        ?assertEqual(GenerationID1, GenerationID2)
      after
        unlink(Coordinator2),
        exit(Coordinator2, shutdown)
      end
  end.

t_fenced_static_member_retries_by_default(Config) when is_list(Config) ->
  case kafka_test_helper:kafka_version() of
    Vsn when Vsn < {2, 3} ->
      {skip, "no static group membership"};
    _ ->
      GroupId = unique_group_id("static-fencing-retry"),
      GroupConfig =
        [ {group_instance_id, <<"member-1">>}
        , {heartbeat_rate_seconds, 30}
        , {rejoin_delay_seconds, 1}
        ],
      {ok, Coordinator1} =
        brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                          GroupConfig, ?MODULE, {self(), 1}),
      ?assert_receive({assignments_revoked, 1}, ok),
      Coordinator1 ! continue,
      ?assert_receive({assignments_received, 1, _, _}, ok),
      try
        {ok, Coordinator2} =
          brod_group_coordinator:start_link(?OTHER_CLIENT_ID, GroupId, [?TOPIC],
                                            GroupConfig, ?MODULE, {self(), 2}),
        try
          ?assert_receive({assignments_revoked, 2}, ok),
          Coordinator2 ! continue,
          ?assert_receive({assignments_received, 2, _, _}, ok),

          Coordinator1 ! lo_cmd_send_heartbeat,
          ?assert_receive({assignments_revoked, 1}, ok),
          ?assert(is_process_alive(Coordinator1)),
          Coordinator1 ! continue,
          ?assert_receive({assignments_received, 1, _, _}, ok),
          ?assert(is_process_alive(Coordinator1))
        after
          unlink(Coordinator2),
          exit(Coordinator2, shutdown)
        end
      after
        unlink(Coordinator1),
        exit(Coordinator1, shutdown)
      end
  end.

t_fenced_static_member_stops(Config) when is_list(Config) ->
  case kafka_test_helper:kafka_version() of
    Vsn when Vsn < {2, 3} ->
      {skip, "no static group membership"};
    _ ->
      GroupId = unique_group_id("static-fencing"),
      GroupConfig =
        [ {group_instance_id, <<"member-1">>}
        , {heartbeat_rate_seconds, 30}
        , {fenced_member_action, stop}
        ],
      {ok, Coordinator1} =
        brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                          GroupConfig, ?MODULE, {self(), 1}),
      ?assert_receive({assignments_revoked, 1}, ok),
      Coordinator1 ! continue,
      ?assert_receive({assignments_received, 1, _, _}, ok),
      Ref = monitor(process, Coordinator1),
      unlink(Coordinator1),
      try
        {ok, Coordinator2} =
          brod_group_coordinator:start_link(?OTHER_CLIENT_ID, GroupId, [?TOPIC],
                                            GroupConfig, ?MODULE, {self(), 2}),
        try
          ?assert_receive({assignments_revoked, 2}, ok),
          Coordinator2 ! continue,
          ?assert_receive({assignments_received, 2, _, _}, ok),

          %% The replacement keeps the same generation, so only a request
          %% carrying group_instance_id can tell the old member that it lost
          %% ownership of the static slot.
          Coordinator1 ! lo_cmd_send_heartbeat,
          ?assert_receive({assignments_revoked, 1}, ok),
          Coordinator1 ! continue,
          ?assert_receive(
             {'DOWN', Ref, process, Coordinator1, fenced_instance_id},
             ok
          ),
          ?assert(is_process_alive(Coordinator2)),
          receive
            {assignments_revoked, 2} ->
              ct:fail(replacement_lost_assignment);
            {assignments_received, 1, _, _} ->
              ct:fail(fenced_member_rejoined)
          after
            1000 -> ok
          end
        after
          unlink(Coordinator2),
          exit(Coordinator2, shutdown)
        end
      after
        is_process_alive(Coordinator1) andalso exit(Coordinator1, shutdown)
      end
  end.

%% The leader epoch of the last consumed record is committed with the
%% offset (KIP-320), and the next member of the group gets it with its
%% assignment, to pass to its partition consumers. They then do not accept
%% a leader with an older leader epoch.
t_commit_leader_epoch(Config) when is_list(Config) ->
  %% committed_leader_epoch is in offset_commit v6 and offset_fetch v5
  case kafka_test_helper:kafka_version() of
    Vsn when Vsn < {2, 1} -> {skip, "no leader epochs"};
    _ -> commit_leader_epoch()
  end.

commit_leader_epoch() ->
  GroupId = unique_group_id("leader-epoch"),
  {ok, {_, LeaderEpoch}} =
    brod_client:get_leader_connection_and_epoch(?CLIENT_ID, ?TOPIC, ?PARTITION),
  ?assert(LeaderEpoch >= 0),
  {ok, Offset} =
    brod:produce_sync_offset(?CLIENT_ID, ?TOPIC, ?PARTITION, <<>>, <<"v">>),
  %% Consume the message through the client, which records the leader epoch
  %% of the fetched batch.
  ok = brod:start_consumer(?CLIENT_ID, ?TOPIC, []),
  {ok, ConsumerPid} =
    brod:subscribe(?CLIENT_ID, self(), ?TOPIC, ?PARTITION,
                   [{begin_offset, Offset}]),
  ?assert_receive({ConsumerPid, #kafka_message_set{
                                   messages = [#kafka_message{offset = Offset}
                                               | _]}}, ok),
  ok = brod:unsubscribe(?CLIENT_ID, ?TOPIC, ?PARTITION, self()),
  {ok, Coordinator1} =
    brod_group_coordinator:start_link(?CLIENT_ID, GroupId, [?TOPIC],
                                      [], ?MODULE, {self(), 1}),
  ?assert_receive({assignments_revoked, 1}, ok),
  Coordinator1 ! continue,
  ?assert_receive({assignments_received, 1, _, _}, ok),
  ok = brod_group_coordinator:commit_offsets(Coordinator1,
                                             [{{?TOPIC, ?PARTITION}, Offset}]),
  unlink(Coordinator1),
  ok = brod_group_coordinator:stop(Coordinator1),
  %% The committed offset has the leader epoch of the consumed message
  {ok, Committed} = brod:fetch_committed_offsets(?CLIENT_ID, GroupId),
  [#{partitions := Partitions}] =
    [T || #{name := ?TOPIC} = T <- Committed],
  [Partition] = [P || #{partition_index := ?PARTITION} = P <- Partitions],
  ?assertMatch(#{ committed_offset := Next
                , committed_leader_epoch := LeaderEpoch
                } when Next =:= Offset + 1, Partition),
  %% A new member of the group (with another client) gets the leader epoch
  %% with its assignment. A group with no committed offset gets -1.
  ?assertEqual(-1, assigned_leader_epoch(unique_group_id("no-commit"), 2)),
  ?assertEqual(LeaderEpoch, assigned_leader_epoch(GroupId, 3)).

assigned_leader_epoch(GroupId, Count) ->
  {ok, Coordinator} =
    brod_group_coordinator:start_link(?OTHER_CLIENT_ID, GroupId, [?TOPIC],
                                      [], ?MODULE, {self(), Count}),
  ?assert_receive({assignments_revoked, Count}, ok),
  Coordinator ! continue,
  Assignments = ?assert_receive({assignments_received, Count, _, A}, A),
  [LeaderEpoch] =
    [E || #brod_received_assignment{ topic        = ?TOPIC
                                   , partition    = ?PARTITION
                                   , leader_epoch = E
                                   } <- Assignments],
  unlink(Coordinator),
  ok = brod_group_coordinator:stop(Coordinator),
  LeaderEpoch.

unique_group_id(Suffix) ->
  list_to_binary(
    "brod-grp-coord-" ++ Suffix ++ "-" ++
    integer_to_list(erlang:unique_integer([positive]))).

%% Build an OffsetFetch response returning committed_offset=-1 for every
%% listed partition of `Topic'.
fake_offset_fetch_minus_one_body(Topic, Partitions) ->
  [ {error_code, ?no_error}
  , {topics,
     [ [ {name, Topic}
       , {partitions,
          [ [ {partition_index, P}
            , {committed_offset, -1}
            , {metadata, <<>>}
            , {error_code, ?no_error}
            ]
            || P <- Partitions
          ]}
       ]
     ]}
  ].


%%%_* Emacs ====================================================================
%%% Local Variables:
%%% allout-layout: t
%%% erlang-indent-level: 2
%%% End:
