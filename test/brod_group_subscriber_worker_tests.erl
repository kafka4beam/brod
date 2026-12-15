%%%
%%%   Copyright (c) 2026 Kafka4beam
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

-module(brod_group_subscriber_worker_tests).

-include_lib("eunit/include/eunit.hrl").
-include("brod.hrl").

-define(CB, brod_group_subscriber_worker_tests_cb).

%% The leader epoch of the committed offset (KIP-320) is returned with
%% the committed offset, for brod_topic_subscriber to pass on subscribe.
init_leader_epoch_test_() ->
  {setup,
   fun() ->
       meck:new(?CB, [non_strict]),
       meck:expect(?CB, init, fun(_InitInfo, Config) -> {ok, Config} end)
   end,
   fun(_) -> meck:unload(?CB) end,
   [ ?_assertEqual([{0, 9, 5}], committed_offsets(10, 5))
   , ?_assertEqual([{0, 9}], committed_offsets(10, -1))
     %% committed offset 0: start from the earliest offset
   , ?_assertEqual([{0, earliest, 5}], committed_offsets(0, 5))
   , ?_assertEqual([], committed_offsets(undefined, -1))
     %% a record built without the epoch
   , ?_assertEqual([{0, 9}], committed_offsets(10, undefined))
   ]}.

committed_offsets(BeginOffset, LeaderEpoch) ->
  StartOpts = #{ group_id     => <<"group">>
               , topic        => <<"topic">>
               , partition    => 0
               , begin_offset => BeginOffset
               , leader_epoch => LeaderEpoch
               , cb_module    => ?CB
               , cb_config    => cb_state
               , commit_fun   => fun(_) -> ok end
               , ack_fun      => fun(_) -> ok end
               },
  {ok, CommittedOffsets, _State} =
    brod_group_subscriber_worker:init(<<"topic">>, StartOpts),
  CommittedOffsets.
