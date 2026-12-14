%%%
%%%   Copyright (c) 2018-2021, Klarna Bank AB (publ)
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

-module(brod_utils_tests).

-include_lib("eunit/include/eunit.hrl").
-include("brod_int.hrl").

make_batch_input_test_() ->
  [fun() -> ?assertMatch([#{key := <<>>, value := <<>>}],
                         mk(?undef, ?undef)) end,
   fun() -> ?assertMatch([#{key := <<>>, value := <<>>}], mk([], [])) end,
   fun() -> ?assertMatch([#{key := <<"foo">>}], mk("foo", [])) end,
   fun() -> ?assertMatch([#{value:= <<"foo">>}], mk("bar", "foo")) end,
   fun() -> ?assertMatch([#{ts := 1, key := <<>>, value:= <<"foo">>}],
                         mk("", {1, "foo"})) end,
   fun() -> ?assertMatch([#{key := <<"foo">>, value := <<"bar">>}],
                         mk("ignore", [{"foo", "bar"}])) end,
   fun() -> ?assertMatch([#{ts := 1, key := <<"foo">>, value := <<"bar">>}],
                         mk("ignore", [{1, "foo", "bar"}])) end,
   fun() -> ?assertMatch([#{ts := 1, key := <<"k1">>, value := <<"v1">>},
                          #{ts := 2, key := <<"k2">>, value := <<"v2">>},
                          #{ts := 3, key := <<"k3">>, value := <<"v3">>}],
                         mk("ignore", [{1, "k1", "v1"},
                                       {<<>>, [{2, "k2", "v2"},
                                               {4, <<>>, [{3, "k3", "v3"}]}
                                              ]}
                                      ])) end,
   fun() -> ?assertMatch([#{ts := _, key := <<"foo">>, value := <<"bar">>}],
                         mk("foo", #{value => "bar"})) end,
   fun() -> ?assertMatch([#{ts := _, key := <<"key">>, value := <<"bar">>}],
                         mk("foo", #{key => "key", value => "bar"})) end,
   fun() -> ?assertMatch([#{ts := 1, key := <<"key">>, value := <<"v">>}],
                         mk("foo", #{ts => 1, key => "key", value => "v"})) end,
   fun() -> ?assertEqual([#{ts => 1, key => <<"k">>, value => <<"v">>,
                            headers => [{<<"hk">>, <<"hv">>}]}],
                         mk("foo", #{ts => 1, key => "k", value => "v",
                                     headers => [{"hk", "hv"}]})) end
  ].

mk(K, V) -> brod_utils:make_batch_input(K, V).

stats_test_() ->
  [fun() -> ?assertEqual({0, 0}, brod_utils:stats([])) end,
   fun() ->
      %% 8 bytes per message accounting for the timestamp
      Batch = [#{key => <<"k1">>, value => <<"v1">>},
               #{key => <<"k2">>, value => <<"v2">>,
                 headers => [{<<"hk">>, <<"hv">>}]}],
      ?assertEqual({2, 28}, brod_utils:stats(Batch)),
      ?assertEqual(28, brod_utils:bytes(Batch))
   end].

pmap_test_() ->
  [fun() ->
    %% Basic functionality - simple map operation
    Result = brod_utils:pmap(fun(X) -> X * 2 end, [1, 2, 3, 4, 5], infinity),
    ?assertEqual([2, 4, 6, 8, 10], Result)
   end,
   fun() ->
    %% Empty list
    Result = brod_utils:pmap(fun(X) -> X end, [], infinity),
    ?assertEqual([], Result)
   end,
   fun() ->
    %% Order preservation - results should be in same order as input
    Result = brod_utils:pmap(fun(X) -> X end, [3, 1, 4, 1, 5], infinity),
    ?assertEqual([3, 1, 4, 1, 5], Result)
   end,
   fun() ->
    %% Numeric transformation
    Result = brod_utils:pmap(fun(X) -> X + 1 end, [10, 20, 30], infinity),
    ?assertEqual([11, 21, 31], Result)
   end,
   fun() ->
    %% Large list
    List = lists:seq(1, 100),
    Result = brod_utils:pmap(fun(X) -> X * 2 end, List, infinity),
    Expected = [X * 2 || X <- List],
    ?assertEqual(Expected, Result)
   end,
   fun() ->
     %% Timeout behavior - function that takes longer than timeout
     StartTime = erlang:monotonic_time(millisecond),
     try
       brod_utils:pmap(fun(X) -> timer:sleep(200), X * 2 end, [1, 2, 3], 50),
       %% Should not reach here
       ?assert(false)
       catch
         throw:timeout ->
           EndTime = erlang:monotonic_time(millisecond),
           %% Should timeout quickly (within timeout + small overhead)
           ?assert(EndTime - StartTime < 100)
     end
   end,
   fun() ->
     %% Infinity timeout - should complete successfully
     Result = brod_utils:pmap(fun(X) -> timer:sleep(10), X * 2 end, [1, 2, 3], infinity),
     ?assertEqual([2, 4, 6], Result)
   end,
   fun() ->
     %% Single element list
     Result = brod_utils:pmap(fun(X) -> X + 100 end, [42], infinity),
     ?assertEqual([142], Result)
   end,
   fun() ->
     %% Function that returns different types
     Result = brod_utils:pmap(fun(X) -> {result, X} end, [1, 2, 3], infinity),
     ?assertEqual([{result, 1}, {result, 2}, {result, 3}], Result)
   end,
   fun() ->
     %% Test that EXIT messages from temp workers are drained when caller traps exits
     Self = self(),
     TestPid = spawn(fun() ->
                        process_flag(trap_exit, true),
                        %% Call pmap which spawns linked workers
                        Result = brod_utils:pmap(fun(X) -> X * 2 end, [1, 2, 3, 4, 5], infinity),
                        %% Give a moment for any EXIT messages to arrive
                        timer:sleep(10),
                        %% Check mailbox for EXIT messages from temp workers
                        %% There should be none - they should have been drained
                        ExitMessages = collect_exit_messages(),
                        Self ! {test_result, Result, ExitMessages}
                     end),
     receive
       {test_result, Result, ExitMessages} ->
         ?assertEqual([2, 4, 6, 8, 10], Result),
         %% Verify no EXIT messages from temp workers remain
         ?assertEqual([], ExitMessages)
     after 5000 ->
       exit(TestPid, kill),
       ?assert(false, "Test timeout")
     end
   end].

collect_exit_messages() ->
  collect_exit_messages([]).

collect_exit_messages(Acc) ->
  receive
    {'EXIT', Pid, Reason} ->
      collect_exit_messages([{'EXIT', Pid, Reason} | Acc])
  after 0 ->
    Acc
  end.

%% A fetch response with no messages and a high-watermark above the fetch
%% offset. Kafka before 0.11 (Fetch API v0 to v3) returns one when the
%% high-watermark moves while it reads the log, although a message exists
%% at that offset. Kafka 0.11 and later return one only for a hole.
fetch_empty_response_below_high_watermark_test_() ->
  {foreach,
   fun() -> meck:new(kpro, [passthrough, no_passthrough_cover, no_history]) end,
   fun(_) ->
       meck:unload(kpro),
       erase(responses),
       _ = fetched_offsets(),
       ok
   end,
   [ {"v3: a retry at the same offset finds the message",
      fun() ->
          ?assertEqual({[36, 36], {ok, {37, [{36, <<"v">>}]}}},
                       fetch_from_36(3, [empty, message_36]))
      end}
   , {"v3: a hole is skipped after one retry",
      fun() ->
          ?assertEqual({[36, 36, 37], {ok, {38, [{37, <<"v">>}]}}},
                       fetch_from_36(3, [empty, empty, message_37]))
      end}
   , {"v4: a hole is skipped at once",
      fun() ->
          ?assertEqual({[36, 37], {ok, {38, [{37, <<"v">>}]}}},
                       fetch_from_36(4, [empty, message_37]))
      end}
   ]}.

%% Fetch from offset 36 with the given Fetch API version, answering each
%% request with the next of Responses. Return the fetched offsets and the
%% result, with messages as {Offset, Value}.
fetch_from_36(Vsn, Responses) ->
  put(responses, Responses),
  meck:expect(kpro, request_sync,
              fun(_Conn, #kpro_req{ref = Ref, msg = Offset}, _Timeout) ->
                  self() ! {fetched, Offset},
                  [Response | Rest] = get(responses),
                  put(responses, Rest),
                  {ok, #kpro_rsp{ ref = Ref
                                , api = fetch
                                , vsn = Vsn
                                , msg = fetch_rsp(Response)
                                }}
              end),
  ReqFun = fun(Offset, _MaxBytes) ->
               #kpro_req{ref = make_ref(), api = fetch, vsn = Vsn, msg = Offset}
           end,
  Result =
    case brod_utils:fetch(self(), ReqFun, 36, 1000) of
      {ok, {StableOffset, Msgs}} ->
        {ok, {StableOffset, [{O, V} || #kafka_message{offset = O, value = V}
                                         <- Msgs]}};
      Other ->
        Other
    end,
  {fetched_offsets(), Result}.

fetched_offsets() ->
  receive
    {fetched, Offset} -> [Offset | fetched_offsets()]
  after 0 ->
    []
  end.

fetch_rsp(empty) ->
  fetch_rsp(37, <<>>);
fetch_rsp(message_36) ->
  fetch_rsp(37, message_set(36));
fetch_rsp(message_37) ->
  fetch_rsp(38, message_set(37)).

fetch_rsp(HighWatermark, RecordSet) ->
  Header = #{ partition => 0
            , error_code => ?no_error
            , high_watermark => HighWatermark
            },
  #{ error_code => ?no_error
   , responses =>
       [#{ topic => <<"topic">>
         , partition_responses =>
             [#{partition_header => Header, record_set => RecordSet}]
         }]
   }.

%% A magic v1 message set, as Kafka 0.10 returns it, with one message at
%% Offset. The offset is not covered by the message's CRC.
message_set(Offset) ->
  <<_:64, Rest/binary>> =
    kpro:encode_batch(1, [#{key => <<>>, value => <<"v">>}], no_compression),
  <<Offset:64, Rest/binary>>.

%%%_* Emacs ====================================================================
%%% Local Variables:
%%% allout-layout: t
%%% erlang-indent-level: 2
%%% End:
