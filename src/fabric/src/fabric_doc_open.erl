% Licensed under the Apache License, Version 2.0 (the "License"); you may not
% use this file except in compliance with the License. You may obtain a copy of
% the License at
%
%   http://www.apache.org/licenses/LICENSE-2.0
%
% Unless required by applicable law or agreed to in writing, software
% distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
% WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
% License for the specific language governing permissions and limitations under
% the License.

-module(fabric_doc_open).

-export([go/3, go_rev/3]).

-include_lib("mem3/include/mem3.hrl").
-include_lib("couch/include/couch_db.hrl").

-record(acc, {
    dbname,
    workers,
    r,
    state,
    replies,
    node_revs = [],
    q_reply
}).

go(DbName, Id, Options) ->
    go(DbName, Id, Options, fabric_util:request_timeout()).

go(DbName, Id, Options, Timeout) ->
    Handler =
        case proplists:get_value(doc_info, Options) of
            true -> get_doc_info;
            full -> get_full_doc_info;
            undefined -> open_doc
        end,
    Workers = fabric_util:submit_jobs(
        mem3:shards(DbName, Id),
        Handler,
        [Id, [deleted | Options]]
    ),
    SuppressDeletedDoc = not lists:member(deleted, Options),
    N = mem3:n(DbName),
    R = fabric_util:r_from_opts(DbName, Options),
    Acc0 = #acc{
        dbname = DbName,
        workers = Workers,
        r = min(N, R),
        state = r_not_met,
        replies = []
    },
    RexiMon = fabric_util:create_monitors(Workers),
    try fabric_util:recv(Workers, #shard.ref, fun handle_message/3, Acc0, Timeout) of
        {ok, #acc{} = Acc} when Handler =:= open_doc ->
            Reply = handle_response(Acc),
            format_reply(Reply, SuppressDeletedDoc);
        {ok, #acc{state = r_not_met}} ->
            {error, quorum_not_met};
        {ok, #acc{q_reply = QuorumReply}} ->
            format_reply(QuorumReply, SuppressDeletedDoc);
        {timeout, #acc{workers = DefunctWorkers}} ->
            fabric_util:log_timeout(DefunctWorkers, atom_to_list(Handler)),
            {error, timeout};
        Error ->
            Error
    after
        rexi_monitor:stop(RexiMon)
    end.

% R agreeing copies and no disagreement answer; anything else falls back once
% to go/3 within what is left of the deadline (see fabric:get_doc_rev/3).
go_rev(DbName, Id, Options) ->
    Deadline = deadline(fabric_util:request_timeout()),
    case rev_quorum(DbName, Id, Options, remaining(Deadline)) of
        {ok, Reply} ->
            couch_stats:increment_counter([fabric, doc_rev, quorum]),
            format_rev_reply(Reply, not lists:member(deleted, Options));
        fallback ->
            couch_stats:increment_counter([fabric, doc_rev, fallback]),
            case go(DbName, Id, Options, remaining(Deadline)) of
                {ok, #doc{revs = Revs, deleted = Deleted}} ->
                    {ok, {Revs, Deleted}};
                Else ->
                    Else
            end;
        Error ->
            Error
    end.

rev_quorum(DbName, Id, Options, Timeout) ->
    Workers = fabric_util:submit_jobs(mem3:shards(DbName, Id), get_doc_rev, [Id, Options]),
    R = fabric_util:r_from_opts(DbName, Options),
    Acc0 = #acc{
        dbname = DbName,
        workers = Workers,
        r = min(mem3:n(DbName), R),
        state = r_not_met,
        replies = []
    },
    RexiMon = fabric_util:create_monitors(Workers),
    try fabric_util:recv(Workers, #shard.ref, fun handle_rev_message/3, Acc0, Timeout) of
        {ok, #acc{state = r_met, q_reply = Reply}} ->
            {ok, Reply};
        {ok, #acc{}} ->
            fallback;
        {timeout, #acc{workers = DefunctWorkers}} ->
            fabric_util:log_timeout(DefunctWorkers, "get_doc_rev"),
            fabric_util:cleanup(DefunctWorkers),
            {error, timeout};
        Error ->
            Error
    after
        rexi_monitor:stop(RexiMon)
    end.

handle_rev_message({rexi_DOWN, _, {_, Node}, _}, _Worker, Acc) ->
    Workers = [W || #shard{node = N} = W <- Acc#acc.workers, N /= Node],
    continue_or_fall_back(Acc#acc{workers = Workers});
handle_rev_message({rexi_EXIT, _Reason}, Worker, Acc) ->
    fall_back(Acc#acc{workers = lists:delete(Worker, Acc#acc.workers)});
handle_rev_message({ok, {{_Pos, _Revs}, _Deleted}} = Reply, Worker, Acc) ->
    count_rev_reply(Reply, Worker, Acc);
handle_rev_message({not_found, missing} = Reply, Worker, Acc) ->
    count_rev_reply(Reply, Worker, Acc);
handle_rev_message(_NeedsBodyOrError, Worker, Acc) ->
    fall_back(Acc#acc{workers = lists:delete(Worker, Acc#acc.workers)}).

count_rev_reply(Reply, Worker, Acc) ->
    Replies = fabric_util:update_counter(Reply, 1, Acc#acc.replies),
    Workers = lists:delete(Worker, Acc#acc.workers),
    case Replies of
        [{_, {QuorumReply, Count}}] when Count >= Acc#acc.r ->
            fabric_util:cleanup(Workers),
            {stop, Acc#acc{workers = [], replies = Replies, state = r_met, q_reply = QuorumReply}};
        _ ->
            continue_or_fall_back(Acc#acc{workers = Workers, replies = Replies})
    end.

continue_or_fall_back(#acc{workers = Workers, replies = Replies, r = R} = Acc) ->
    Agreeing =
        case Replies of
            [] -> 0;
            [{_, {_, Count}}] -> Count;
            _Disagreement -> -1
        end,
    case Agreeing >= 0 andalso Agreeing + length(Workers) >= R of
        true -> {ok, Acc};
        false -> fall_back(Acc)
    end.

fall_back(#acc{workers = Workers} = Acc) ->
    fabric_util:cleanup(Workers),
    {stop, Acc#acc{workers = [], state = fallback}}.

format_rev_reply({ok, {_Revs, true}}, true) ->
    {not_found, deleted};
format_rev_reply(Reply, _) ->
    Reply.

deadline(infinity) ->
    infinity;
deadline(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

remaining(infinity) ->
    infinity;
remaining(Deadline) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).

handle_message({rexi_DOWN, _, {_, Node}, _}, _Worker, Acc) ->
    NewWorkers = [W || #shard{node = N} = W <- Acc#acc.workers, N /= Node],
    case NewWorkers of
        [] ->
            {stop, Acc#acc{workers = []}};
        _ ->
            {ok, Acc#acc{workers = NewWorkers}}
    end;
handle_message({rexi_EXIT, _Reason}, Worker, Acc) ->
    NewWorkers = lists:delete(Worker, Acc#acc.workers),
    case NewWorkers of
        [] ->
            {stop, Acc#acc{workers = []}};
        _ ->
            {ok, Acc#acc{workers = NewWorkers}}
    end;
handle_message(Reply, Worker, Acc) ->
    NewReplies = fabric_util:update_counter(Reply, 1, Acc#acc.replies),
    NewNodeRevs =
        case Reply of
            {ok, #doc{revs = {Pos, [Rev | _]}}} ->
                [{Worker#shard.node, [{Pos, Rev}]} | Acc#acc.node_revs];
            _ ->
                Acc#acc.node_revs
        end,
    NewAcc = Acc#acc{replies = NewReplies, node_revs = NewNodeRevs},
    case is_r_met(Acc#acc.workers, NewReplies, Acc#acc.r) of
        {true, QuorumReply} ->
            fabric_util:cleanup(lists:delete(Worker, Acc#acc.workers)),
            {stop, NewAcc#acc{workers = [], state = r_met, q_reply = QuorumReply}};
        wait_for_more ->
            NewWorkers = lists:delete(Worker, Acc#acc.workers),
            {ok, NewAcc#acc{workers = NewWorkers}};
        no_more_workers ->
            {stop, NewAcc#acc{workers = []}}
    end.

handle_response(#acc{state = r_met, replies = Replies, q_reply = QuorumReply} = Acc) ->
    case {Replies, fabric_util:remove_ancestors(Replies, [])} of
        {[_], [_]} ->
            % Complete agreement amongst all copies
            QuorumReply;
        {[_ | _], [{_, {QuorumReply, _}}]} ->
            % Any divergent replies are ancestors of the QuorumReply,
            % repair the document asynchronously
            spawn(fun() -> read_repair(Acc) end),
            QuorumReply;
        _Else ->
            % real disagreement amongst the workers, block for the repair
            read_repair(Acc)
    end;
handle_response(Acc) ->
    read_repair(Acc).

is_r_met(Workers, Replies, R) ->
    case lists:dropwhile(fun({_, {_, Count}}) -> Count < R end, Replies) of
        [{_, {QuorumReply, _}} | _] ->
            {true, QuorumReply};
        [] when length(Workers) > 1 ->
            wait_for_more;
        [] ->
            no_more_workers
    end.

read_repair(#acc{dbname = DbName, replies = Replies, node_revs = NodeRevs}) ->
    Docs = [Doc || {_, {{ok, #doc{} = Doc}, _}} <- Replies],
    case Docs of
        % omit local docs from read repair
        [#doc{id = <<?LOCAL_DOC_PREFIX, _/binary>>} | _] ->
            choose_reply(Docs);
        [#doc{id = Id} | _] ->
            Opts = [?ADMIN_CTX, ?REPLICATED_CHANGES, {read_repair, NodeRevs}],
            case fabric_util:is_replicator_db(DbName) of
                true ->
                    % Skip read_repair for _replicator shards. We might have
                    % gotten the result of after_doc_read/2 with a fake patched
                    % revision and stripped creds. Let the internal replicator
                    % handle all that
                    ok;
                false ->
                    Res = fabric:update_docs(DbName, Docs, Opts),
                    case Res of
                        {ok, []} ->
                            couch_stats:increment_counter([fabric, read_repairs, success]);
                        _ ->
                            couch_stats:increment_counter([fabric, read_repairs, failure]),
                            couch_log:notice("read_repair ~s ~s ~p", [DbName, Id, Res])
                    end
            end,
            choose_reply(Docs);
        [] ->
            % Try hard to return some sort of information
            % to the client.
            Values = [V || {_, {V, _}} <- Replies],
            case lists:member({not_found, missing}, Values) of
                true ->
                    {not_found, missing};
                false when length(Values) > 0 ->
                    % Sort for stability in responses in
                    % case we have some weird condition
                    hd(lists:sort(Values));
                false ->
                    {error, read_failure}
            end
    end.

choose_reply(Docs) ->
    % Sort descending by {not deleted, rev}. This should match
    % the logic of couch_doc:to_doc_info/1.
    [Winner | _] = lists:sort(
        fun(DocA, DocB) ->
            InfoA = {not DocA#doc.deleted, DocA#doc.revs},
            InfoB = {not DocB#doc.deleted, DocB#doc.revs},
            InfoA > InfoB
        end,
        Docs
    ),
    {ok, Winner}.

format_reply({ok, #full_doc_info{deleted = true}}, true) ->
    {not_found, deleted};
format_reply({ok, #doc{deleted = true}}, true) ->
    {not_found, deleted};
format_reply(not_found, _) ->
    {not_found, missing};
format_reply(Else, _) ->
    Else.

-ifdef(TEST).
-include_lib("couch/include/couch_eunit.hrl").

-define(MECK_MODS, [
    couch_log,
    couch_stats,
    fabric,
    fabric_util,
    mem3,
    rexi,
    rexi_monitor
]).

setup_all() ->
    meck:new(?MECK_MODS, [passthrough]).

teardown_all(_) ->
    meck:unload().

setup() ->
    meck:reset(?MECK_MODS).

teardown(_) ->
    ok.

open_doc_test_() ->
    {
        setup,
        fun setup_all/0,
        fun teardown_all/1,
        {
            foreach,
            fun setup/0,
            fun teardown/1,
            [
                ?TDEF_FE(t_is_r_met),
                ?TDEF_FE(t_handle_message_down),
                ?TDEF_FE(t_handle_message_exit),
                ?TDEF_FE(t_handle_message_reply),
                ?TDEF_FE(t_store_node_revs),
                ?TDEF_FE(t_read_repair),
                ?TDEF_FE(t_no_read_repair_for_replicator),
                ?TDEF_FE(t_handle_response_quorum_met),
                ?TDEF_FE(t_get_doc_info),
                ?TDEF_FE(t_rev_quorum_met),
                ?TDEF_FE(t_rev_missing_quorum_met),
                ?TDEF_FE(t_rev_divergence_falls_back),
                ?TDEF_FE(t_rev_divergence_stops_early),
                ?TDEF_FE(t_rev_history_divergence_falls_back),
                ?TDEF_FE(t_rev_missing_and_found_falls_back),
                ?TDEF_FE(t_rev_needs_body_falls_back),
                ?TDEF_FE(t_rev_exit_falls_back),
                ?TDEF_FE(t_rev_down_workers),
                ?TDEF_FE(t_rev_unreachable_quorum_falls_back),
                ?TDEF_FE(t_go_rev_quorum),
                ?TDEF_FE(t_go_rev_fallback),
                ?TDEF_FE(t_go_rev_fallback_within_deadline),
                ?TDEF_FE(t_go_rev_timeout_does_not_fall_back)
            ]
        }
    }.

t_is_r_met(_) ->
    Workers0 = [],
    Workers1 = [nil],
    Workers2 = [nil, nil],

    SuccessCases = [
        {{true, foo}, [fabric_util:kv(foo, 2)], 2},
        {{true, foo}, [fabric_util:kv(foo, 3)], 2},
        {{true, foo}, [fabric_util:kv(foo, 1)], 1},
        {{true, foo}, [fabric_util:kv(foo, 2), fabric_util:kv(bar, 1)], 2},
        {{true, bar}, [fabric_util:kv(bar, 1), fabric_util:kv(bar, 2)], 2},
        {{true, bar}, [fabric_util:kv(bar, 2), fabric_util:kv(foo, 1)], 2}
    ],
    lists:foreach(
        fun({Expect, Replies, Q}) ->
            ?assertEqual(Expect, is_r_met(Workers0, Replies, Q))
        end,
        SuccessCases
    ),

    WaitForMoreCases = [
        {[fabric_util:kv(foo, 1)], 2},
        {[fabric_util:kv(foo, 2)], 3},
        {[fabric_util:kv(foo, 1), fabric_util:kv(bar, 1)], 2}
    ],
    lists:foreach(
        fun({Replies, Q}) ->
            ?assertEqual(wait_for_more, is_r_met(Workers2, Replies, Q))
        end,
        WaitForMoreCases
    ),

    FailureCases = [
        {Workers0, [fabric_util:kv(foo, 1)], 2},
        {Workers1, [fabric_util:kv(foo, 1)], 2},
        {Workers1, [fabric_util:kv(foo, 1), fabric_util:kv(bar, 1)], 2},
        {Workers1, [fabric_util:kv(foo, 2)], 3}
    ],
    lists:foreach(
        fun({Workers, Replies, Q}) ->
            ?assertEqual(no_more_workers, is_r_met(Workers, Replies, Q))
        end,
        FailureCases
    ).

t_handle_message_down(_) ->
    Node0 = 'foo@localhost',
    Node1 = 'bar@localhost',
    Down0 = {rexi_DOWN, nil, {nil, Node0}, nil},
    Down1 = {rexi_DOWN, nil, {nil, Node1}, nil},
    Workers0 = [#shard{node = Node0} || _ <- [a, b]],
    Worker1 = #shard{node = Node1},
    Workers1 = Workers0 ++ [Worker1],

    % Stop when no more workers are left
    ?assertEqual(
        {stop, #acc{workers = []}},
        handle_message(Down0, nil, #acc{workers = Workers0})
    ),

    % Continue when we have more workers
    ?assertEqual(
        {ok, #acc{workers = [Worker1]}},
        handle_message(Down0, nil, #acc{workers = Workers1})
    ),

    % A second DOWN removes the remaining workers
    ?assertEqual(
        {stop, #acc{workers = []}},
        handle_message(Down1, nil, #acc{workers = [Worker1]})
    ).

t_handle_message_exit(_) ->
    Exit = {rexi_EXIT, nil},
    Worker0 = #shard{ref = make_ref()},
    Worker1 = #shard{ref = make_ref()},

    % Only removes the specified worker
    ?assertEqual(
        {ok, #acc{workers = [Worker1]}},
        handle_message(Exit, Worker0, #acc{workers = [Worker0, Worker1]})
    ),

    ?assertEqual(
        {ok, #acc{workers = [Worker0]}},
        handle_message(Exit, Worker1, #acc{workers = [Worker0, Worker1]})
    ),

    % We bail if it was the last worker
    ?assertEqual(
        {stop, #acc{workers = []}},
        handle_message(Exit, Worker0, #acc{workers = [Worker0]})
    ).

t_handle_message_reply(_) ->
    Worker0 = #shard{ref = make_ref()},
    Worker1 = #shard{ref = make_ref()},
    Worker2 = #shard{ref = make_ref()},
    Workers = [Worker0, Worker1, Worker2],
    Acc0 = #acc{workers = Workers, r = 2, replies = []},

    meck:expect(rexi, kill_all, fun(_) -> ok end),

    % Test that we continue when we haven't met R yet
    ?assertMatch(
        {ok, #acc{
            workers = [Worker0, Worker1],
            replies = [{foo, {foo, 1}}]
        }},
        handle_message(foo, Worker2, Acc0)
    ),

    ?assertMatch(
        {ok, #acc{
            workers = [Worker0, Worker1],
            replies = [{bar, {bar, 1}}, {foo, {foo, 1}}]
        }},
        handle_message(bar, Worker2, Acc0#acc{
            replies = [{foo, {foo, 1}}]
        })
    ),

    % Test that we don't get a quorum when R isn't met. q_reply
    % isn't set and state remains unchanged and {stop, NewAcc}
    % is returned. Bit subtle on the assertions here.

    ?assertMatch(
        {stop, #acc{workers = [], replies = [{foo, {foo, 1}}]}},
        handle_message(foo, Worker0, Acc0#acc{workers = [Worker0]})
    ),

    ?assertMatch(
        {stop, #acc{
            workers = [],
            replies = [{bar, {bar, 1}}, {foo, {foo, 1}}]
        }},
        handle_message(bar, Worker0, Acc0#acc{
            workers = [Worker0],
            replies = [{foo, {foo, 1}}]
        })
    ),

    % Check that when R is met we stop with a new state and
    % a q_reply.

    ?assertMatch(
        {stop, #acc{
            workers = [],
            replies = [{foo, {foo, 2}}],
            state = r_met,
            q_reply = foo
        }},
        handle_message(foo, Worker1, Acc0#acc{
            workers = [Worker0, Worker1],
            replies = [{foo, {foo, 1}}]
        })
    ),

    ?assertEqual(
        {stop, #acc{
            workers = [],
            r = 1,
            replies = [{foo, {foo, 1}}],
            state = r_met,
            q_reply = foo
        }},
        handle_message(foo, Worker0, Acc0#acc{r = 1})
    ),

    ?assertMatch(
        {stop, #acc{
            workers = [],
            replies = [{bar, {bar, 1}}, {foo, {foo, 2}}],
            state = r_met,
            q_reply = foo
        }},
        handle_message(foo, Worker0, Acc0#acc{
            workers = [Worker0],
            replies = [{bar, {bar, 1}}, {foo, {foo, 1}}]
        })
    ).

t_store_node_revs(_) ->
    W1 = #shard{node = w1, ref = make_ref()},
    W2 = #shard{node = w2, ref = make_ref()},
    W3 = #shard{node = w3, ref = make_ref()},
    Foo1 = {ok, #doc{id = <<"bar">>, revs = {1, [<<"foo">>]}}},
    Foo2 = {ok, #doc{id = <<"bar">>, revs = {2, [<<"foo2">>, <<"foo">>]}}},
    NFM = {not_found, missing},

    InitAcc = #acc{workers = [W1, W2, W3], replies = [], r = 2},

    meck:expect(rexi, kill_all, fun(_) -> ok end),

    % Simple case
    {ok, #acc{node_revs = NodeRevs1}} = handle_message(Foo1, W1, InitAcc),
    ?assertEqual([{w1, [{1, <<"foo">>}]}], NodeRevs1),

    % Make sure we only hold the head rev
    {ok, #acc{node_revs = NodeRevs2}} = handle_message(Foo2, W1, InitAcc),
    ?assertEqual([{w1, [{2, <<"foo2">>}]}], NodeRevs2),

    % Make sure we don't capture anything on error
    {ok, #acc{node_revs = NodeRevs3}} = handle_message(NFM, W1, InitAcc),
    ?assertEqual([], NodeRevs3),

    % Make sure we accumulate node revs
    Acc1 = InitAcc#acc{node_revs = [{w1, [{1, <<"foo">>}]}]},
    {ok, #acc{node_revs = NodeRevs4}} = handle_message(Foo2, W2, Acc1),
    ?assertEqual(
        [{w2, [{2, <<"foo2">>}]}, {w1, [{1, <<"foo">>}]}],
        NodeRevs4
    ),

    % Make sure rexi_DOWN doesn't modify node_revs
    Down = {rexi_DOWN, nil, {nil, w1}, nil},
    {ok, #acc{node_revs = NodeRevs5}} = handle_message(Down, W2, Acc1),
    ?assertEqual([{w1, [{1, <<"foo">>}]}], NodeRevs5),

    % Make sure rexi_EXIT doesn't modify node_revs
    Exit = {rexi_EXIT, reason},
    {ok, #acc{node_revs = NodeRevs6}} = handle_message(Exit, W2, Acc1),
    ?assertEqual([{w1, [{1, <<"foo">>}]}], NodeRevs6),

    % Make sure an error doesn't remove any node revs
    {ok, #acc{node_revs = NodeRevs7}} = handle_message(NFM, W2, Acc1),
    ?assertEqual([{w1, [{1, <<"foo">>}]}], NodeRevs7),

    % Make sure we have all of our node_revs when meeting
    % quorum
    {ok, Acc2} = handle_message(Foo1, W1, InitAcc),
    {ok, Acc3} = handle_message(Foo2, W2, Acc2),
    {stop, Acc4} = handle_message(NFM, W3, Acc3),
    ?assertEqual(
        [{w2, [{2, <<"foo2">>}]}, {w1, [{1, <<"foo">>}]}],
        Acc4#acc.node_revs
    ).

t_read_repair(_) ->
    Foo1 = {ok, #doc{revs = {1, [<<"foo">>]}}},
    Foo2 = {ok, #doc{revs = {2, [<<"foo2">>, <<"foo">>]}}},
    NFM = {not_found, missing},

    meck:expect(couch_log, notice, fun(_, _) -> ok end),
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),

    % Test when we have actual doc data to repair
    meck:expect(fabric, update_docs, fun(_, [_], _) -> {ok, []} end),
    Acc0 = #acc{
        dbname = <<"name">>,
        replies = [fabric_util:kv(Foo1, 1)]
    },
    ?assertEqual(Foo1, read_repair(Acc0)),

    meck:expect(fabric, update_docs, fun(_, [_, _], _) -> {ok, []} end),
    Acc1 = #acc{
        dbname = <<"name">>,
        replies = [fabric_util:kv(Foo1, 1), fabric_util:kv(Foo2, 1)]
    },
    ?assertEqual(Foo2, read_repair(Acc1)),

    % Test when we have nothing but errors
    Acc2 = #acc{replies = [fabric_util:kv(NFM, 1)]},
    ?assertEqual(NFM, read_repair(Acc2)),

    Acc3 = #acc{replies = [fabric_util:kv(NFM, 1), fabric_util:kv(foo, 2)]},
    ?assertEqual(NFM, read_repair(Acc3)),

    Acc4 = #acc{replies = [fabric_util:kv(foo, 1), fabric_util:kv(bar, 1)]},
    ?assertEqual(bar, read_repair(Acc4)).

t_no_read_repair_for_replicator(_) ->
    Foo1 = {ok, #doc{revs = {1, [<<"foo">>]}}},

    meck:expect(couch_log, notice, fun(_, _) -> ok end),
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),

    % Test no read_repair took place
    meck:reset(fabric),
    Acc0 = #acc{
        dbname = <<"dbname1/_replicator">>,
        replies = [fabric_util:kv(Foo1, 1)]
    },
    ?assertEqual(Foo1, read_repair(Acc0)),
    timer:sleep(100),
    ?assertNot(meck:called(fabric, update_docs, ['_', '_', '_'])).

t_handle_response_quorum_met(_) ->
    Foo1 = {ok, #doc{revs = {1, [<<"foo">>]}}},
    Foo2 = {ok, #doc{revs = {2, [<<"foo2">>, <<"foo">>]}}},
    Bar1 = {ok, #doc{revs = {1, [<<"bar">>]}}},

    meck:expect(couch_log, notice, fun(_, _) -> ok end),
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),

    BasicOkAcc = #acc{
        dbname = <<"dbname1">>,
        state = r_met,
        replies = [fabric_util:kv(Foo1, 2)],
        q_reply = Foo1
    },
    ?assertEqual(Foo1, handle_response(BasicOkAcc)),

    WithAncestorsAcc = #acc{
        dbname = <<"dbname1">>,
        state = r_met,
        replies = [fabric_util:kv(Foo1, 1), fabric_util:kv(Foo2, 2)],
        q_reply = Foo2
    },
    ?assertEqual(Foo2, handle_response(WithAncestorsAcc)),

    % This also checks when the quorum isn't the most recent
    % revision.
    DeeperWinsAcc = #acc{
        dbname = <<"dbname1">>,
        state = r_met,
        replies = [fabric_util:kv(Foo1, 2), fabric_util:kv(Foo2, 1)],
        q_reply = Foo1
    },
    ?assertEqual(Foo2, handle_response(DeeperWinsAcc)),

    % Check that we return the proper doc based on rev
    % (ie, pos is equal)
    BiggerRevWinsAcc = #acc{
        dbname = <<"dbname1">>,
        state = r_met,
        replies = [fabric_util:kv(Foo1, 1), fabric_util:kv(Bar1, 2)],
        q_reply = Bar1
    },
    ?assertEqual(Foo1, handle_response(BiggerRevWinsAcc)).

% r_not_met is a proxy to read_repair so we rely on
% read_repair_test for those conditions.
t_get_doc_info(_) ->
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),
    meck:expect(fabric_util, submit_jobs, fun(_, _, _) -> ok end),
    meck:expect(fabric_util, create_monitors, fun(_) -> ok end),
    meck:expect(rexi_monitor, stop, fun(_) -> ok end),
    meck:expect(mem3, shards, fun(_, _) -> ok end),
    meck:expect(mem3, n, fun(_) -> 3 end),
    meck:expect(mem3, quorum, fun(_) -> 2 end),

    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        {ok, #acc{state = r_not_met}}
    end),
    Rsp1 = fabric_doc_open:go("test", "one", [doc_info]),
    ?assertEqual({error, quorum_not_met}, Rsp1),

    Rsp2 = fabric_doc_open:go("test", "one", [{doc_info, full}]),
    ?assertEqual({error, quorum_not_met}, Rsp2),

    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        {ok, #acc{state = r_met, q_reply = not_found}}
    end),
    MissingRsp1 = fabric_doc_open:go("test", "one", [doc_info]),
    ?assertEqual({not_found, missing}, MissingRsp1),
    MissingRsp2 = fabric_doc_open:go("test", "one", [{doc_info, full}]),
    ?assertEqual({not_found, missing}, MissingRsp2),

    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        A = #doc_info{},
        {ok, #acc{state = r_met, q_reply = {ok, A}}}
    end),
    {ok, Rec1} = fabric_doc_open:go("test", "one", [doc_info]),
    ?assert(is_record(Rec1, doc_info)),

    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        A = #full_doc_info{deleted = true},
        {ok, #acc{state = r_met, q_reply = {ok, A}}}
    end),
    Rsp3 = fabric_doc_open:go("test", "one", [{doc_info, full}]),
    ?assertEqual({not_found, deleted}, Rsp3),
    {ok, Rec2} = fabric_doc_open:go("test", "one", [{doc_info, full}, deleted]),
    ?assert(is_record(Rec2, full_doc_info)).

-define(REV_A, {ok, {{2, [<<"a2">>, <<"a1">>]}, false}}).
-define(REV_B, {ok, {{1, [<<"a1">>]}, false}}).

rev_acc(R) ->
    rev_acc(R, 3).

rev_acc(R, N) ->
    Workers = [
        #shard{node = list_to_atom("n" ++ integer_to_list(I) ++ "@h"), ref = make_ref()}
     || I <- lists:seq(1, N)
    ],
    #acc{workers = Workers, r = R, state = r_not_met, replies = []}.

mock_rev_cleanup() ->
    meck:expect(fabric_util, cleanup, fun(_) -> ok end).

t_rev_quorum_met(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    ?assertEqual([W2, W3], Acc1#acc.workers),
    {stop, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    ?assertEqual(r_met, Acc2#acc.state),
    ?assertEqual(?REV_A, Acc2#acc.q_reply),
    ?assert(meck:called(fabric_util, cleanup, [[W3]])).

t_rev_missing_quorum_met(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2 | _]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message({not_found, missing}, W1, Acc0),
    {stop, Acc2} = handle_rev_message({not_found, missing}, W2, Acc1),
    ?assertEqual(r_met, Acc2#acc.state),
    ?assertEqual({not_found, missing}, Acc2#acc.q_reply).

% The A, B, B case: open_doc would hand A back after a repair, so a quorum on
% B must not answer.
t_rev_divergence_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_B, W2, Acc1),
    ?assertEqual(fallback, Acc2#acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[W3]])).

% With more copies than the quorum needs, the first disagreement stops the
% wait: the copies still to answer could reach a quorum on either side.
t_rev_divergence_stops_early(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2, W3, W4, W5]} = Acc0 = rev_acc(3, 5),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_B, W2, Acc1),
    ?assertEqual(fallback, Acc2#acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[W3, W4, W5]])).

% Same winner reached through different histories is a disagreement for
% open_doc too (fabric_util:make_key/1), which repairs it.
t_rev_history_divergence_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2 | _]} = Acc0 = rev_acc(2),
    Other = {ok, {{2, [<<"a2">>, <<"x1">>]}, false}},
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {stop, Acc2} = handle_rev_message(Other, W2, Acc1),
    ?assertEqual(fallback, Acc2#acc.state).

t_rev_missing_and_found_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2 | _]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message({not_found, missing}, W1, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    ?assertEqual(fallback, Acc2#acc.state).

t_rev_needs_body_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {stop, Acc1} = handle_rev_message({error, needs_body}, W1, Acc0),
    ?assertEqual(fallback, Acc1#acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[W2, W3]])),
    % Before the quorum, even after agreeing replies
    {ok, Acc2} = handle_rev_message(?REV_A, W1, rev_acc(3)),
    {stop, Acc3} = handle_rev_message({error, needs_body}, W2, Acc2),
    ?assertEqual(fallback, Acc3#acc.state).

% A node still running a release without fabric_rpc:get_doc_rev/3 exits
t_rev_exit_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1 | _]} = Acc0 = rev_acc(2),
    Undef = {rexi_EXIT, {undef, [{fabric_rpc, get_doc_rev, 3, []}]}},
    {stop, Acc1} = handle_rev_message(Undef, W1, Acc0),
    ?assertEqual(fallback, Acc1#acc.state).

t_rev_down_workers(_) ->
    mock_rev_cleanup(),
    Acc0 = rev_acc(2),
    Down = fun(Node) -> {rexi_DOWN, nil, {nil, Node}, nil} end,
    {ok, Acc1} = handle_rev_message(Down('n1@h'), nil, Acc0),
    ?assertEqual(2, length(Acc1#acc.workers)),
    {stop, Acc2} = handle_rev_message(Down('n2@h'), nil, Acc1),
    ?assertEqual(fallback, Acc2#acc.state).

t_rev_unreachable_quorum_falls_back(_) ->
    mock_rev_cleanup(),
    #acc{workers = [W1 | _]} = Acc0 = rev_acc(3),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {stop, Acc2} = handle_rev_message({rexi_DOWN, nil, {nil, 'n2@h'}, nil}, nil, Acc1),
    ?assertEqual(fallback, Acc2#acc.state).

mock_go_rev() ->
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),
    meck:expect(fabric_util, submit_jobs, fun(_, _, _) -> [] end),
    meck:expect(fabric_util, create_monitors, fun(_) -> ok end),
    meck:expect(fabric_util, cleanup, fun(_) -> ok end),
    meck:expect(rexi_monitor, stop, fun(_) -> ok end),
    meck:expect(mem3, shards, fun(_, _) -> [] end),
    meck:expect(mem3, n, fun(_) -> 3 end),
    meck:expect(mem3, quorum, fun(_) -> 2 end).

t_go_rev_quorum(_) ->
    mock_go_rev(),
    Deleted = {ok, {{3, [<<"c">>]}, true}},
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        {ok, #acc{state = r_met, q_reply = Deleted}}
    end),
    ?assertEqual({not_found, deleted}, go_rev("test", "one", [])),
    ?assertEqual(Deleted, go_rev("test", "one", [deleted])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, quorum]])),
    ?assertNot(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, fallback]])).

t_go_rev_fallback(_) ->
    mock_go_rev(),
    Doc = #doc{id = <<"one">>, revs = {2, [<<"b">>, <<"a">>]}},
    meck:expect(
        fabric_util,
        recv,
        5,
        meck:seq([
            {ok, #acc{state = fallback}},
            {ok, #acc{
                state = r_met,
                replies = [fabric_util:kv({ok, Doc}, 2)],
                q_reply = {ok, Doc}
            }}
        ])
    ),
    ?assertEqual({ok, {{2, [<<"b">>, <<"a">>]}, false}}, go_rev("test", "one", [])),
    ?assertEqual(2, meck:num_calls(fabric_util, recv, 5)),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, fallback]])).

% A fallback signal arriving just before the deadline leaves the fallback the
% remaining time only, not a full request timeout of its own.
t_go_rev_fallback_within_deadline(_) ->
    mock_go_rev(),
    meck:expect(fabric_util, request_timeout, fun() -> 200 end),
    Self = self(),
    meck:expect(fabric_util, recv, fun(_, _, Fun, _, Timeout) ->
        Self ! {recv_timeout, Timeout},
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                timer:sleep(150),
                {ok, #acc{state = fallback}};
            _ ->
                {timeout, #acc{workers = []}}
        end
    end),
    ?assertEqual({error, timeout}, go_rev("test", "one", [])),
    meck:delete(fabric_util, request_timeout, 0),
    receive
        {recv_timeout, First} -> ?assert(First > 150 andalso First =< 200)
    end,
    receive
        {recv_timeout, Second} -> ?assert(Second =< 50)
    end.

t_go_rev_timeout_does_not_fall_back(_) ->
    mock_go_rev(),
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) -> {timeout, #acc{workers = []}} end),
    ?assertEqual({error, timeout}, go_rev("test", "one", [])),
    ?assertEqual(1, meck:num_calls(fabric_util, recv, 5)).

-endif.
