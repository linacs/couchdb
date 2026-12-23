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

% Modified by Omniscol for its fork of CouchDB 3.5.3: see FORK.md.

-module(fabric_doc_open).

-export([go/3, go_rev/3, go_atts/3, go_raw/3]).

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

-record(revs_acc, {
    id,
    body_job,
    order,
    workers,
    r,
    state = r_not_met,
    replies = [],
    votes = [],
    bodies = [],
    q_reply,
    body_worker,
    hedge_worker,
    hedge_from = infinity,
    hedge_ms_per_mb = 0,
    body_size = 0
}).

go(DbName, Id, Options) ->
    case digest_read(DbName, Id, Options) of
        true -> go_digest(DbName, Id, Options);
        false -> go(DbName, Id, Options, fabric_util:request_timeout())
    end.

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

% The copies' revisions are counted as go/3 counts their documents; a real
% disagreement, an error or a copy that needs the body falls back once to go/3.
go_rev(DbName, Id, Options) ->
    Deadline = deadline(fabric_util:request_timeout()),
    Quorum =
        case rev_path_allowed(DbName, Id) of
            true -> revs_quorum(DbName, Id, Options, none, Deadline);
            false -> fallback
        end,
    case Quorum of
        {ok, #revs_acc{q_reply = Reply} = Acc} ->
            couch_stats:increment_counter([fabric, doc_rev, quorum]),
            repair_in_background(Acc, fun() -> repair_by_reading(DbName, Id, Options) end),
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

% The body comes from the nearest copy, only the revisions from the others.
go_digest(DbName, Id, Options) ->
    BodyJob = {open_doc, [Id, [deleted | Options]]},
    digest_quorum(DbName, Id, Options, BodyJob, fun(Reply, Votes) ->
        NodeRevs = [
            {N, [{Pos, Rev}]}
         || {#shard{node = N}, {ok, {{Pos, [Rev | _]}, _}}} <- Votes
        ],
        read_repair(#acc{
            dbname = DbName,
            replies = fabric_util:update_counter(Reply, 1, []),
            node_revs = NodeRevs
        })
    end).

% As go_digest/3, the nearest copy reading only the attachments. A doc without
% its body must never reach read_repair/1, which would store it as it is.
go_atts(DbName, Id, Options) ->
    case digest_read(DbName, Id, Options) andalso lists:all(fun atts_option/1, Options) of
        true ->
            BodyJob = {get_doc_atts, [Id, Options]},
            digest_quorum(DbName, Id, Options, BodyJob, fun(_Reply, _Votes) ->
                repair_by_reading(DbName, Id, Options)
            end);
        false ->
            go(DbName, Id, Options)
    end.

% As go_atts/3, the nearest copy sending the body as it is stored on disk. A
% fallback reads the doc as go/3 does, its body decoded.
go_raw(DbName, Id, Options) ->
    case digest_read(DbName, Id, Options) andalso lists:all(fun atts_option/1, Options) of
        true ->
            BodyJob = {get_doc_raw, [Id, Options]},
            digest_quorum(DbName, Id, Options, BodyJob, fun(_Reply, _Votes) ->
                repair_by_reading(DbName, Id, Options)
            end);
        false ->
            go(DbName, Id, Options)
    end.

% Without a body to write back, the copies are read whole again, waiting for
% every one: a quorum of copies that agree would stop before hearing the one
% behind.
repair_by_reading(DbName, Id, Options) ->
    go(DbName, Id, [{r, mem3:n(DbName)} | Options], fabric_util:request_timeout()).

digest_quorum(DbName, Id, Options, BodyJob, Repair) ->
    Deadline = deadline(fabric_util:request_timeout()),
    case revs_quorum(DbName, Id, Options, BodyJob, Deadline) of
        {ok, #revs_acc{q_reply = {not_found, missing}}} ->
            couch_stats:increment_counter([fabric, digest_read, quorum]),
            {not_found, missing};
        {ok, #revs_acc{votes = Votes} = Acc} ->
            couch_stats:increment_counter([fabric, digest_read, quorum]),
            Reply = quorum_body(Acc),
            repair_in_background(Acc, fun() -> Repair(Reply, Votes) end),
            format_reply(Reply, not lists:member(deleted, Options));
        fallback ->
            couch_stats:increment_counter([fabric, digest_read, fallback]),
            go(DbName, Id, Options, remaining(Deadline));
        Error ->
            Error
    end.

digest_read(DbName, Id, Options) ->
    config:get_boolean("fabric", "digest_reads", false) andalso
        rev_path_allowed(DbName, Id) andalso
        lists:all(fun digest_option/1, Options).

% Options the nearest copy renders as the first copy of the quorum does today
digest_option({Key, _}) ->
    lists:member(Key, [user_ctx, io_priority, r, atts_since]);
digest_option(Option) ->
    lists:member(Option, [
        revs,
        revs_info,
        conflicts,
        deleted_conflicts,
        local_seq,
        attachments,
        att_encoding_info,
        deleted,
        ejson_body
    ]).

% atts_since, for one, would stub attachments the copy reading them returns whole
atts_option({Key, _}) ->
    lists:member(Key, [user_ctx, io_priority, r]);
atts_option(_Option) ->
    false.

% The after_doc_read hooks of _users and _replicator, and _local docs, need
% the body: every copy would answer needs_body.
rev_path_allowed(_DbName, <<?LOCAL_DOC_PREFIX, _/binary>>) ->
    false;
rev_path_allowed(DbName, _Id) ->
    not (fabric_util:is_users_db(DbName) orelse fabric_util:is_replicator_db(DbName)).

revs_quorum(DbName, Id, Options, BodyJob, Deadline) ->
    Shards = mem3:shards(DbName, Id),
    {BodyWorker, Workers, HedgeFrom} =
        case BodyJob of
            none ->
                {undefined, fabric_util:submit_jobs(Shards, get_doc_rev, [Id, Options]), infinity};
            {BodyHandler, BodyArgs} ->
                {Local, SameZone, OtherZone} = mem3:group_by_proximity(Shards),
                [Nearest | Others] = Local ++ SameZone ++ OtherZone,
                [Body] = fabric_util:submit_jobs([Nearest], BodyHandler, BodyArgs),
                RevWorkers = fabric_util:submit_jobs(Others, get_doc_rev, [Id, Options]),
                HedgeMsec = config:get_integer("fabric", "digest_read_hedge_ms", 50),
                {Body, [Body | RevWorkers], deadline(HedgeMsec)}
        end,
    Acc0 = #revs_acc{
        id = Id,
        body_job = BodyJob,
        order = Workers,
        workers = Workers,
        r = min(mem3:n(DbName), fabric_util:r_from_opts(DbName, Options)),
        body_worker = BodyWorker,
        hedge_from = HedgeFrom,
        hedge_ms_per_mb = config:get_integer("fabric", "digest_read_hedge_ms_per_mb", 20)
    },
    RexiMon = fabric_util:create_monitors(Workers),
    try
        revs_recv(Acc0, Deadline)
    after
        rexi_monitor:stop(RexiMon)
    end.

revs_recv(Acc, Deadline) ->
    HedgeAt = hedge_at(Acc),
    Timeout = min(remaining(Deadline), remaining(HedgeAt)),
    case
        fabric_util:recv(Acc#revs_acc.workers, #shard.ref, fun handle_rev_message/3, Acc, Timeout)
    of
        {ok, Acc1} ->
            revs_next(Acc1, Deadline);
        {timeout, #revs_acc{workers = Workers} = Acc1} ->
            case HedgeAt =/= infinity andalso remaining(Deadline) > 0 of
                true ->
                    {_, Acc2} = progress(Acc1),
                    revs_next(Acc2, Deadline);
                false ->
                    log_timeout(Acc1),
                    fabric_util:cleanup(Workers),
                    {error, timeout}
            end;
        Error ->
            Error
    end.

revs_next(#revs_acc{state = done} = Acc, _Deadline) ->
    {ok, Acc};
revs_next(#revs_acc{state = fallback}, _Deadline) ->
    fallback;
revs_next(#revs_acc{state = hedge} = Acc, Deadline) ->
    revs_next(hedge(Acc), Deadline);
revs_next(Acc, Deadline) ->
    revs_recv(Acc, Deadline).

handle_rev_message({rexi_DOWN, _, {_, Node}, _}, _Worker, Acc) ->
    Up = fun(#shard{node = N}) -> N /= Node end,
    progress(Acc#revs_acc{
        workers = lists:filter(Up, Acc#revs_acc.workers),
        order = lists:filter(Up, Acc#revs_acc.order)
    });
handle_rev_message(Reply, Worker, Acc) ->
    case lists:member(Worker, Acc#revs_acc.workers) of
        true -> handle_worker_reply(Reply, Worker, Acc);
        false -> {ok, Acc}
    end.

% A vote past the quorum is judged as the others. It is most often that of the
% copy reading the body, the coordinator's own when it holds one, which
% open_doc then hears first: ahead of the quorum, it makes the read fall back;
% behind, it calls for the repair.
handle_worker_reply({rexi_EXIT, _Reason}, _Worker, Acc) ->
    fall_back(Acc);
handle_worker_reply(Reply, Worker, Acc0) ->
    Acc = Acc0#revs_acc{workers = lists:delete(Worker, Acc0#revs_acc.workers)},
    case rev_vote(Reply) of
        needs_body_or_error ->
            fall_back(Acc);
        {Vote, Size} ->
            Replies = fabric_util:update_counter(Vote, 1, Acc#revs_acc.replies),
            Votes = [{Worker, Vote} | Acc#revs_acc.votes],
            BodySize = max(Size, Acc#revs_acc.body_size),
            progress(
                add_body(Reply, Acc#revs_acc{replies = Replies, votes = Votes, body_size = BodySize})
            )
    end.

% A copy announces the size of the body it would send; one running an earlier
% release votes without it.
rev_vote({ok, #doc{revs = Revs, deleted = Deleted}}) ->
    {{ok, {Revs, Deleted}}, 0};
rev_vote({ok, {{_Pos, _Revs} = RevPath, Deleted, Size}}) when is_integer(Size) ->
    {{ok, {RevPath, Deleted}}, Size};
rev_vote({ok, {{_Pos, _Revs}, _Deleted}} = Vote) ->
    {Vote, 0};
rev_vote({not_found, missing} = Vote) ->
    {Vote, 0};
rev_vote(_NeedsBodyOrError) ->
    needs_body_or_error.

add_body({ok, #doc{}} = Body, Acc) ->
    Acc#revs_acc{bodies = [Body | Acc#revs_acc.bodies]};
add_body(_Reply, Acc) ->
    Acc.

progress(#revs_acc{state = r_not_met, replies = Replies, r = R} = Acc) ->
    case [Vote || {_, {Vote, Count}} <- Replies, Count >= R] of
        [QuorumVote | _] ->
            {Waiting, Cut} = lists:partition(
                fun(W) -> W =:= Acc#revs_acc.body_worker end, Acc#revs_acc.workers
            ),
            fabric_util:cleanup(Cut),
            progress(Acc#revs_acc{state = r_met, q_reply = QuorumVote, workers = Waiting});
        [] ->
            Best = lists:max([0 | [Count || {_, {_, Count}} <- Replies]]),
            case Best + length(Acc#revs_acc.workers) >= R of
                true -> {ok, Acc};
                false -> fall_back(Acc)
            end
    end;
progress(#revs_acc{state = r_met, body_worker = BodyWorker, q_reply = QuorumVote} = Acc) ->
    case only_ancestors_dissent(Acc#revs_acc.id, Acc#revs_acc.replies, QuorumVote) of
        false ->
            fall_back(Acc);
        true when BodyWorker =:= undefined; QuorumVote =:= {not_found, missing} ->
            done(Acc);
        true ->
            case quorum_body(Acc) of
                {ok, _} -> done(Acc);
                none -> wait_or_hedge(Acc)
            end
    end.

% Waiting for the body leaves the receive loop, which then runs no longer than
% the hedge.
wait_or_hedge(#revs_acc{hedge_worker = undefined, workers = Workers} = Acc) ->
    case Workers =:= [] orelse remaining(hedge_at(Acc)) =:= 0 of
        true -> {stop, Acc#revs_acc{state = hedge}};
        false -> {stop, Acc}
    end;
wait_or_hedge(#revs_acc{workers = []} = Acc) ->
    fall_back(Acc);
wait_or_hedge(Acc) ->
    {ok, Acc}.

% The hedge is due digest_read_hedge_ms after the request, later by the time a
% copy takes to read the largest body the votes announced.
hedge_at(#revs_acc{state = r_met, hedge_worker = undefined, hedge_from = From} = Acc) when
    From =/= infinity
->
    From + Acc#revs_acc.body_size * Acc#revs_acc.hedge_ms_per_mb div 1000000;
hedge_at(_Acc) ->
    infinity.

hedge(#revs_acc{q_reply = QuorumVote, votes = Votes, body_job = {Handler, Args}} = Acc) ->
    case [W || W <- Acc#revs_acc.order, lists:member({W, QuorumVote}, Votes)] of
        [Nearest | _] ->
            couch_stats:increment_counter([fabric, digest_read, hedge]),
            [Hedge] = fabric_util:submit_jobs([Nearest], Handler, Args),
            Workers = [Hedge | Acc#revs_acc.workers],
            Acc#revs_acc{state = r_met, hedge_worker = Hedge, workers = Workers};
        [] ->
            {stop, Acc1} = fall_back(Acc),
            Acc1
    end.

quorum_body(#revs_acc{q_reply = {ok, {Revs, Deleted}}, bodies = Bodies}) ->
    case [B || {ok, #doc{revs = R, deleted = D}} = B <- Bodies, R =:= Revs, D =:= Deleted] of
        [Body | _] -> Body;
        [] -> none
    end.

% The rule of handle_response/1: a quorum whose only dissent is its ancestors
% answers, anything else is a real disagreement.
only_ancestors_dissent(Id, Replies, QuorumVote) ->
    AsDoc = fun
        ({ok, {Revs, Deleted}}) -> {ok, #doc{id = Id, revs = Revs, deleted = Deleted}};
        (NotFound) -> NotFound
    end,
    AsDocs = lists:foldl(
        fun({_, {Vote, Count}}, Acc) -> fabric_util:update_counter(AsDoc(Vote), Count, Acc) end,
        [],
        Replies
    ),
    case fabric_util:remove_ancestors(AsDocs, []) of
        [{_, {Survivor, _}}] -> Survivor =:= AsDoc(QuorumVote);
        _ -> false
    end.

repair_in_background(#revs_acc{replies = [_]}, _Repair) ->
    ok;
repair_in_background(_Acc, Repair) ->
    spawn(Repair),
    ok.

done(#revs_acc{workers = Workers} = Acc) ->
    fabric_util:cleanup(Workers),
    {stop, Acc#revs_acc{workers = [], state = done}}.

fall_back(#revs_acc{workers = Workers} = Acc) ->
    fabric_util:cleanup(Workers),
    {stop, Acc#revs_acc{workers = [], state = fallback}}.

% Each worker is logged under the job it runs
log_timeout(#revs_acc{body_job = {Handler, _}, workers = Workers} = Acc) ->
    IsBody = fun(W) -> W =:= Acc#revs_acc.body_worker orelse W =:= Acc#revs_acc.hedge_worker end,
    {BodyWorkers, RevWorkers} = lists:partition(IsBody, Workers),
    fabric_util:log_timeout([{atom_to_list(Handler), BodyWorkers}, {"get_doc_rev", RevWorkers}]);
log_timeout(#revs_acc{workers = Workers}) ->
    fabric_util:log_timeout(Workers, "get_doc_rev").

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
    config,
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
                ?TDEF_FE(t_rev_ancestor_dissent_answers),
                ?TDEF_FE(t_rev_history_divergence_falls_back),
                ?TDEF_FE(t_rev_missing_and_found),
                ?TDEF_FE(t_rev_needs_body_falls_back),
                ?TDEF_FE(t_rev_exit_falls_back),
                ?TDEF_FE(t_rev_vote_announces_size),
                ?TDEF_FE(t_rev_down_workers),
                ?TDEF_FE(t_rev_unreachable_quorum_falls_back),
                ?TDEF_FE(t_rev_path_excludes_hooked_dbs),
                ?TDEF_FE(t_go_rev_quorum),
                ?TDEF_FE(t_go_rev_fallback),
                ?TDEF_FE(t_go_rev_fallback_within_deadline),
                ?TDEF_FE(t_go_rev_timeout_does_not_fall_back),
                ?TDEF_FE(t_go_rev_repairs_in_background),
                ?TDEF_FE(t_go_rev_hooked_db_reads_the_doc),
                ?TDEF_FE(t_digest_body_from_quorum),
                ?TDEF_FE(t_digest_late_dissent_falls_back),
                ?TDEF_FE(t_digest_missing_needs_no_body),
                ?TDEF_FE(t_digest_slow_body_hedges),
                ?TDEF_FE(t_digest_body_of_ancestor_hedges),
                ?TDEF_FE(t_digest_hedge_skips_down_copies),
                ?TDEF_FE(t_digest_hedge_waits_for_large_body),
                ?TDEF_FE(t_digest_late_reply_ignored),
                ?TDEF_FE(t_digest_read_options),
                ?TDEF_FE(t_go_digest_quorum),
                ?TDEF_FE(t_go_digest_repairs_in_background),
                ?TDEF_FE(t_go_digest_repairs_a_late_body),
                ?TDEF_FE(t_go_digest_fallback),
                ?TDEF_FE(t_go_digest_hedge_timer),
                ?TDEF_FE(t_go_digest_hedge_timer_follows_size),
                ?TDEF_FE(t_go_digest_timeout_logs_each_job),
                ?TDEF_FE(t_go_atts_quorum),
                ?TDEF_FE(t_go_atts_repairs_from_whole_docs),
                ?TDEF_FE(t_go_atts_fallback_reads_the_doc),
                ?TDEF_FE(t_go_atts_hedge_reads_the_atts),
                ?TDEF_FE(t_go_atts_options)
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
-define(REV_A_SIZED(Size), {ok, {{2, [<<"a2">>, <<"a1">>]}, false, Size}}).

-define(DOC_A, {ok, #doc{id = <<"one">>, revs = {2, [<<"a2">>, <<"a1">>]}}}).
-define(DOC_B, {ok, #doc{id = <<"one">>, revs = {1, [<<"a1">>]}}}).
-define(ATTS_A, {ok, #doc{id = <<"one">>, revs = {2, [<<"a2">>, <<"a1">>]}, body = []}}).

rev_acc(R) ->
    Workers = [
        #shard{node = list_to_atom("n" ++ integer_to_list(I) ++ "@h"), ref = make_ref()}
     || I <- lists:seq(1, 3)
    ],
    #revs_acc{workers = Workers, order = Workers, r = R}.

% The first copy is asked for the body, the two others for their revisions
digest_acc(R) ->
    #revs_acc{workers = [Body | _]} = Acc = rev_acc(R),
    Acc#revs_acc{body_worker = Body, id = <<"one">>, body_job = {open_doc, [<<"one">>, [deleted]]}}.

mock_rev_cleanup() ->
    meck:expect(fabric_util, cleanup, fun(_) -> ok end).

% The hedge falls due now
due(Acc) ->
    Acc#revs_acc{hedge_from = erlang:monotonic_time(millisecond)}.

t_rev_quorum_met(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    ?assertEqual([W2, W3], Acc1#revs_acc.workers),
    {stop, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    ?assertEqual(done, Acc2#revs_acc.state),
    ?assertEqual(?REV_A, Acc2#revs_acc.q_reply),
    ?assert(meck:called(fabric_util, cleanup, [[W3]])).

t_rev_missing_quorum_met(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2 | _]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message({not_found, missing}, W1, Acc0),
    {stop, Acc2} = handle_rev_message({not_found, missing}, W2, Acc1),
    ?assertEqual(done, Acc2#revs_acc.state),
    ?assertEqual({not_found, missing}, Acc2#revs_acc.q_reply).

% The A, B, B case: open_doc would hand A back after a repair, so a quorum on
% B must not answer.
t_rev_divergence_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_B, W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_B, W3, Acc2),
    ?assertEqual(fallback, Acc3#revs_acc.state).

% A copy without the last write yet, which open_doc repairs in the background
t_rev_ancestor_dissent_answers(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_B, W1, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(done, Acc3#revs_acc.state),
    ?assertEqual(?REV_A, Acc3#revs_acc.q_reply),
    ?assertEqual(2, length(Acc3#revs_acc.replies)).

% Same winner reached through different histories is a disagreement for
% open_doc too (fabric_util:make_key/1), which repairs it.
t_rev_history_divergence_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    Other = {ok, {{2, [<<"a2">>, <<"x1">>]}, false}},
    {ok, Acc1} = handle_rev_message(Other, W1, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(fallback, Acc3#revs_acc.state).

% A copy that has not received a new doc yet holds an ancestor of it, while a
% quorum that misses a doc another copy has does not answer.
t_rev_missing_and_found(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {ok, Acc1} = handle_rev_message({not_found, missing}, W1, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(done, Acc3#revs_acc.state),
    {ok, Acc4} = handle_rev_message(?REV_A, W1, Acc0),
    {ok, Acc5} = handle_rev_message({not_found, missing}, W2, Acc4),
    {stop, Acc6} = handle_rev_message({not_found, missing}, W3, Acc5),
    ?assertEqual(fallback, Acc6#revs_acc.state).

t_rev_needs_body_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(2),
    {stop, Acc1} = handle_rev_message({error, needs_body}, W1, Acc0),
    ?assertEqual(fallback, Acc1#revs_acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[W2, W3]])),
    % Before the quorum, even after agreeing replies
    #revs_acc{workers = [V1, V2 | _]} = Acc2 = rev_acc(3),
    {ok, Acc3} = handle_rev_message(?REV_A, V1, Acc2),
    {stop, Acc4} = handle_rev_message({error, needs_body}, V2, Acc3),
    ?assertEqual(fallback, Acc4#revs_acc.state).

% A node still running a release without fabric_rpc:get_doc_rev/3 exits
t_rev_exit_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1 | _]} = Acc0 = rev_acc(2),
    Undef = {rexi_EXIT, {undef, [{fabric_rpc, get_doc_rev, 3, []}]}},
    {stop, Acc1} = handle_rev_message(Undef, W1, Acc0),
    ?assertEqual(fallback, Acc1#revs_acc.state).

% A copy announces the size of the body it would send beside its vote: one of
% an earlier release, which announces none, still agrees with it.
t_rev_vote_announces_size(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1, W2, W3]} = Acc0 = rev_acc(3),
    {ok, Acc1} = handle_rev_message(?REV_A_SIZED(3000000), W1, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_A_SIZED(1000), W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(done, Acc3#revs_acc.state),
    ?assertEqual(?REV_A, Acc3#revs_acc.q_reply),
    ?assertEqual([fabric_util:kv(?REV_A, 3)], Acc3#revs_acc.replies),
    ?assertEqual(3000000, Acc3#revs_acc.body_size).

t_rev_down_workers(_) ->
    mock_rev_cleanup(),
    Acc0 = rev_acc(2),
    Down = fun(Node) -> {rexi_DOWN, nil, {nil, Node}, nil} end,
    {ok, Acc1} = handle_rev_message(Down('n1@h'), nil, Acc0),
    ?assertEqual(2, length(Acc1#revs_acc.workers)),
    {stop, Acc2} = handle_rev_message(Down('n2@h'), nil, Acc1),
    ?assertEqual(fallback, Acc2#revs_acc.state).

t_rev_unreachable_quorum_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [W1 | _]} = Acc0 = rev_acc(3),
    {ok, Acc1} = handle_rev_message(?REV_A, W1, Acc0),
    {stop, Acc2} = handle_rev_message({rexi_DOWN, nil, {nil, 'n2@h'}, nil}, nil, Acc1),
    ?assertEqual(fallback, Acc2#revs_acc.state).

t_rev_path_excludes_hooked_dbs(_) ->
    ?assertNot(rev_path_allowed(<<"_users">>, <<"doc">>)),
    ?assertNot(rev_path_allowed(<<"db/_replicator">>, <<"doc">>)),
    ?assertNot(rev_path_allowed(<<"db">>, <<"_local/doc">>)),
    ?assert(rev_path_allowed(<<"db">>, <<"doc">>)).

t_digest_body_from_quorum(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    {ok, Acc1} = handle_rev_message(?DOC_A, Body, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    ?assertEqual(done, Acc2#revs_acc.state),
    ?assertEqual(?DOC_A, quorum_body(Acc2)),
    ?assert(meck:called(fabric_util, cleanup, [[W3]])),
    % A quorum reached first waits for the body out of the receive loop, and its
    % vote no longer changes it
    {ok, Acc3} = handle_rev_message(?REV_A, W2, Acc0),
    {stop, Acc4} = handle_rev_message(?REV_A, W3, Acc3),
    ?assertEqual(r_met, Acc4#revs_acc.state),
    ?assertEqual([Body], Acc4#revs_acc.workers),
    {stop, Acc5} = handle_rev_message(?DOC_A, Body, Acc4),
    ?assertEqual(done, Acc5#revs_acc.state),
    ?assertEqual(?DOC_A, quorum_body(Acc5)),
    ?assertEqual(?REV_A, Acc5#revs_acc.q_reply),
    ?assertEqual([fabric_util:kv(?REV_A, 3)], Acc5#revs_acc.replies).

% The copy reading the body answers after the quorum with a revision the quorum
% lacks, as after a write only it received: like any dissent that is not an
% ancestor, the copies are read again whole, as open_doc reads them.
t_digest_late_dissent_falls_back(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    {ok, Acc1} = handle_rev_message(?REV_B, W2, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_B, W3, Acc1),
    {stop, Acc3} = handle_rev_message(?DOC_A, Body, Acc2),
    ?assertEqual(fallback, Acc3#revs_acc.state),
    Branch = {ok, #doc{id = <<"one">>, revs = {2, [<<"b2">>, <<"a1">>]}}},
    {ok, Acc4} = handle_rev_message(?REV_A, W2, Acc0),
    {stop, Acc5} = handle_rev_message(?REV_A, W3, Acc4),
    {stop, Acc6} = handle_rev_message(Branch, Body, Acc5),
    ?assertEqual(fallback, Acc6#revs_acc.state).

t_digest_missing_needs_no_body(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    {ok, Acc1} = handle_rev_message({not_found, missing}, W2, Acc0),
    {stop, Acc2} = handle_rev_message({not_found, missing}, W3, Acc1),
    ?assertEqual(done, Acc2#revs_acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[Body]])).

mock_hedge(#shard{} = Copy) ->
    mock_rev_cleanup(),
    meck:expect(couch_stats, increment_counter, fun(_) -> ok end),
    Hedge = Copy#shard{ref = make_ref()},
    meck:expect(fabric_util, submit_jobs, fun(_, _, _) -> [Hedge] end),
    Hedge.

% The second copy is asked once the hedge is due, as the nearest of those that
% voted for the quorum.
t_digest_slow_body_hedges(_) ->
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    Hedge = mock_hedge(W2),
    {ok, Acc1} = handle_rev_message(?REV_A, W2, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_A, W3, Acc1),
    ?assertEqual(r_met, Acc2#revs_acc.state),
    {stop, Acc3} = progress(due(Acc2)),
    ?assertEqual(hedge, Acc3#revs_acc.state),
    Acc4 = hedge(Acc3),
    ?assert(meck:called(fabric_util, submit_jobs, [[W2], open_doc, [<<"one">>, [deleted]]])),
    ?assertEqual([Hedge, Body], Acc4#revs_acc.workers),
    % The first body to arrive wins
    {stop, Acc5} = handle_rev_message(?DOC_A, Hedge, Acc4),
    ?assertEqual(done, Acc5#revs_acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[Body]])),
    {stop, Acc6} = handle_rev_message(?DOC_A, Body, Acc4),
    ?assertEqual(done, Acc6#revs_acc.state),
    ?assert(meck:called(fabric_util, cleanup, [[Hedge]])).

% The nearest copy has not received the last write yet: its body is not the
% quorum's, so the hedge goes at once, and a hedge without it falls back.
t_digest_body_of_ancestor_hedges(_) ->
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    Hedge = mock_hedge(W2),
    {ok, Acc1} = handle_rev_message(?DOC_B, Body, Acc0),
    {ok, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(hedge, Acc3#revs_acc.state),
    Acc4 = hedge(Acc3),
    {stop, Acc5} = handle_rev_message(?DOC_B, Hedge, Acc4),
    ?assertEqual(fallback, Acc5#revs_acc.state).

% Its node down, a copy cannot send the body: the hedge goes to another one,
% and with none left the read falls back.
t_digest_hedge_skips_down_copies(_) ->
    #revs_acc{workers = [_Body, W2, W3]} = Acc0 = digest_acc(2),
    Hedge = mock_hedge(W3),
    Down = fun(Node) -> {rexi_DOWN, nil, {nil, Node}, nil} end,
    {ok, Acc1} = handle_rev_message(?REV_A, W2, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_A, W3, Acc1),
    {stop, Acc3} = handle_rev_message(Down('n2@h'), nil, Acc2),
    {stop, Acc4} = progress(due(Acc3)),
    ?assertMatch(#revs_acc{state = r_met, hedge_worker = Hedge}, hedge(Acc4)),
    ?assert(meck:called(fabric_util, submit_jobs, [[W3], open_doc, '_'])),
    {stop, Acc5} = handle_rev_message(Down('n3@h'), nil, Acc3),
    {stop, Acc6} = progress(due(Acc5)),
    ?assertMatch(#revs_acc{state = fallback, workers = []}, hedge(Acc6)).

% The copy reading a large body takes longer: the hedge waits for it by
% digest_read_hedge_ms_per_mb for each megabyte the largest vote announced.
t_digest_hedge_waits_for_large_body(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [_Body, W2, W3]} = Acc0 = digest_acc(2),
    Acc1 = (due(Acc0))#revs_acc{hedge_ms_per_mb = 20},
    {ok, Acc2} = handle_rev_message(?REV_A_SIZED(5000000), W2, Acc1),
    {stop, Acc3} = handle_rev_message(?REV_A, W3, Acc2),
    ?assertEqual(r_met, Acc3#revs_acc.state),
    ?assertEqual(Acc1#revs_acc.hedge_from + 100, hedge_at(Acc3)),
    % Votes without a size leave the hedge due at digest_read_hedge_ms
    {ok, Acc4} = handle_rev_message(?REV_A_SIZED(0), W2, Acc1),
    {stop, Acc5} = handle_rev_message(?REV_A, W3, Acc4),
    ?assertEqual(hedge, Acc5#revs_acc.state).

t_digest_late_reply_ignored(_) ->
    mock_rev_cleanup(),
    #revs_acc{workers = [Body, W2, W3]} = Acc0 = digest_acc(2),
    {ok, Acc1} = handle_rev_message(?DOC_A, Body, Acc0),
    {stop, Acc2} = handle_rev_message(?REV_A, W2, Acc1),
    ?assertEqual({ok, Acc2}, handle_rev_message(?REV_B, W3, Acc2)).

t_digest_read_options(_) ->
    meck:expect(config, get_boolean, fun
        ("fabric", "digest_reads", _) -> true;
        (Section, Key, Default) -> meck:passthrough([Section, Key, Default])
    end),
    Options = [{user_ctx, #user_ctx{}}, {r, "2"}, revs, conflicts, attachments, deleted],
    ?assert(digest_read(<<"db">>, <<"doc">>, Options)),
    ?assertNot(digest_read(<<"db">>, <<"doc">>, [{doc_info, true}])),
    ?assertNot(digest_read(<<"db">>, <<"doc">>, [latest])),
    ?assertNot(digest_read(<<"_users">>, <<"doc">>, [])),
    ?assertNot(digest_read(<<"db">>, <<"_local/doc">>, [])),
    meck:expect(config, get_boolean, fun(_, _, Default) -> Default end),
    ?assertNot(digest_read(<<"db">>, <<"doc">>, [])).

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
        {ok, #revs_acc{state = done, q_reply = Deleted, replies = [fabric_util:kv(Deleted, 2)]}}
    end),
    ?assertEqual({not_found, deleted}, go_rev("test", "one", [])),
    ?assertEqual(Deleted, go_rev("test", "one", [deleted])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, quorum]])),
    ?assertNot(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, fallback]])),
    ?assertNot(meck:called(fabric_util, submit_jobs, ['_', open_doc, '_'])).

t_go_rev_fallback(_) ->
    mock_go_rev(),
    Doc = #doc{id = <<"one">>, revs = {2, [<<"b">>, <<"a">>]}},
    meck:expect(
        fabric_util,
        recv,
        5,
        meck:seq([
            {ok, #revs_acc{state = fallback}},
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
                {ok, #revs_acc{state = fallback}};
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
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) -> {timeout, #revs_acc{workers = []}} end),
    ?assertEqual({error, timeout}, go_rev("test", "one", [])),
    ?assertEqual(1, meck:num_calls(fabric_util, recv, 5)).

% The copies are read whole again, the one behind included even when it answers
% last, and repaired as open_doc repairs them.
t_go_rev_repairs_in_background(_) ->
    mock_digest(),
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    {ok, Doc} = ?DOC_A,
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, _) ->
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                Replies = [fabric_util:kv(?REV_A, 2), fabric_util:kv(?REV_B, 1)],
                {ok, #revs_acc{state = done, q_reply = ?REV_A, replies = Replies}};
            _ ->
                behind_answers_last(Fun, Workers, Acc0)
        end
    end),
    ?assertEqual({ok, {Doc#doc.revs, false}}, go_rev(<<"db">>, <<"one">>, [])),
    meck:wait(fabric, update_docs, '_', 1000),
    ?assert(meck:called(fabric_util, submit_jobs, ['_', open_doc, [<<"one">>, [deleted, {r, 3}]]])),
    ?assert(lists:member(Doc, meck:capture(first, fabric, update_docs, '_', 2))).

% Two copies send the quorum's doc, then the third its ancestor: a read that
% stops at its quorum never hears it.
behind_answers_last(Fun, [W1, W2, W3], Acc0) ->
    {ok, Acc1} = Fun(?DOC_A, W1, Acc0),
    case Fun(?DOC_A, W2, Acc1) of
        {ok, Acc2} ->
            {stop, Acc3} = Fun(?DOC_B, W3, Acc2),
            {ok, Acc3};
        {stop, Acc2} ->
            {ok, Acc2}
    end.

t_go_rev_hooked_db_reads_the_doc(_) ->
    mock_go_rev(),
    {ok, Doc} = ?DOC_A,
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        {ok, #acc{state = r_met, replies = [fabric_util:kv(?DOC_A, 3)], q_reply = ?DOC_A}}
    end),
    ?assertEqual({ok, {Doc#doc.revs, false}}, go_rev(<<"_users">>, <<"one">>, [])),
    ?assertNot(meck:called(fabric_util, submit_jobs, ['_', get_doc_rev, '_'])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, doc_rev, fallback]])).

mock_digest() ->
    mock_go_rev(),
    Shards = [#shard{node = N, ref = make_ref()} || N <- ['n1@h', 'n2@h', 'n3@h']],
    meck:expect(mem3, shards, fun(_, _) -> Shards end),
    meck:expect(mem3, group_by_proximity, fun(S) -> {[], S, []} end),
    meck:expect(fabric_util, submit_jobs, fun(S, _, _) -> [W#shard{ref = make_ref()} || W <- S] end),
    meck:expect(config, get_boolean, fun
        ("fabric", "digest_reads", _) -> true;
        (Section, Key, Default) -> meck:passthrough([Section, Key, Default])
    end),
    Shards.

t_go_digest_quorum(_) ->
    [S1, S2, S3] = mock_digest(),
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        Replies = [fabric_util:kv(?REV_A, 3)],
        {ok, #revs_acc{state = done, q_reply = ?REV_A, bodies = [?DOC_A], replies = Replies}}
    end),
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    ?assert(meck:called(fabric_util, submit_jobs, [[S1], open_doc, [<<"one">>, [deleted]]])),
    ?assert(meck:called(fabric_util, submit_jobs, [[S2, S3], get_doc_rev, [<<"one">>, []]])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, quorum]])),
    Tombstone = {ok, #doc{id = <<"one">>, revs = {3, [<<"c">>]}, deleted = true}},
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        Vote = {ok, {{3, [<<"c">>]}, true}},
        Replies = [fabric_util:kv(Vote, 3)],
        {ok, #revs_acc{state = done, q_reply = Vote, bodies = [Tombstone], replies = Replies}}
    end),
    ?assertEqual({not_found, deleted}, go(<<"db">>, <<"one">>, [])),
    ?assertEqual(Tombstone, go(<<"db">>, <<"one">>, [deleted])).

% The copies that voted for an ancestor get the body the coordinator holds
t_go_digest_repairs_in_background(_) ->
    [S1, S2, S3] = mock_digest(),
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        {ok, #revs_acc{
            state = done,
            q_reply = ?REV_A,
            bodies = [?DOC_A],
            replies = [fabric_util:kv(?REV_A, 2), fabric_util:kv(?REV_B, 1)],
            votes = [{S1, ?REV_A}, {S2, ?REV_A}, {S3, ?REV_B}]
        }}
    end),
    {ok, Doc} = ?DOC_A,
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    meck:wait(fabric, update_docs, '_', 1000),
    ?assert(meck:called(fabric, update_docs, [<<"db">>, [Doc], '_'])),
    Options = meck:capture(first, fabric, update_docs, '_', 3),
    NodeRevs = [{'n1@h', [{2, <<"a2">>}]}, {'n2@h', [{2, <<"a2">>}]}, {'n3@h', [{1, <<"a1">>}]}],
    ?assertEqual(NodeRevs, lists:sort(couch_util:get_value(read_repair, Options))).

% The copy reading the body is behind and answers once the two others made the
% quorum: the repair still reaches it.
t_go_digest_repairs_a_late_body(_) ->
    mock_digest(),
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, _) ->
        case Acc0 of
            #revs_acc{state = r_not_met} ->
                quorum_of_two(Fun, Workers, Acc0);
            #revs_acc{hedge_worker = undefined} ->
                [Body] = Workers,
                {stop, Acc1} = Fun(?DOC_B, Body, Acc0),
                {ok, Acc1};
            #revs_acc{hedge_worker = Hedge} ->
                {stop, Acc1} = Fun(?DOC_A, Hedge, Acc0),
                {ok, Acc1}
        end
    end),
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    meck:wait(fabric, update_docs, '_', 1000),
    Options = meck:capture(first, fabric, update_docs, '_', 3),
    ?assert(lists:member({'n1@h', [{1, <<"a1">>}]}, couch_util:get_value(read_repair, Options))).

% The two copies asked for their revisions make the quorum, which leaves the
% receive loop to wait for the body
quorum_of_two(Fun, [_Body, W2, W3], Acc0) ->
    {ok, Acc1} = Fun(?REV_A, W2, Acc0),
    {stop, Acc2} = Fun(?REV_A, W3, Acc1),
    {ok, Acc2}.

% Waiting for the body, the receive loop ends at the hedge
hedge_timeout(Acc, Timeout) ->
    timer:sleep(Timeout),
    {timeout, Acc}.

t_go_digest_fallback(_) ->
    mock_digest(),
    meck:expect(fabric_util, recv, fun(_, _, Fun, _, _) ->
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                {ok, #revs_acc{state = fallback}};
            _ ->
                {ok, #acc{state = r_met, replies = [fabric_util:kv(?DOC_A, 3)], q_reply = ?DOC_A}}
        end
    end),
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    ?assertEqual(2, meck:num_calls(fabric_util, recv, 5)),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, fallback]])).

% Only the wait for the body ends at the hedge, the others run to the request
% deadline
t_go_digest_hedge_timer(_) ->
    mock_digest(),
    meck:expect(config, get_integer, fun
        ("fabric", "digest_read_hedge_ms", _) -> 20;
        (Section, Key, Default) -> meck:passthrough([Section, Key, Default])
    end),
    Self = self(),
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, Timeout) ->
        Self ! {recv_timeout, Timeout},
        case Acc0 of
            #revs_acc{state = r_not_met} ->
                quorum_of_two(Fun, Workers, Acc0);
            #revs_acc{hedge_worker = undefined} ->
                hedge_timeout(Acc0, Timeout);
            #revs_acc{hedge_worker = Hedge} ->
                {stop, Acc1} = Fun(?DOC_A, Hedge, Acc0),
                {ok, Acc1}
        end
    end),
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, hedge]])),
    ?assertEqual(2, meck:num_calls(fabric_util, submit_jobs, ['_', open_doc, '_'])),
    ?assertEqual(3, meck:num_calls(fabric_util, recv, 5)),
    [Before, Hedging, After] = [
        receive
            {recv_timeout, T} -> T
        end
     || _ <- lists:seq(1, 3)
    ],
    ?assert(Before > 20 andalso Hedging =< 20 andalso After > 20).

% The votes announce a 5 MB body: the hedge waits 100 ms more for it
t_go_digest_hedge_timer_follows_size(_) ->
    mock_digest(),
    meck:expect(config, get_integer, fun
        ("fabric", "digest_read_hedge_ms", _) -> 20;
        ("fabric", "digest_read_hedge_ms_per_mb", _) -> 20;
        (Section, Key, Default) -> meck:passthrough([Section, Key, Default])
    end),
    Self = self(),
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, Timeout) ->
        case Acc0 of
            #revs_acc{state = r_not_met} ->
                [_Body, W2, W3] = Workers,
                {ok, Acc1} = Fun(?REV_A_SIZED(5000000), W2, Acc0),
                {stop, Acc2} = Fun(?REV_A_SIZED(5000000), W3, Acc1),
                {ok, Acc2};
            #revs_acc{hedge_worker = undefined} ->
                Self ! {hedge_timeout, Timeout},
                [Body] = Workers,
                {stop, Acc1} = Fun(?DOC_A, Body, Acc0),
                {ok, Acc1}
        end
    end),
    ?assertEqual(?DOC_A, go(<<"db">>, <<"one">>, [])),
    ?assertNot(meck:called(couch_stats, increment_counter, [[fabric, digest_read, hedge]])),
    receive
        {hedge_timeout, Timeout} -> ?assert(Timeout > 90 andalso Timeout =< 120)
    end.

% Past the request deadline, each copy still running is logged under its job,
% and the read counts one timeout, as go/4 does
t_go_digest_timeout_logs_each_job(_) ->
    mock_digest(),
    meck:expect(fabric_util, request_timeout, fun() -> 0 end),
    meck:expect(couch_log, error, fun(_, _) -> ok end),
    meck:expect(fabric_util, recv, fun([_Body, W2, _W3], _, Fun, Acc0, _) ->
        {ok, Acc1} = Fun(?REV_A, W2, Acc0),
        {timeout, Acc1}
    end),
    ?assertEqual({error, timeout}, go(<<"db">>, <<"one">>, [])),
    Logged = [Args || {_, {couch_log, error, [_, Args]}, _} <- meck:history(couch_log)],
    meck:delete(fabric_util, request_timeout, 0),
    meck:delete(couch_log, error, 2),
    Expected = [["get_doc_rev", 'n3@h', undefined], ["open_doc", 'n1@h', undefined]],
    ?assertEqual(Expected, lists:sort(Logged)),
    ?assertEqual(1, meck:num_calls(couch_stats, increment_counter, [[fabric, worker, timeouts]])).

t_go_atts_quorum(_) ->
    [S1, S2, S3] = mock_digest(),
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        Replies = [fabric_util:kv(?REV_A, 3)],
        {ok, #revs_acc{state = done, q_reply = ?REV_A, bodies = [?ATTS_A], replies = Replies}}
    end),
    ?assertEqual(?ATTS_A, go_atts(<<"db">>, <<"one">>, [])),
    ?assert(meck:called(fabric_util, submit_jobs, [[S1], get_doc_atts, [<<"one">>, []]])),
    ?assert(meck:called(fabric_util, submit_jobs, [[S2, S3], get_doc_rev, [<<"one">>, []]])),
    ?assertNot(meck:called(fabric_util, submit_jobs, ['_', open_doc, '_'])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, quorum]])),
    meck:expect(fabric_util, recv, fun(_, _, _, _, _) ->
        Vote = {ok, {{3, [<<"c">>]}, true}},
        Tombstone = {ok, #doc{id = <<"one">>, revs = {3, [<<"c">>]}, body = [], deleted = true}},
        {ok, #revs_acc{
            state = done, q_reply = Vote, bodies = [Tombstone], replies = [fabric_util:kv(Vote, 3)]
        }}
    end),
    ?assertEqual({not_found, deleted}, go_atts(<<"db">>, <<"one">>, [])).

% The quorum's doc has no body to write back: the copies are read whole again,
% the one behind included even when it answers last, and repaired as open_doc
% repairs them.
t_go_atts_repairs_from_whole_docs(_) ->
    [S1, S2, S3] = mock_digest(),
    meck:expect(fabric, update_docs, fun(_, _, _) -> {ok, []} end),
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, _) ->
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                {ok, #revs_acc{
                    state = done,
                    q_reply = ?REV_A,
                    bodies = [?ATTS_A],
                    replies = [fabric_util:kv(?REV_A, 2), fabric_util:kv(?REV_B, 1)],
                    votes = [{S1, ?REV_A}, {S2, ?REV_A}, {S3, ?REV_B}]
                }};
            _ ->
                behind_answers_last(Fun, Workers, Acc0)
        end
    end),
    ?assertEqual(?ATTS_A, go_atts(<<"db">>, <<"one">>, [])),
    meck:wait(fabric, update_docs, '_', 1000),
    ?assert(meck:called(fabric_util, submit_jobs, ['_', open_doc, [<<"one">>, [deleted, {r, 3}]]])),
    {ok, DocA} = ?DOC_A,
    Repaired = meck:capture(first, fabric, update_docs, '_', 2),
    ?assert(lists:member(DocA, Repaired)),
    ?assertEqual([], [D || #doc{body = []} = D <- Repaired]).

t_go_atts_fallback_reads_the_doc(_) ->
    mock_digest(),
    meck:expect(fabric_util, recv, fun(_, _, Fun, _, _) ->
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                {ok, #revs_acc{state = fallback}};
            _ ->
                {ok, #acc{state = r_met, replies = [fabric_util:kv(?DOC_A, 3)], q_reply = ?DOC_A}}
        end
    end),
    ?assertEqual(?DOC_A, go_atts(<<"db">>, <<"one">>, [])),
    ?assert(meck:called(fabric_util, submit_jobs, ['_', open_doc, [<<"one">>, [deleted]]])),
    ?assertEqual(2, meck:num_calls(fabric_util, recv, 5)),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, fallback]])).

t_go_atts_hedge_reads_the_atts(_) ->
    mock_digest(),
    meck:expect(fabric_util, recv, fun(Workers, _, Fun, Acc0, Timeout) ->
        case Acc0 of
            #revs_acc{state = r_not_met} ->
                quorum_of_two(Fun, Workers, Acc0);
            #revs_acc{hedge_worker = undefined} ->
                hedge_timeout(Acc0, Timeout);
            #revs_acc{hedge_worker = Hedge} ->
                {stop, Acc1} = Fun(?ATTS_A, Hedge, Acc0),
                {ok, Acc1}
        end
    end),
    ?assertEqual(?ATTS_A, go_atts(<<"db">>, <<"one">>, [])),
    ?assert(meck:called(couch_stats, increment_counter, [[fabric, digest_read, hedge]])),
    ?assertEqual(2, meck:num_calls(fabric_util, submit_jobs, ['_', get_doc_atts, '_'])),
    ?assertNot(meck:called(fabric_util, submit_jobs, ['_', open_doc, '_'])).

% Only the caller's identity, its quorum and its priority leave the nearest
% copy reading the attachments; anything else reads as open_doc/3 does.
t_go_atts_options(_) ->
    mock_digest(),
    meck:expect(fabric_util, recv, fun(_, _, Fun, _, _) ->
        case erlang:fun_info(Fun, name) of
            {name, handle_rev_message} ->
                Replies = [fabric_util:kv(?REV_A, 3)],
                {ok, #revs_acc{
                    state = done, q_reply = ?REV_A, bodies = [?DOC_A], replies = Replies
                }};
            _ ->
                {ok, #acc{state = r_met, replies = [fabric_util:kv(?DOC_A, 3)], q_reply = ?DOC_A}}
        end
    end),
    Allowed = [{user_ctx, #user_ctx{}}, {r, "2"}, {io_priority, {interactive, <<"db">>}}],
    go_atts(<<"db">>, <<"one">>, Allowed),
    ?assert(meck:called(fabric_util, submit_jobs, ['_', get_doc_atts, [<<"one">>, Allowed]])),
    ReadsTheDoc = fun(DbName, Options) ->
        meck:reset(fabric_util),
        go_atts(DbName, <<"one">>, Options),
        ?assertNot(meck:called(fabric_util, submit_jobs, ['_', get_doc_atts, '_'])),
        ?assert(meck:called(fabric_util, submit_jobs, ['_', open_doc, '_']))
    end,
    [
        ReadsTheDoc(<<"db">>, [O])
     || O <- [{atts_since, [{1, <<"a1">>}]}, conflicts, deleted, latest]
    ],
    ReadsTheDoc(<<"_users">>, []),
    meck:expect(config, get_boolean, fun(_, _, Default) -> Default end),
    ReadsTheDoc(<<"db">>, []).

-endif.
