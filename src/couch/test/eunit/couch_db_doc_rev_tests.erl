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

-module(couch_db_doc_rev_tests).

-include_lib("couch/include/couch_eunit.hrl").
-include_lib("couch/include/couch_db.hrl").

-define(DOC_ID, <<"doc">>).

setup() ->
    setup_named(?tempdb()).

teardown(DbName) ->
    meck:unload(),
    ok = couch_server:delete(DbName, [?ADMIN_CTX]).

get_doc_rev_test_() ->
    {
        setup,
        fun test_util:start_couch/0,
        fun test_util:stop_couch/1,
        {
            foreach,
            fun setup/0,
            fun teardown/1,
            [
                ?TDEF_FE(t_matches_open_doc),
                ?TDEF_FE(t_stems_like_open_doc),
                ?TDEF_FE(t_no_body_pointer_keeps_full_path),
                ?TDEF_FE(t_deleted),
                ?TDEF_FE(t_missing),
                ?TDEF_FE(t_conflicts_pick_open_doc_winner),
                ?TDEF_FE(t_never_reads_the_body),
                ?TDEF_FE(t_announces_body_size),
                ?TDEF_FE(t_local_doc_needs_body),
                ?TDEF_FE(t_epi_after_doc_read_needs_body)
            ]
        }
    }.

get_doc_atts_test_() ->
    {
        setup,
        fun test_util:start_couch/0,
        fun test_util:stop_couch/1,
        {
            foreach,
            fun setup/0,
            fun teardown/1,
            [
                ?TDEF_FE(t_atts_match_open_doc),
                ?TDEF_FE(t_atts_without_attachments),
                ?TDEF_FE(t_atts_stem_like_open_doc),
                ?TDEF_FE(t_atts_no_body_pointer_keeps_full_path),
                ?TDEF_FE(t_atts_deleted),
                ?TDEF_FE(t_atts_missing),
                ?TDEF_FE(t_atts_never_decode_the_body),
                ?TDEF_FE(t_atts_count_as_reads),
                ?TDEF_FE(t_atts_local_doc_needs_body),
                ?TDEF_FE(t_atts_epi_after_doc_read_needs_body)
            ]
        }
    }.

users_db_test_() ->
    {
        setup,
        fun test_util:start_couch/0,
        fun test_util:stop_couch/1,
        {
            foreach,
            fun() -> setup_named(<<(?tempdb())/binary, "/_users">>) end,
            fun teardown/1,
            [?TDEF_FE(t_hooked_db_needs_body)]
        }
    }.

setup_named(DbName) ->
    {ok, Db} = couch_db:create(DbName, [?ADMIN_CTX]),
    couch_db:close(Db),
    DbName.

t_matches_open_doc(DbName) ->
    add_revisions(DbName, 3),
    {ok, #doc{revs = Revs}} = open_doc(DbName, []),
    ?assertMatch({3, [_, _, _]}, Revs),
    ?assertMatch({ok, {Revs, false, _}}, get_doc_rev(DbName)).

% Lowering the limit stems what open_doc returns before the tree itself is
% stemmed, at the next write or compaction.
t_stems_like_open_doc(DbName) ->
    add_revisions(DbName, 10),
    ok = with_db(DbName, fun(Db) -> couch_db:set_revs_limit(Db, 4) end),
    {ok, #doc{revs = {10, RevIds} = Revs}} = open_doc(DbName, []),
    ?assertEqual(4, length(RevIds)),
    ?assertMatch({ok, {Revs, false, _}}, get_doc_rev(DbName)).

% make_doc/5 stems only the revisions of a body it reads
t_no_body_pointer_keeps_full_path(DbName) ->
    add_revisions(DbName, 10),
    ok = with_db(DbName, fun(Db) -> couch_db:set_revs_limit(Db, 4) end),
    meck:new(couch_db_engine, [passthrough]),
    meck:expect(couch_db_engine, open_docs, fun(Db, Ids) ->
        [without_body_pointers(Info) || Info <- meck:passthrough([Db, Ids])]
    end),
    {ok, #doc{revs = {10, RevIds} = Revs}} = open_doc(DbName, []),
    ?assertEqual(10, length(RevIds)),
    ?assertMatch({ok, {Revs, false, _}}, get_doc_rev(DbName)).

t_deleted(DbName) ->
    add_revisions(DbName, 2),
    {ok, #doc{revs = {Pos, [Rev | _]}}} = open_doc(DbName, []),
    update(DbName, #doc{id = ?DOC_ID, revs = {Pos, [Rev]}, deleted = true}),
    {ok, #doc{revs = Revs, deleted = true}} = open_doc(DbName, [deleted]),
    ?assertMatch({ok, {Revs, true, _}}, get_doc_rev(DbName)).

t_missing(DbName) ->
    ?assertEqual({not_found, missing}, get_doc_rev(DbName)).

% A longer deleted branch loses to a live one
t_conflicts_pick_open_doc_winner(DbName) ->
    [A1, A2, B1] = [crypto:strong_rand_bytes(16) || _ <- lists:seq(1, 3)],
    Body = {[{<<"v">>, 1}]},
    {ok, _} = with_db(DbName, fun(Db) ->
        couch_db:update_docs(
            Db,
            [
                #doc{id = ?DOC_ID, revs = {2, [A2, A1]}, body = Body, deleted = true},
                #doc{id = ?DOC_ID, revs = {1, [B1]}, body = Body}
            ],
            [],
            ?REPLICATED_CHANGES
        )
    end),
    {ok, #doc{revs = Revs}} = open_doc(DbName, []),
    ?assertEqual({1, [B1]}, Revs),
    ?assertMatch({ok, {Revs, false, _}}, get_doc_rev(DbName)).

t_never_reads_the_body(DbName) ->
    add_revisions(DbName, 2),
    meck:new(couch_db_engine, [passthrough]),
    ?assertMatch({ok, {{2, _}, false, _}}, get_doc_rev(DbName)),
    ?assertNot(meck:called(couch_db_engine, read_doc_body, '_')),
    ?assertNot(meck:called(couch_db_engine, read_doc_bodies, '_')),
    {ok, _} = open_doc(DbName, []),
    ?assert(meck:called(couch_db_engine, read_doc_bodies, '_')).

% The JSON size of the winning revision's body, which the write measured
t_announces_body_size(DbName) ->
    add_revisions(DbName, 1),
    {ok, #doc{revs = {Pos, [Rev | _]}}} = open_doc(DbName, []),
    Body = {[{<<"big">>, binary:copy(<<"x">>, 10000)}]},
    update(DbName, #doc{id = ?DOC_ID, revs = {Pos, [Rev]}, body = Body}),
    {ok, {_, false, Size}} = get_doc_rev(DbName),
    ?assertEqual(couch_ejson_size:encoded_size(Body), Size),
    ?assert(Size > 10000).

t_local_doc_needs_body(DbName) ->
    Id = <<"_local/doc">>,
    update(DbName, #doc{id = Id, body = {[]}}),
    ?assertEqual({error, needs_body}, with_db(DbName, fun(Db) -> couch_db:get_doc_rev(Db, Id) end)).

t_epi_after_doc_read_needs_body(DbName) ->
    add_revisions(DbName, 1),
    meck:new(couch_epi, [passthrough]),
    meck:expect(couch_epi, is_configured, fun
        (_, after_doc_read, 2) -> true;
        (H, F, A) -> meck:passthrough([H, F, A])
    end),
    ?assertEqual({error, needs_body}, get_doc_rev(DbName)).

% _users hides other users' docs from non-admins, _replicator rewrites the
% revision: both have their answer only once the body is read.
t_hooked_db_needs_body(DbName) ->
    update(DbName, #doc{
        id = <<"org.couchdb.user:alice">>,
        body = {[{<<"name">>, <<"alice">>}, {<<"type">>, <<"user">>}, {<<"roles">>, []}]}
    }),
    lists:foreach(
        fun(Read) ->
            ?assertEqual(
                {error, needs_body},
                with_db(DbName, fun(Db) -> couch_db:Read(Db, <<"org.couchdb.user:alice">>) end)
            )
        end,
        [get_doc_rev, get_doc_atts]
    ).

t_atts_match_open_doc(DbName) ->
    add_revisions(DbName, 2),
    {ok, #doc{revs = {Pos, [Rev | _]}}} = open_doc(DbName, []),
    update(DbName, #doc{
        id = ?DOC_ID,
        revs = {Pos, [Rev]},
        body = {[{<<"big">>, binary:copy(<<"x">>, 10000)}]},
        atts = [
            couch_att:new([
                {name, <<"a.txt">>}, {type, <<"text/plain">>}, {data, binary:copy(<<"a">>, 5000)}
            ]),
            couch_att:new([
                {name, <<"b.bin">>}, {type, <<"app/binary">>}, {data, crypto:strong_rand_bytes(300)}
            ])
        ]
    }),
    {ok, #doc{atts = OpenAtts} = Open} = open_doc(DbName, []),
    ?assertMatch([_, _], OpenAtts),
    ?assertMatch([gzip, identity], [couch_att:fetch(encoding, A) || A <- OpenAtts]),
    ?assertEqual({ok, without_body(Open)}, get_doc_atts(DbName)).

t_atts_without_attachments(DbName) ->
    add_revisions(DbName, 1),
    {ok, #doc{atts = []} = Open} = open_doc(DbName, []),
    ?assertEqual({ok, without_body(Open)}, get_doc_atts(DbName)).

t_atts_stem_like_open_doc(DbName) ->
    add_revisions(DbName, 10),
    ok = with_db(DbName, fun(Db) -> couch_db:set_revs_limit(Db, 4) end),
    {ok, #doc{revs = {10, RevIds}} = Open} = open_doc(DbName, []),
    ?assertEqual(4, length(RevIds)),
    ?assertEqual({ok, without_body(Open)}, get_doc_atts(DbName)).

% make_doc/5 gives a revision without a body pointer no attachments and the
% revisions it has, unstemmed
t_atts_no_body_pointer_keeps_full_path(DbName) ->
    add_revisions(DbName, 10),
    ok = with_db(DbName, fun(Db) -> couch_db:set_revs_limit(Db, 4) end),
    meck:new(couch_db_engine, [passthrough]),
    meck:expect(couch_db_engine, open_docs, fun(Db, Ids) ->
        [without_body_pointers(Info) || Info <- meck:passthrough([Db, Ids])]
    end),
    {ok, #doc{revs = {10, RevIds}, body = [], atts = []} = Open} = open_doc(DbName, []),
    ?assertEqual(10, length(RevIds)),
    ?assertEqual({ok, Open}, get_doc_atts(DbName)).

t_atts_deleted(DbName) ->
    add_revisions(DbName, 2),
    {ok, #doc{revs = {Pos, [Rev | _]}}} = open_doc(DbName, []),
    update(DbName, #doc{id = ?DOC_ID, revs = {Pos, [Rev]}, deleted = true}),
    {ok, #doc{deleted = true} = Open} = open_doc(DbName, [deleted]),
    ?assertEqual({ok, without_body(Open)}, get_doc_atts(DbName)).

t_atts_missing(DbName) ->
    ?assertEqual({not_found, missing}, get_doc_atts(DbName)).

% Reading the doc decompresses its attachments and its body, reading its
% attachments only them
t_atts_never_decode_the_body(DbName) ->
    update(DbName, #doc{
        id = ?DOC_ID,
        body = {[{<<"n">>, 1}]},
        atts = [couch_att:new([{name, <<"a.txt">>}, {type, <<"text/plain">>}, {data, <<"a">>}])]
    }),
    meck:new(couch_compress, [passthrough]),
    {ok, _} = get_doc_atts(DbName),
    Atts = meck:num_calls(couch_compress, decompress, '_'),
    meck:reset(couch_compress),
    {ok, _} = open_doc(DbName, []),
    ?assertEqual(Atts + 1, meck:num_calls(couch_compress, decompress, '_')).

% A read open_doc/3 would have counted
t_atts_count_as_reads(DbName) ->
    add_revisions(DbName, 1),
    meck:new(couch_stats, [passthrough]),
    {ok, _} = get_doc_atts(DbName),
    {not_found, missing} = with_db(DbName, fun(Db) -> couch_db:get_doc_atts(Db, <<"nodoc">>) end),
    ?assertEqual(2, meck:num_calls(couch_stats, increment_counter, [[couchdb, database_reads], 1])).

t_atts_local_doc_needs_body(DbName) ->
    Id = <<"_local/doc">>,
    update(DbName, #doc{id = Id, body = {[]}}),
    ?assertEqual(
        {error, needs_body}, with_db(DbName, fun(Db) -> couch_db:get_doc_atts(Db, Id) end)
    ).

t_atts_epi_after_doc_read_needs_body(DbName) ->
    add_revisions(DbName, 1),
    meck:new(couch_epi, [passthrough]),
    meck:expect(couch_epi, is_configured, fun
        (_, after_doc_read, 2) -> true;
        (H, F, A) -> meck:passthrough([H, F, A])
    end),
    meck:new(couch_stats, [passthrough]),
    ?assertEqual({error, needs_body}, get_doc_atts(DbName)),
    ?assertNot(meck:called(couch_stats, increment_counter, [[couchdb, database_reads], '_'])).

get_doc_rev(DbName) ->
    with_db(DbName, fun(Db) -> couch_db:get_doc_rev(Db, ?DOC_ID) end).

get_doc_atts(DbName) ->
    with_db(DbName, fun(Db) -> couch_db:get_doc_atts(Db, ?DOC_ID) end).

without_body(Doc) ->
    Doc#doc{body = []}.

open_doc(DbName, Options) ->
    with_db(DbName, fun(Db) -> couch_db:open_doc(Db, ?DOC_ID, Options) end).

update(DbName, Doc) ->
    {ok, _} = with_db(DbName, fun(Db) -> couch_db:update_doc(Db, Doc, []) end).

add_revisions(DbName, N) ->
    lists:foldl(
        fun(I, Revs) ->
            Doc = #doc{id = ?DOC_ID, revs = Revs, body = {[{<<"n">>, I}]}},
            {ok, {Pos, Rev}} = update(DbName, Doc),
            {Pos, [Rev]}
        end,
        {0, []},
        lists:seq(1, N)
    ).

without_body_pointers(#full_doc_info{rev_tree = Tree} = Info) ->
    Info#full_doc_info{
        rev_tree = couch_key_tree:map(
            fun
                (_Rev, #leaf{} = Leaf) -> Leaf#leaf{ptr = nil};
                (_Rev, Value) -> Value
            end,
            Tree
        )
    };
without_body_pointers(NotFound) ->
    NotFound.

with_db(DbName, Fun) ->
    {ok, Db} = couch_db:open_int(DbName, [?ADMIN_CTX]),
    try
        Fun(Db)
    after
        couch_db:close(Db)
    end.
