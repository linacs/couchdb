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
                ?TDEF_FE(t_local_doc_needs_body),
                ?TDEF_FE(t_epi_after_doc_read_needs_body)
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
    ?assertEqual({ok, {Revs, false}}, get_doc_rev(DbName)).

% Lowering the limit stems what open_doc returns before the tree itself is
% stemmed, at the next write or compaction.
t_stems_like_open_doc(DbName) ->
    add_revisions(DbName, 10),
    ok = with_db(DbName, fun(Db) -> couch_db:set_revs_limit(Db, 4) end),
    {ok, #doc{revs = {10, RevIds} = Revs}} = open_doc(DbName, []),
    ?assertEqual(4, length(RevIds)),
    ?assertEqual({ok, {Revs, false}}, get_doc_rev(DbName)).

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
    ?assertEqual({ok, {Revs, false}}, get_doc_rev(DbName)).

t_deleted(DbName) ->
    add_revisions(DbName, 2),
    {ok, #doc{revs = {Pos, [Rev | _]}}} = open_doc(DbName, []),
    update(DbName, #doc{id = ?DOC_ID, revs = {Pos, [Rev]}, deleted = true}),
    {ok, #doc{revs = Revs, deleted = true}} = open_doc(DbName, [deleted]),
    ?assertEqual({ok, {Revs, true}}, get_doc_rev(DbName)).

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
    ?assertEqual({ok, {Revs, false}}, get_doc_rev(DbName)).

t_never_reads_the_body(DbName) ->
    add_revisions(DbName, 2),
    meck:new(couch_db_engine, [passthrough]),
    ?assertMatch({ok, {{2, _}, false}}, get_doc_rev(DbName)),
    ?assertNot(meck:called(couch_db_engine, read_doc_body, '_')),
    ?assertNot(meck:called(couch_db_engine, read_doc_bodies, '_')),
    {ok, _} = open_doc(DbName, []),
    ?assert(meck:called(couch_db_engine, read_doc_bodies, '_')).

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
    ?assertEqual(
        {error, needs_body},
        with_db(DbName, fun(Db) -> couch_db:get_doc_rev(Db, <<"org.couchdb.user:alice">>) end)
    ).

get_doc_rev(DbName) ->
    with_db(DbName, fun(Db) -> couch_db:get_doc_rev(Db, ?DOC_ID) end).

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
