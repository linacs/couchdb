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

-module(couch_db_stored_body_tests).

-include_lib("couch/include/couch_eunit.hrl").
-include_lib("couch/include/couch_db.hrl").

-define(BODY,
    {[
        {<<"a">>, 1},
        {<<"list">>, [true, null, <<"é"/utf8>>, 1.5, -7, {[{<<"n">>, <<>>}]}]},
        {<<"big">>, 12345678901234567890}
    ]}
).
-define(BOGUS_REVID, <<"0123456789abcdef">>).

setup() ->
    DbName = ?tempdb(),
    {ok, Db} = couch_db:create(DbName, [?ADMIN_CTX]),
    couch_db:close(Db),
    DbName.

teardown(DbName) ->
    meck:unload(),
    ok = couch_server:delete(DbName, [?ADMIN_CTX]).

stored_body_test_() ->
    {
        "Bodies a coordinator sent compressed as they will be stored",
        {
            setup,
            fun test_util:start_couch/0,
            fun test_util:stop_couch/1,
            {
                foreach,
                fun setup/0,
                fun teardown/1,
                [
                    ?TDEF_FE(t_stored_revid_is_new_revid),
                    ?TDEF_FE(t_stored_revid_without_digests),
                    ?TDEF_FE(t_stored_body_written),
                    ?TDEF_FE(t_read_paths_agree),
                    ?TDEF_FE(t_precomputed_revid_used),
                    ?TDEF_FE(t_precomputed_revid_of_other_key_ignored),
                    ?TDEF_FE(t_changed_body_not_kept)
                ]
            }
        }
    }.

t_stored_revid_is_new_revid(_DbName) ->
    Att = att(<<"a.txt">>, crypto:hash(md5, <<"x">>)),
    Docs = [
        #doc{id = <<"d">>, body = ?BODY},
        #doc{id = <<"d">>, revs = {3, [<<"r3">>, <<"r2">>]}, body = ?BODY},
        #doc{id = <<"d">>, revs = {1, [<<"r1">>]}, deleted = true, body = {[]}},
        #doc{id = <<"d">>, body = ?BODY, atts = [Att, att(<<"b.txt">>, crypto:hash(md5, <<"y">>))]}
    ],
    lists:foreach(
        fun(#doc{body = Body} = Doc) ->
            {_Key, RevId} = couch_db:stored_revid(Doc, ?term_to_bin(Body)),
            ?assertEqual(couch_db:new_revid(Doc), RevId)
        end,
        Docs
    ).

% An attachment without an md5 makes new_revid/1 draw a random revision
t_stored_revid_without_digests(_DbName) ->
    Doc = #doc{id = <<"d">>, body = ?BODY, atts = [att(<<"a.txt">>, <<>>)]},
    ?assertEqual(undefined, couch_db:stored_revid(Doc, ?term_to_bin(?BODY))).

t_stored_body_written(DbName) ->
    Db = open_db(DbName),
    Stored = couch_compress:compress(?BODY, couch_compress:get_compression_method()),
    {ok, Rev} = couch_db:update_doc(Db, #doc{id = <<"term">>, body = ?BODY}, []),
    ?assertEqual({ok, Rev}, couch_db:update_doc(Db, #doc{id = <<"stored">>, body = Stored}, [])),
    Db2 = reopen(Db),
    ?assertMatch({ok, #doc{body = Stored}}, couch_db:get_doc_raw(Db2, <<"stored">>)),
    ?assertMatch({ok, #doc{body = ?BODY}}, couch_db:open_doc(Db2, <<"stored">>, [ejson_body])),
    ?assertEqual(external_size(Db2, <<"term">>), external_size(Db2, <<"stored">>)).

% A whole read, one of the attachments and one of the stored body give the same
% document, down to the bytes of its attachment.
t_read_paths_agree(DbName) ->
    Db0 = open_db(DbName),
    New = couch_att:new([{name, <<"a.txt">>}, {type, <<"text/plain">>}, {data, <<"xkcd">>}]),
    {ok, _} = couch_db:update_doc(Db0, #doc{id = <<"att">>, body = ?BODY, atts = [New]}, []),
    Db = reopen(Db0),
    {ok, #doc{body = Body, atts = [Att]} = Full} = couch_db:open_doc(Db, <<"att">>, [ejson_body]),
    ?assertEqual(?BODY, Body),
    ?assertEqual(<<"a.txt">>, couch_att:fetch(name, Att)),

    {ok, #doc{atts = [AttOnly]} = AttDoc} = couch_db:get_doc_atts(Db, <<"att">>),
    ?assertEqual(Full#doc{body = []}, AttDoc),
    {ok, #doc{body = RawBody, atts = [RawAtt]} = RawDoc} = couch_db:get_doc_raw(Db, <<"att">>),
    ?assert(is_binary(RawBody)),
    ?assertEqual(Full, RawDoc#doc{body = couch_compress:decompress(RawBody)}),
    ReadAtt = fun(A) ->
        iolist_to_binary(couch_att:foldl_decode(A, fun(B, Acc) -> [Acc, B] end, []))
    end,
    ?assertEqual(
        [<<"xkcd">>, <<"xkcd">>, <<"xkcd">>], lists:map(ReadAtt, [Att, AttOnly, RawAtt])
    ).

% A copy writes the revision and the JSON size the coordinator computed, as
% long as it would compute the revision from the same history and attachments.
t_precomputed_revid_used(DbName) ->
    Db = open_db(DbName),
    Doc = precomputed(#doc{id = <<"pre">>, body = ?BODY}, #doc{body = ?BODY}),
    ?assertEqual({ok, {1, ?BOGUS_REVID}}, couch_db:update_doc(Db, Doc, [])),
    ?assertEqual(4242, external_size(reopen(Db), <<"pre">>)).

t_precomputed_revid_of_other_key_ignored(DbName) ->
    Db = open_db(DbName),
    Doc = precomputed(#doc{id = <<"pre">>, body = ?BODY}, #doc{body = ?BODY, deleted = true}),
    Expected = couch_db:new_revid(#doc{id = <<"pre">>, body = ?BODY}),
    ?assertEqual({ok, {1, Expected}}, couch_db:update_doc(Db, Doc, [])).

% A plugin changing the body on the copy: the received body, revision and size
% are dropped, the changed body is the one written.
t_changed_body_not_kept(DbName) ->
    Changed = {[{<<"changed">>, true}]},
    meck:new(couch_db_plugin, [passthrough]),
    meck:expect(couch_db_plugin, before_doc_update, fun(_Db, Doc, _Type) ->
        Doc#doc{body = Changed}
    end),
    Db = open_db(DbName),
    Doc = precomputed(#doc{id = <<"pre">>, body = ?BODY}, #doc{body = ?BODY}),
    Expected = couch_db:new_revid(#doc{id = <<"pre">>, body = Changed}),
    ?assertEqual({ok, {1, Expected}}, couch_db:update_doc(Db, Doc, [])),
    Db2 = reopen(Db),
    ?assertMatch({ok, #doc{body = Changed}}, couch_db:open_doc(Db2, <<"pre">>, [ejson_body])),
    ?assertEqual(couch_ejson_size:encoded_size(Changed), external_size(Db2, <<"pre">>)).

% The doc as the coordinator sends it with stored_body_precompute, its revision
% faked to tell it from one the copy computed, computed for KeyDoc.
precomputed(#doc{body = Body} = Doc, KeyDoc) ->
    Bin = ?term_to_bin(Body),
    {Key, _RevId} = couch_db:stored_revid(KeyDoc, Bin),
    Info = #{revid => {Key, ?BOGUS_REVID}, ejson_size => 4242},
    Doc#doc{
        body = couch_compress:compress_bin(Bin, couch_compress:get_compression_method()),
        meta = [{stored_body_info, Info}]
    }.

att(Name, Md5) ->
    couch_att:new([{name, Name}, {type, <<"text/plain">>}, {md5, Md5}, {data, stub}]).

external_size(Db, Id) ->
    #full_doc_info{sizes = #size_info{external = Size}} = couch_db:get_full_doc_info(Db, Id),
    Size.

open_db(DbName) ->
    {ok, Db} = couch_db:open_int(DbName, [?ADMIN_CTX]),
    Db.

reopen(Db) ->
    {ok, Db2} = couch_db:reopen(Db),
    Db2.
