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

-module(chttpd_db_attachment_etag_tests).

-include_lib("couch/include/couch_eunit.hrl").
-include_lib("couch/include/couch_db.hrl").
-include_lib("mem3/include/mem3.hrl").

-define(USER, "chttpd_db_attachment_etag_test_admin").
-define(PASS, "pass").
-define(AUTH, {basic_auth, {?USER, ?PASS}}).

attachment_etag_test_() ->
    {
        setup,
        fun setup/0,
        fun teardown/1,
        with([
            ?TDEF(t_md5_less_attachment_etag_is_the_revision)
        ])
    }.

% Attachments of the oldest disk format have no md5: their ETag is the doc's
% revision, whether the attachment is read with the doc or alone.
t_md5_less_attachment_etag_is_the_revision({_, DbName, DbUrl}) ->
    strip_md5(DbName),
    lists:foreach(
        fun({DigestReads, Read}) ->
            ok = config:set("fabric", "digest_reads", DigestReads, false),
            meck:reset(fabric_rpc),
            Etag = rev_etag(DbUrl),
            {ok, 200, Headers, <<"hello">>} = test_request:get(DbUrl ++ "/doc/att.txt", [?AUTH]),
            ?assertEqual({DigestReads, Etag}, {DigestReads, header("etag", Headers)}),
            ?assert(meck:called(fabric_rpc, Read, '_')),
            ?assertMatch({ok, 304, _, _}, get_if_none_match(DbUrl, Etag)),
            update_doc_only(DbUrl),
            ?assertMatch({ok, 200, _, <<"hello">>}, get_if_none_match(DbUrl, Etag))
        end,
        [{"false", open_doc}, {"true", get_doc_atts}]
    ).

strip_md5(DbName) ->
    [#shard{name = ShardName}] = mem3:shards(DbName),
    {ok, Db} = couch_db:open_int(ShardName, [?ADMIN_CTX]),
    try
        {ok, #doc{atts = Atts} = Doc} = couch_db:open_doc(Db, <<"doc">>, []),
        {ok, _} = couch_db:update_doc(
            Db, Doc#doc{atts = [couch_att:store(md5, <<>>, A) || A <- Atts]}, []
        )
    after
        couch_db:close(Db)
    end,
    {ok, ReadDb} = couch_db:open_int(ShardName, [?ADMIN_CTX]),
    {ok, #doc{atts = [Att]}} = couch_db:open_doc(ReadDb, <<"doc">>, []),
    couch_db:close(ReadDb),
    ?assertEqual(<<>>, couch_att:fetch(md5, Att)).

rev_etag(DbUrl) ->
    {ok, 200, _, Body} = test_request:get(DbUrl ++ "/doc", [?AUTH]),
    {Props} = jiffy:decode(Body),
    "\"" ++ binary_to_list(couch_util:get_value(<<"_rev">>, Props)) ++ "\"".

update_doc_only(DbUrl) ->
    {ok, 200, _, Body} = test_request:get(DbUrl ++ "/doc", [?AUTH]),
    {Props} = jiffy:decode(Body),
    NewBody = jiffy:encode(
        {[{<<"n">>, rand:uniform(1 bsl 30)} | lists:keydelete(<<"n">>, 1, Props)]}
    ),
    {ok, 201, _, _} = test_request:put(
        DbUrl ++ "/doc", [?AUTH, {"Content-Type", "application/json"}], NewBody
    ).

get_if_none_match(DbUrl, Etag) ->
    test_request:get(DbUrl ++ "/doc/att.txt", [?AUTH, {"If-None-Match", Etag}]).

header(Name, Headers) ->
    proplists:get_value(Name, [{string:lowercase(K), V} || {K, V} <- Headers]).

setup() ->
    Ctx = test_util:start_couch([chttpd]),
    Hashed = couch_passwords:hash_admin_password(?PASS),
    ok = config:set("admins", ?USER, binary_to_list(Hashed), false),
    Addr = config:get("chttpd", "bind_address", "127.0.0.1"),
    Port = mochiweb_socket_server:get(chttpd, port),
    DbName = ?tempdb(),
    DbUrl = lists:concat(["http://", Addr, ":", Port, "/", binary_to_list(DbName)]),
    {ok, 201, _, _} = test_request:put(DbUrl ++ "?q=1&n=1", [?AUTH], ""),
    {ok, 201, _, _} = test_request:put(
        DbUrl ++ "/doc", [?AUTH, {"Content-Type", "application/json"}], "{\"n\": 0}"
    ),
    {ok, 200, _, Body} = test_request:get(DbUrl ++ "/doc", [?AUTH]),
    {Props} = jiffy:decode(Body),
    Rev = binary_to_list(couch_util:get_value(<<"_rev">>, Props)),
    {ok, 201, _, _} = test_request:put(
        DbUrl ++ "/doc/att.txt?rev=" ++ Rev, [?AUTH, {"Content-Type", "text/plain"}], "hello"
    ),
    meck:new(fabric_rpc, [passthrough]),
    {Ctx, DbName, DbUrl}.

teardown({Ctx, _DbName, DbUrl}) ->
    meck:unload(),
    {ok, 200, _, _} = test_request:delete(DbUrl, [?AUTH]),
    ok = config:delete("fabric", "digest_reads", false),
    ok = config:delete("admins", ?USER, false),
    test_util:stop_couch(Ctx).
