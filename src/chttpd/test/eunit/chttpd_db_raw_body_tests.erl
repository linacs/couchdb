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

-module(chttpd_db_raw_body_tests).

-include_lib("couch/include/couch_eunit.hrl").

-define(USER, "chttpd_db_raw_body_test_admin").
-define(PASS, "pass").
-define(AUTH, {basic_auth, {?USER, ?PASS}}).
-define(RAW, {"Accept", "application/x-couch-term"}).
-define(BODY,
    <<"{\"a\":1,\"list\":[true,null,\"\\u00e9\",1.5,-7,{\"n\":\"\"}],\"big\":12345678901234567890}">>
).

raw_body_test_() ->
    {
        setup,
        fun setup/0,
        fun teardown/1,
        with([
            ?TDEF(t_stored_body_when_asked),
            ?TDEF(t_json_unless_asked),
            ?TDEF(t_json_for_options_that_need_the_body),
            ?TDEF(t_not_modified),
            ?TDEF(t_json_varies_with_accept),
            ?TDEF(t_multipart_revalidates),
            ?TDEF(t_missing_doc),
            ?TDEF(t_json_without_digest_reads)
        ])
    }.

% A JSON part with _id and _rev, then the stored body, which decompresses to
% the term the JSON body decodes to.
t_stored_body_when_asked({_, DocUrl}) ->
    {ok, 200, JsonHeaders, Json} = test_request:get(DocUrl, [?AUTH]),
    {ok, 200, Headers, Multipart} = test_request:get(DocUrl, [?AUTH, ?RAW]),
    ?assertEqual("W/" ++ header("ETag", JsonHeaders), header("ETag", Headers)),
    ?assertEqual("Accept", header("Vary", Headers)),
    ?assertEqual("must-revalidate", header("Cache-Control", Headers)),
    [{JsonPartType, JsonPart}, {TermType, Term}] = parts(
        header("Content-Type", Headers), Multipart
    ),
    ?assertEqual("application/json", JsonPartType),
    {Props} = couch_util:json_decode(Json),
    Meta = [P || {K, _} = P <- Props, K =:= <<"_id">> orelse K =:= <<"_rev">>],
    ?assertEqual({Meta}, couch_util:json_decode(JsonPart)),
    ?assertEqual("application/x-couch-term; compression=snappy", TermType),
    {ok, TermBin} = snappy:decompress(Term),
    ?assertEqual({Props -- Meta}, binary_to_term(TermBin)).

t_json_unless_asked({_, DocUrl}) ->
    lists:foreach(
        fun(Accept) ->
            {ok, 200, Headers, _} = test_request:get(DocUrl, [?AUTH, {"Accept", Accept}]),
            ?assertEqual({Accept, "application/json"}, {Accept, header("Content-Type", Headers)})
        end,
        ["*/*", "application/json", "application/x-couch-term;q=0, application/json"]
    ).

t_json_for_options_that_need_the_body({_, DocUrl}) ->
    {ok, 200, _, Json} = test_request:get(DocUrl, [?AUTH]),
    {Props} = couch_util:json_decode(Json),
    Rev = binary_to_list(couch_util:get_value(<<"_rev">>, Props)),
    lists:foreach(
        fun(Query) ->
            {ok, 200, Headers, _} = test_request:get(DocUrl ++ "?" ++ Query, [?AUTH, ?RAW]),
            ?assertEqual({Query, "application/json"}, {Query, header("Content-Type", Headers)})
        end,
        ["rev=" ++ Rev, "conflicts=true", "revs=true", "attachments=true", "meta=true"]
    ),
    {ok, 200, Headers, _} = test_request:get(DocUrl ++ "?r=1", [?AUTH, ?RAW]),
    ?assertMatch("multipart/related;" ++ _, header("Content-Type", Headers)).

% If-None-Match compares weakly: the JSON answer's tag names the same revision.
t_not_modified({_, DocUrl}) ->
    {ok, 200, JsonHeaders, _} = test_request:get(DocUrl, [?AUTH]),
    {ok, 200, Headers, _} = test_request:get(DocUrl, [?AUTH, ?RAW]),
    lists:foreach(
        fun(Etag) ->
            {ok, 304, NotModified, _} = test_request:get(
                DocUrl, [?AUTH, ?RAW, {"If-None-Match", Etag}]
            ),
            ?assertEqual(
                {Etag, header("ETag", Headers), "Accept", "must-revalidate"},
                {
                    Etag,
                    header("ETag", NotModified),
                    header("Vary", NotModified),
                    header("Cache-Control", NotModified)
                }
            )
        end,
        [header("ETag", Headers), header("ETag", JsonHeaders)]
    ).

% The JSON a client gets for the same URL without asking for the stored body is
% the other variant: a cache keeps them apart by Accept, its 304 included. A
% read that cannot be sent stored does not vary. A 304 carries the caching
% headers of the 200 it stands for.
t_json_varies_with_accept({_, DocUrl}) ->
    {ok, 200, Headers, Json} = test_request:get(DocUrl, [?AUTH]),
    Etag = header("ETag", Headers),
    Varying = [{"cache-control", "must-revalidate"}, {"vary", "Accept"}],
    ?assertEqual(Varying, caching(Headers)),
    {ok, 304, NotModified, _} = test_request:get(DocUrl, [?AUTH, {"If-None-Match", Etag}]),
    ?assertEqual(Varying, caching(NotModified)),
    {Props} = couch_util:json_decode(Json),
    Rev = binary_to_list(couch_util:get_value(<<"_rev">>, Props)),
    lists:foreach(
        fun(Query) ->
            {ok, 200, Fixed, _} = test_request:get(DocUrl ++ Query, [?AUTH]),
            {ok, 304, FixedNotModified, _} = test_request:get(
                DocUrl ++ Query, [?AUTH, {"If-None-Match", Etag}]
            ),
            ?assertEqual(
                {Query, [{"cache-control", "must-revalidate"}]},
                {Query, caching(Fixed)}
            ),
            ?assertEqual({Query, caching(Fixed)}, {Query, caching(FixedNotModified)})
        end,
        ["?rev=" ++ Rev, "?conflicts=true"]
    ).

% A doc sent with its attachments as multipart/related asks to be revalidated
% like its JSON, and so does its 304.
t_multipart_revalidates({_, DocUrl}) ->
    AttUrl = DocUrl ++ "-atts",
    Doc =
        <<"{\"_attachments\":{\"a.txt\":{\"content_type\":\"text/plain\",\"data\":\"aGVsbG8=\"}}}">>,
    {ok, 201, _, _} = test_request:put(AttUrl, [?AUTH, {"Content-Type", "application/json"}], Doc),
    Url = AttUrl ++ "?attachments=true",
    Multipart = {"Accept", "multipart/related"},
    {ok, 200, Headers, _} = test_request:get(Url, [?AUTH, Multipart]),
    ?assertMatch("multipart/related;" ++ _, header("Content-Type", Headers)),
    ?assertEqual([{"cache-control", "must-revalidate"}], caching(Headers)),
    {ok, 304, NotModified, _} = test_request:get(
        Url, [?AUTH, Multipart, {"If-None-Match", header("ETag", Headers)}]
    ),
    ?assertEqual(caching(Headers), caching(NotModified)).

t_missing_doc({_, DocUrl}) ->
    ?assertMatch({ok, 404, _, _}, test_request:get(DocUrl ++ "-missing", [?AUTH, ?RAW])).

% Without digest reads, every copy decodes the body: there is nothing stored to
% pass on, and the doc goes as JSON.
t_json_without_digest_reads({_, DocUrl}) ->
    ok = config:set("fabric", "digest_reads", "false", false),
    try
        {ok, 200, Headers, _} = test_request:get(DocUrl, [?AUTH, ?RAW]),
        ?assertEqual("application/json", header("Content-Type", Headers)),
        ?assertEqual("Accept", header("Vary", Headers))
    after
        ok = config:set("fabric", "digest_reads", "true", false)
    end.

header(Name, Headers) ->
    Lower = string:lowercase(Name),
    [Value] = [V || {K, V} <- Headers, string:lowercase(K) =:= Lower],
    Value.

caching(Headers) ->
    lists:sort([
        {Key, V}
     || {K, V} <- Headers,
        Key <- [string:lowercase(K)],
        lists:member(Key, ["cache-control", "vary"])
    ]).

parts("multipart/related; boundary=\"" ++ Rest, Body) ->
    Boundary = list_to_binary(lists:droplast(Rest)),
    [<<>> | Parts] = binary:split(Body, <<"--", Boundary/binary>>, [global]),
    [<<"--">>] = lists:nthtail(length(Parts) - 1, Parts),
    [part(Part) || Part <- lists:droplast(Parts)].

part(<<"\r\nContent-Type: ", Rest/binary>>) ->
    [Type, Content] = binary:split(Rest, <<"\r\n\r\n">>),
    {binary_to_list(Type), binary:part(Content, 0, byte_size(Content) - 2)}.

setup() ->
    Ctx = test_util:start_couch([chttpd]),
    Hashed = couch_passwords:hash_admin_password(?PASS),
    ok = config:set("admins", ?USER, binary_to_list(Hashed), false),
    ok = config:set("fabric", "digest_reads", "true", false),
    Addr = config:get("chttpd", "bind_address", "127.0.0.1"),
    Port = mochiweb_socket_server:get(chttpd, port),
    DbUrl = lists:concat(["http://", Addr, ":", Port, "/", binary_to_list(?tempdb())]),
    {ok, 201, _, _} = test_request:put(DbUrl, [?AUTH], ""),
    DocUrl = DbUrl ++ "/doc",
    {ok, 201, _, _} = test_request:put(
        DocUrl, [?AUTH, {"Content-Type", "application/json"}], ?BODY
    ),
    {Ctx, DocUrl}.

teardown({Ctx, DocUrl}) ->
    [DbUrl, "doc"] = string:split(DocUrl, "/", trailing),
    {ok, 200, _, _} = test_request:delete(DbUrl, [?AUTH]),
    ok = config:delete("fabric", "digest_reads", false),
    ok = config:delete("admins", ?USER, false),
    test_util:stop_couch(Ctx).
