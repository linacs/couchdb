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

-module(chttpd_db_doc_head_tests).

-include_lib("couch/include/couch_eunit.hrl").

-define(USER, "chttpd_db_doc_head_test_admin").
-define(PASS, "pass").
-define(AUTH, {basic_auth, {?USER, ?PASS}}).

doc_head_test_() ->
    {
        setup,
        fun setup/0,
        fun teardown/1,
        with([
            ?TDEF(t_repeated_r_resolves_like_get)
        ])
    }.

% GET keeps the last r of the query string, an invalid one falling back to the
% default quorum: the HEAD must ask the copies for the same quorum.
t_repeated_r_resolves_like_get({_, DbUrl}) ->
    lists:foreach(
        fun(Query) ->
            Url = DbUrl ++ "/doc?" ++ Query,
            meck:reset(fabric),
            {ok, HeadCode, _, _} = test_request:request(head, Url, [?AUTH]),
            {ok, GetCode, _, _} = test_request:get(Url, [?AUTH]),
            ?assertEqual({Query, GetCode}, {Query, HeadCode}),
            ?assertEqual({Query, called_r(open_doc)}, {Query, called_r(get_doc_rev)})
        end,
        ["r=1&r=3", "r=3&r=1", "r=x&r=1", "r=1&r=x"]
    ).

called_r(Function) ->
    [Options] = [Opts || {_, {fabric, F, [_, _, Opts]}, _} <- meck:history(fabric), F =:= Function],
    couch_util:get_value(r, Options).

setup() ->
    Ctx = test_util:start_couch([chttpd]),
    Hashed = couch_passwords:hash_admin_password(?PASS),
    ok = config:set("admins", ?USER, binary_to_list(Hashed), false),
    ok = config:set("chttpd", "doc_head_without_body", "true", false),
    Addr = config:get("chttpd", "bind_address", "127.0.0.1"),
    Port = mochiweb_socket_server:get(chttpd, port),
    DbUrl = lists:concat(["http://", Addr, ":", Port, "/", binary_to_list(?tempdb())]),
    {ok, 201, _, _} = test_request:put(DbUrl, [?AUTH], ""),
    {ok, 201, _, _} = test_request:put(
        DbUrl ++ "/doc", [?AUTH, {"Content-Type", "application/json"}], "{}"
    ),
    meck:new(fabric, [passthrough]),
    {Ctx, DbUrl}.

teardown({Ctx, DbUrl}) ->
    meck:unload(),
    {ok, 200, _, _} = test_request:delete(DbUrl, [?AUTH]),
    ok = config:delete("chttpd", "doc_head_without_body", false),
    ok = config:delete("admins", ?USER, false),
    test_util:stop_couch(Ctx).
