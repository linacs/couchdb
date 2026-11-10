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

-module(chttpd_http_1_0_keep_alive_tests).

-include_lib("couch/include/couch_eunit.hrl").

-define(USER, "chttpd_http_1_0_keep_alive_test_admin").
-define(PASS, "pass").
-define(AUTH, {basic_auth, {?USER, ?PASS}}).

http_1_0_keep_alive_test_() ->
    {
        setup,
        fun setup/0,
        fun teardown/1,
        with([
            ?TDEF(t_keep_alive_is_announced),
            ?TDEF(t_close_is_announced)
        ])
    }.

% An HTTP/1.0 client keeps its connection only when the response says
% Connection: Keep-Alive. Without it, the client waits for a close the server
% never makes.
t_keep_alive_is_announced({_, Server, DbPath}) ->
    Requests = [
        {"GET", "/doc", [], 200},
        {"GET", "/doc/att.txt", [], 200},
        {"HEAD", "/doc/att.txt", [], 200},
        {"GET", "/doc/att.txt", [{"Range", "bytes=0-1"}], 206},
        {"HEAD", "/doc/att.txt", [{"Range", "bytes=0-0,2-2"}], 206},
        {"GET", "/doc?attachments=true", [{"Accept", "multipart/related"}], 200}
    ],
    ?assertEqual(
        [{Request, {Code, <<"Keep-Alive">>}} || {_, _, _, Code} = Request <- Requests],
        [
            {Request, http_1_0(Server, Method, DbPath ++ Path, [{"Connection", "Keep-Alive"} | Hs])}
         || {Method, Path, Hs, _} = Request <- Requests
        ]
    ).

% The connection closes when the request does not ask to keep it, or when
% only the close can end the body.
t_close_is_announced({_, Server, DbPath}) ->
    Requests = [
        {"GET", "/doc/att.txt", [], 200},
        {"GET", "/doc/att.txt", [{"Connection", "Keep-Alive"}, {"Range", "bytes=0-0,2-2"}], 206}
    ],
    ?assertEqual(
        [{Request, {Code, <<"close">>}} || {_, _, _, Code} = Request <- Requests],
        [
            {Request, http_1_0(Server, Method, DbPath ++ Path, Hs)}
         || {Method, Path, Hs, _} = Request <- Requests
        ]
    ).

http_1_0({Addr, Port}, Method, Path, Headers) ->
    {ok, Socket} = gen_tcp:connect(Addr, Port, [binary, {packet, http_bin}, {active, false}]),
    Auth = {"Authorization", ["Basic ", base64:encode(?USER ++ ":" ++ ?PASS)]},
    ok = gen_tcp:send(Socket, [
        [Method, " ", Path, " HTTP/1.0\r\n"],
        [[Name, ": ", Value, "\r\n"] || {Name, Value} <- [Auth | Headers]],
        "\r\n"
    ]),
    {ok, {http_response, _, Code, _}} = gen_tcp:recv(Socket, 0, 5000),
    Connection = connection(Socket, undefined),
    ok = gen_tcp:close(Socket),
    {Code, Connection}.

connection(Socket, Value) ->
    case gen_tcp:recv(Socket, 0, 5000) of
        {ok, {http_header, _, 'Connection', _, NewValue}} -> connection(Socket, NewValue);
        {ok, {http_header, _, _, _, _}} -> connection(Socket, Value);
        {ok, http_eoh} -> Value
    end.

setup() ->
    Ctx = test_util:start_couch([chttpd]),
    Hashed = couch_passwords:hash_admin_password(?PASS),
    ok = config:set("admins", ?USER, binary_to_list(Hashed), false),
    Addr = config:get("chttpd", "bind_address", "127.0.0.1"),
    Port = mochiweb_socket_server:get(chttpd, port),
    DbPath = "/" ++ binary_to_list(?tempdb()),
    DbUrl = lists:concat(["http://", Addr, ":", Port, DbPath]),
    {ok, 201, _, _} = test_request:put(DbUrl, [?AUTH], ""),
    {ok, 201, _, _} = test_request:put(
        DbUrl ++ "/doc/att.txt", [?AUTH, {"Content-Type", "application/octet-stream"}], "hello"
    ),
    {Ctx, {Addr, Port}, DbPath}.

teardown({Ctx, {Addr, Port}, DbPath}) ->
    DbUrl = lists:concat(["http://", Addr, ":", Port, DbPath]),
    {ok, 200, _, _} = test_request:delete(DbUrl, [?AUTH]),
    ok = config:delete("admins", ?USER, false),
    test_util:stop_couch(Ctx).
