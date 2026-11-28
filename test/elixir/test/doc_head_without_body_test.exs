defmodule DocHeadWithoutBodyTest do
  use CouchTestCase

  @moduletag :etags

  @option {"chttpd", "doc_head_without_body", "true"}

  # Headers whose value differs from one response to the next
  @varying ["date", "x-couch-request-id", "x-couchdb-body-time"]

  @tag :with_db
  @tag config: [@option]
  test "HEAD answers with the headers of GET but Content-Length, body unread", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{value: String.duplicate("x", 20_000)})

    get = Couch.get("/#{db_name}/doc")
    {head, quorum} = counting(:quorum, fn -> Couch.head("/#{db_name}/doc") end)

    assert head.status_code == 200
    assert quorum == 1
    assert headers(head) == Map.delete(headers(get), "content-length")
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD answers 304 to the ETag of the current revision only", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})
    etag = ~s("#{rev}")

    resp = Couch.head("/#{db_name}/doc", headers: ["if-none-match": etag])
    assert resp.status_code == 304
    assert resp.headers.hdrs["etag"] == etag
    assert resp.headers.hdrs["cache-control"] == "must-revalidate"
    get = Couch.get("/#{db_name}/doc", headers: ["if-none-match": etag])
    assert headers(resp) == headers(get)

    Couch.put("/#{db_name}/doc", body: %{_rev: rev}, query: %{w: 3})
    resp = Couch.head("/#{db_name}/doc", headers: ["if-none-match": etag])
    assert resp.status_code == 200
    assert resp.headers.hdrs["etag"] != etag
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD on a deleted or missing doc answers 404 like GET", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})
    Couch.delete("/#{db_name}/doc", query: %{rev: rev, w: 3})

    for id <- ["doc", "missing"] do
      {head, quorum} = counting(:quorum, fn -> Couch.head("/#{db_name}/#{id}") end)
      assert head.status_code == 404
      assert quorum == 1
      assert Couch.get("/#{db_name}/#{id}").status_code == 404
    end
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD with r takes the revision path", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})

    for r <- ["1", "3"] do
      {head, quorum} =
        counting(:quorum, fn -> Couch.head("/#{db_name}/doc", query: %{r: r}) end)

      assert head.status_code == 200
      assert head.headers.hdrs["etag"] == ~s("#{rev}")
      assert quorum == 1
    end
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD with any other query parameter reads the document", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})

    queries = [
      %{rev: rev},
      %{revs: true},
      %{revs_info: true},
      %{conflicts: true},
      %{deleted_conflicts: true},
      %{local_seq: true},
      %{meta: true},
      %{latest: true},
      %{attachments: true},
      %{att_encoding_info: true},
      %{atts_since: ~s(["#{rev}"])},
      %{open_revs: "all"},
      %{callback: "f"},
      %{r: 1, revs: true}
    ]

    for query <- queries do
      get = Couch.get("/#{db_name}/doc", query: query)

      {head, quorum} =
        counting(:quorum, fn -> Couch.head("/#{db_name}/doc", query: query) end)

      assert quorum == 0, "#{inspect(query)} took the revision path"
      assert head.status_code == get.status_code
    end
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD on a _local doc reads the document", context do
    db_name = context[:db_name]
    create_doc(db_name, "_local/doc", %{value: 1})

    # The escaped form reaches the same handler as any other doc id
    for path <- ["_local/doc", "_local%2Fdoc"] do
      get = Couch.get("/#{db_name}/#{path}")
      {head, quorum} = counting(:quorum, fn -> Couch.head("/#{db_name}/#{path}") end)

      assert quorum == 0, "#{path} took the revision path"
      assert head.status_code == 200
      assert headers(head) == headers(get)
    end
  end

  @tag :with_db
  @tag config: [{"chttpd", "doc_head_without_body", "false"}]
  test "HEAD reads the document while the option is off", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{})

    {head, quorum} = counting(:quorum, fn -> Couch.head("/#{db_name}/doc") end)
    assert quorum == 0

    assert head.headers.hdrs["content-length"] ==
             Couch.get("/#{db_name}/doc").headers.hdrs["content-length"]
  end

  # _users hides a user's doc from other users: HEAD must not reveal it exists.
  @tag config: [@option, {"chttpd_auth", "iterations", "1"}]
  test "HEAD in _users answers each user as GET does" do
    create_users([{"head_alice", "alice"}, {"head_bob", "bob"}])
    url = "/_users/org.couchdb.user:head_alice"

    for {user, password, status} <- [
          {"head_bob", "bob", 404},
          {"head_alice", "alice", 200}
        ] do
      auth = basic_auth(user, password)
      retry_until(fn -> Couch.get(url, headers: auth).status_code == status end)
      get = Couch.get(url, headers: auth)
      {head, fallback} = counting(:fallback, fn -> Couch.head(url, headers: auth) end)

      assert head.status_code == status
      assert head.headers.hdrs["etag"] == get.headers.hdrs["etag"]
      assert fallback == 1
    end
  end

  # Design docs never take the revision path, and _users hides them from
  # non-admins.
  @tag config: [@option, {"chttpd_auth", "iterations", "1"}]
  test "HEAD on the design doc of _users answers as GET does" do
    create_users([{"head_alice", "alice"}])
    alice = [headers: basic_auth("head_alice", "alice")]

    for {options, path, status} <- [
          {[], "_design/_auth", 200},
          {[], "_design%2F_auth", 301},
          {alice, "_design/_auth", 403},
          {alice, "_design%2F_auth", 301}
        ] do
      url = "/_users/#{path}"
      retry_until(fn -> Couch.get(url, options).status_code == status end)
      get = Couch.get(url, options)
      head = Couch.head(url, options)

      assert head.status_code == status
      assert head.headers.hdrs["etag"] == get.headers.hdrs["etag"]
    end
  end

  # A user who does not own a replication doc reads it without its
  # credentials, under a made-up revision.
  @tag config: [@option, {"chttpd_auth", "iterations", "1"}]
  test "HEAD in a _replicator db answers each user the revision GET shows" do
    create_users([{"head_alice", "alice"}, {"head_bob", "bob"}])
    db_name = URI.encode_www_form("#{random_db_name()}/_replicator")
    create_db(db_name)
    on_exit(fn -> delete_db(db_name) end)

    Couch.put("/#{db_name}/_security",
      body: %{members: %{names: ["head_alice", "head_bob"]}}
    )

    rev =
      create_doc(db_name, "rep", %{
        owner: "head_alice",
        source: "http://u:secret@127.0.0.1:1/a",
        target: "http://u:secret@127.0.0.1:1/b"
      })

    url = "/#{db_name}/rep"

    for {user, password, owner?} <- [
          {"head_bob", "bob", false},
          {"head_alice", "alice", true}
        ] do
      auth = basic_auth(user, password)
      retry_until(fn -> Couch.get(url, headers: auth).status_code == 200 end)
      get = Couch.get(url, headers: auth)
      {head, fallback} = counting(:fallback, fn -> Couch.head(url, headers: auth) end)

      assert head.status_code == 200
      assert head.headers.hdrs["etag"] == get.headers.hdrs["etag"]
      real_rev? = get.headers.hdrs["etag"] == ~s("#{rev}")
      assert real_rev? == owner?
      assert fallback == 1
    end
  end

  @tag :with_db
  @tag config: [@option, {"chttpd_auth", "iterations", "1"}]
  test "HEAD in a db restricted to its members answers as GET does", context do
    db_name = context[:db_name]
    create_users([{"head_alice", "alice"}, {"head_bob", "bob"}])
    Couch.put("/#{db_name}/_security", body: %{members: %{names: ["head_alice"]}})
    create_doc(db_name, "doc", %{})
    url = "/#{db_name}/doc"

    for {options, status} <- [
          {[headers: basic_auth("head_alice", "alice")], 200},
          {[headers: basic_auth("head_bob", "bob")], 403},
          {[no_auth: true], 401}
        ] do
      retry_until(fn -> Couch.get(url, options).status_code == status end)
      get = Couch.get(url, options)
      head = Couch.head(url, options)

      assert head.status_code == status
      assert head.headers.hdrs["etag"] == get.headers.hdrs["etag"]
    end
  end

  @tag :with_db
  @tag config: [@option]
  test "HEAD keeps the connection open without a Content-Length", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{})

    %URI{host: host, port: port} = URI.parse(Couch.process_url("/"))

    {:ok, socket} =
      :gen_tcp.connect(String.to_charlist(host), port, [:binary, active: false])

    auth =
      :base64.encode(
        "#{System.get_env("EX_USERNAME") || "adm"}:#{System.get_env("EX_PASSWORD") || "pass"}"
      )

    request =
      "HEAD /#{db_name}/doc HTTP/1.1\r\nHost: #{host}\r\nAuthorization: Basic #{auth}\r\n\r\n"

    :ok = :gen_tcp.send(socket, request)
    assert recv_response(socket) =~ "HTTP/1.1 200"
    :ok = :gen_tcp.send(socket, request)
    second = recv_response(socket)
    :gen_tcp.close(socket)

    assert second =~ "HTTP/1.1 200"
    refute second =~ ~r/connection: close/i
  end

  # An HTTP/1.0 connection stays open only when the response says so: without
  # the header, a client waiting for the server to close it hangs.
  @tag :with_db
  @tag config: [@option]
  test "HEAD over HTTP/1.0 keeps the connection alive as GET does", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{})

    get = http_1_0_keep_alive("GET", "/#{db_name}/doc")
    head = http_1_0_keep_alive("HEAD", "/#{db_name}/doc")

    assert connection(get) == "Keep-Alive"
    assert connection(head) == connection(get)
  end

  # Every copy holds the revision before the test reads it, so that no repair
  # runs behind its counters.
  defp create_doc(db_name, id, body) do
    resp = Couch.put("/#{db_name}/#{id}", body: body, query: %{w: 3})
    assert resp.status_code in [201, 202]
    resp.body["rev"]
  end

  defp create_users(credentials) do
    reset_db("_users")
    wait_for_design_auth("_users")
    on_exit(fn -> reset_db("_users") end)
    for {name, password} <- credentials, do: create_user(name: name, password: password)
  end

  defp basic_auth(user, password) do
    [authorization: "Basic " <> :base64.encode("#{user}:#{password}")]
  end

  defp counting(counter, fun) do
    before = doc_rev_stat(counter)
    result = fun.()
    {result, doc_rev_stat(counter) - before}
  end

  defp doc_rev_stat(counter) do
    request_stats(["fabric", "doc_rev", Atom.to_string(counter)], true)["value"]
  end

  defp headers(resp) do
    resp.headers.hdrs
    |> Enum.map(fn {k, v} -> {String.downcase(k), v} end)
    |> Map.new()
    |> Map.drop(@varying)
  end

  defp http_1_0_keep_alive(method, path) do
    %URI{host: host, port: port} = URI.parse(Couch.process_url("/"))

    {:ok, socket} =
      :gen_tcp.connect(String.to_charlist(host), port, [:binary, active: false])

    auth =
      :base64.encode(
        "#{System.get_env("EX_USERNAME") || "adm"}:#{System.get_env("EX_PASSWORD") || "pass"}"
      )

    :ok =
      :gen_tcp.send(
        socket,
        "#{method} #{path} HTTP/1.0\r\nHost: #{host}\r\nConnection: Keep-Alive\r\n" <>
          "Authorization: Basic #{auth}\r\n\r\n"
      )

    response = recv_response(socket)
    :gen_tcp.close(socket)
    assert response =~ "HTTP/1.0 200"
    response
  end

  defp connection(response) do
    case Regex.run(~r/^connection: ([^\r]*)\r$/im, response) do
      [_, value] -> value
      nil -> nil
    end
  end

  defp recv_response(socket, acc \\ "") do
    if String.contains?(acc, "\r\n\r\n") do
      acc
    else
      {:ok, data} = :gen_tcp.recv(socket, 0, 5_000)
      recv_response(socket, acc <> data)
    end
  end
end
