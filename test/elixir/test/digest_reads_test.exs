defmodule DigestReadsTest do
  use CouchTestCase

  @moduletag :digest_reads

  @option {"fabric", "digest_reads", "true"}
  @json [Accept: "application/json"]

  @tag :with_db
  test "GET answers what reading every copy answers", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{value: String.duplicate("x", 20_000)})

    resp =
      Couch.put("/#{db_name}/doc/att.txt",
        query: %{rev: rev, w: 3},
        headers: ["Content-Type": "text/plain"],
        body: "hello"
      )

    assert resp.status_code in [201, 202]

    resp =
      Couch.post("/#{db_name}/_bulk_docs",
        query: %{w: 3},
        body: %{new_edits: false, docs: [%{_id: "doc", _rev: "1-0000", other: true}]}
      )

    assert resp.status_code == 201
    create_doc(db_name, "_design/ddoc", %{views: %{}})

    queries = [
      %{},
      %{revs: true},
      %{revs_info: true},
      %{conflicts: true},
      %{deleted_conflicts: true},
      %{meta: true},
      %{attachments: true},
      %{att_encoding_info: true},
      %{atts_since: ~s(["#{rev}"])},
      %{r: 3, revs: true}
    ]

    reads = for id <- ["doc", "_design/ddoc"], query <- queries, do: {id, query}
    # Without it, attachments=true answers a multipart body of random boundary
    read_doc = fn {id, query} ->
      Couch.get("/#{db_name}/#{id}", query: query, headers: @json)
    end

    set_config({"fabric", "digest_reads", "false"})
    expected = Enum.map(reads, read_doc)
    set_config(@option)

    for {{id, query} = read, every_copy} <- Enum.zip(reads, expected) do
      {get, quorum} = counting(:quorum, fn -> read_doc.(read) end)

      assert quorum == 1, "#{id} #{inspect(query)} did not read one copy"
      assert get.status_code == every_copy.status_code
      assert get.body == every_copy.body
      assert get.headers.hdrs["etag"] == every_copy.headers.hdrs["etag"]
    end
  end

  @tag :with_db
  @tag config: [@option]
  test "GET answers 304 to the ETag of the current revision only", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})
    etag = [headers: ["if-none-match": ~s("#{rev}")]]

    {get, quorum} = counting(:quorum, fn -> Couch.get("/#{db_name}/doc", etag) end)
    assert get.status_code == 304
    assert quorum == 1

    Couch.put("/#{db_name}/doc", body: %{_rev: rev}, query: %{w: 3})
    assert Couch.get("/#{db_name}/doc", etag).status_code == 200
  end

  # Each copy numbers its own updates
  @tag :with_db
  @tag config: [@option]
  test "GET with local_seq answers the sequence of the copy read", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{})

    {get, quorum} =
      counting(:quorum, fn -> Couch.get("/#{db_name}/doc?local_seq=true") end)

    assert quorum == 1
    assert is_integer(get.body["_local_seq"])
  end

  @tag :with_db
  @tag config: [@option]
  test "GET of a deleted or missing doc answers as reading every copy", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{})
    Couch.delete("/#{db_name}/doc", query: %{rev: rev, w: 3})

    for {path, status, body} <- [
          {"doc", 404, %{"error" => "not_found", "reason" => "deleted"}},
          {"missing", 404, %{"error" => "not_found", "reason" => "missing"}}
        ] do
      {get, quorum} = counting(:quorum, fn -> Couch.get("/#{db_name}/#{path}") end)
      assert quorum == 1
      assert get.status_code == status
      assert get.body == body
    end

    {get, quorum} = counting(:quorum, fn -> Couch.get("/#{db_name}/doc?deleted=true") end)
    assert quorum == 1
    assert get.status_code == 200
    assert get.body["_deleted"] == true
  end

  @tag :with_db
  @tag config: [@option]
  test "GET of a _local doc, in _users or with other options reads every copy", context do
    db_name = context[:db_name]
    create_doc(db_name, "_local/doc", %{value: 1})
    create_doc(db_name, "doc", %{value: 1})
    reset_db("_users")
    wait_for_design_auth("_users")
    on_exit(fn -> reset_db("_users") end)

    for path <- [
          "/#{db_name}/_local/doc",
          "/_users/_design/_auth",
          "/#{db_name}/doc?latest=true",
          "/#{db_name}/doc?w=2"
        ] do
      {get, digest} = counting_all(fn -> Couch.get(path) end)
      assert get.status_code == 200
      assert digest == %{quorum: 0, hedge: 0, fallback: 0}, "#{path} read one copy"
    end
  end

  @tag :with_db
  test "GET reads every copy while the option is off", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{})

    {get, digest} = counting_all(fn -> Couch.get("/#{db_name}/doc") end)
    assert get.status_code == 200
    assert digest == %{quorum: 0, hedge: 0, fallback: 0}
  end

  # Whether a hedge goes out depends on which copy answers first: the answer
  # must not.
  @tag :with_db
  @tag config: [@option, {"fabric", "digest_read_hedge_ms", "0"}]
  test "GET answers the same document whatever the hedge does", context do
    db_name = context[:db_name]
    create_doc(db_name, "doc", %{value: String.duplicate("x", 20_000)})
    expected = Couch.get("/#{db_name}/doc").body

    {bodies, digest} =
      counting_all(fn -> for _ <- 1..20, do: Couch.get("/#{db_name}/doc").body end)

    assert Enum.all?(bodies, &(&1 == expected))
    assert digest.quorum == 20
    assert digest.fallback == 0
  end

  @tag :with_db
  test "GET of an attachment answers what reading every copy answers", context do
    db_name = context[:db_name]
    rev = create_doc(db_name, "doc", %{value: String.duplicate("x", 20_000)})
    text = String.duplicate("hello ", 1_000)
    rev = put_attachment(db_name, "doc", "a.txt", rev, "text/plain", text)
    binary = :crypto.strong_rand_bytes(300)
    rev = put_attachment(db_name, "doc", "b.bin", rev, "application/octet-stream", binary)
    gone = create_doc(db_name, "gone", %{})
    gone = put_attachment(db_name, "gone", "a.txt", gone, "text/plain", "bye")
    Couch.delete("/#{db_name}/gone", query: %{rev: gone, w: 3})
    etag = Couch.get("/#{db_name}/doc/b.bin").headers.hdrs["etag"]

    headers = [
      [],
      ["Accept-Encoding": "gzip"],
      [Range: "bytes=0-9"],
      [Range: "bytes=0-4,10-14"],
      ["If-None-Match": etag]
    ]

    reads =
      for(
        path <- ["doc/a.txt", "doc/b.bin"],
        method <- [:get, :head],
        h <- headers,
        do: {method, path, h}
      ) ++
        for(path <- ["doc/none.txt", "gone/a.txt", "missing/a.txt"], do: {:get, path, []})

    read = fn {method, path, h} ->
      comparable(apply(Couch, method, ["/#{db_name}/#{path}", [headers: h]]))
    end

    set_config({"fabric", "digest_reads", "false"})
    {expected, off} = counting_all(fn -> Enum.map(reads, read) end)
    assert off == %{quorum: 0, hedge: 0, fallback: 0}
    assert {200, _, ^text} = Enum.at(expected, 0)
    assert {200, _, ^binary} = Enum.at(expected, 10)
    set_config(@option)

    for {r, every_copy} <- Enum.zip(reads, expected) do
      {resp, quorum} = counting(:quorum, fn -> read.(r) end)
      assert quorum == 1, "#{inspect(r)} did not read one copy"
      assert resp == every_copy, inspect(r)
    end

    {resp, digest} =
      counting_all(fn -> Couch.get("/#{db_name}/doc/b.bin", query: %{rev: rev}) end)

    assert resp.status_code == 200
    assert digest == %{quorum: 0, hedge: 0, fallback: 0}
  end

  @tag :with_db
  test "GET of an attachment keeps its ETag while only the document changes", context do
    db_name = context[:db_name]

    for option <- ["false", "true"] do
      set_config({"fabric", "digest_reads", option})
      id = "doc-#{option}"
      rev = create_doc(db_name, id, %{n: 0})
      put_attachment(db_name, id, "a.txt", rev, "text/plain", "hello")
      etag = Couch.get("/#{db_name}/#{id}/a.txt").headers.hdrs["etag"]
      if_none_match = [headers: ["If-None-Match": etag]]

      doc = Couch.get("/#{db_name}/#{id}").body
      resp = Couch.put("/#{db_name}/#{id}", body: Map.put(doc, "n", 1), query: %{w: 3})
      assert resp.status_code in [201, 202]

      assert Couch.get("/#{db_name}/#{id}/a.txt", if_none_match).status_code == 304,
             option

      put_attachment(db_name, id, "a.txt", resp.body["rev"], "text/plain", "hello again")
      resp = Couch.get("/#{db_name}/#{id}/a.txt", if_none_match)
      assert {resp.status_code, resp.body} == {200, "hello again"}, option
    end
  end

  # Every copy holds the revision before the test reads it, so that no repair
  # nor hedge runs behind its counters.
  defp create_doc(db_name, id, body) do
    resp = Couch.put("/#{db_name}/#{id}", body: body, query: %{w: 3})
    assert resp.status_code in [201, 202]
    resp.body["rev"]
  end

  defp put_attachment(db_name, id, name, rev, type, data) do
    resp =
      Couch.put("/#{db_name}/#{id}/#{name}",
        query: %{rev: rev, w: 3},
        headers: ["Content-Type": type],
        body: data
      )

    assert resp.status_code in [201, 202]
    resp.body["rev"]
  end

  # A multipart answer draws its boundary at random
  defp comparable(resp) do
    hdrs =
      Map.take(resp.headers.hdrs, [
        "accept-ranges",
        "cache-control",
        "content-encoding",
        "content-length",
        "content-range",
        "content-type",
        "etag",
        "transfer-encoding"
      ])

    case Regex.run(~r/boundary="?([^";]+)/, hdrs["content-type"] || "") do
      [_, boundary] ->
        unboundary = &String.replace(&1, boundary, "BOUNDARY")

        {resp.status_code, Map.new(hdrs, fn {k, v} -> {k, unboundary.(v)} end),
         unboundary.(resp.body)}

      nil ->
        {resp.status_code, hdrs, resp.body}
    end
  end

  defp counting(counter, fun) do
    before = digest_stat(counter)
    result = fun.()
    {result, digest_stat(counter) - before}
  end

  defp counting_all(fun) do
    counters = [:quorum, :hedge, :fallback]
    before = Map.new(counters, &{&1, digest_stat(&1)})
    result = fun.()
    {result, Map.new(counters, &{&1, digest_stat(&1) - before[&1]})}
  end

  defp digest_stat(counter) do
    request_stats(["fabric", "digest_read", Atom.to_string(counter)], true)["value"]
  end
end
