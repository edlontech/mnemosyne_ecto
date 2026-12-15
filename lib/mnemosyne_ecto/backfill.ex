defmodule MnemosyneEcto.Backfill do
  @moduledoc """
  Resumable V2 to V3 data migration. Stop all writers before the V3 migration
  and keep them stopped until each scope returns `{:ok, :done}`.
  """

  import Ecto.Query

  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.GraphTransaction
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @doc "Runs `step/1` synchronously, committing one page at a time."
  @spec run(keyword()) :: :ok | {:error, term()}
  def run(opts) do
    case step(opts) do
      {:ok, :done} -> :ok
      {:ok, {:more, cursor}} -> run(Keyword.put(opts, :cursor, cursor))
      {:error, _} = error -> error
    end
  end

  @doc """
  Runs one transactional page. Pass `:repo`, `:repo_id`, `:tenant_id` (default
  `"default"`), `:prefix` (default `"mnemosyne_"`) and `:batch_size` (default 100).
  On `{:ok, {:more, cursor}}`, pass the returned JSON string as `:cursor` on the next call.
  Only use trusted cursors. Retry committed pages only while traffic is stopped.

  After `:source_changed` or `{:edge_mismatch, details}`, restore the source
  from trusted records and restart without a cursor to verify both endpoints.
  """
  @spec step(keyword()) :: {:ok, {:more, String.t()} | :done} | {:error, term()}

  def step(opts) do
    prefix = Keyword.get(opts, :prefix, "mnemosyne_")
    tenant_id = Keyword.get(opts, :tenant_id, "default")
    size = Keyword.get(opts, :batch_size, 100)
    repo = opts[:repo]
    repo_id = opts[:repo_id]

    if valid_options?(repo, repo_id, tenant_id, size, prefix) do
      state = %{
        repo: repo,
        adapter: Adapter.for_repo(repo),
        prefix: prefix,
        tenant_id: tenant_id,
        repo_id: repo_id
      }

      GraphTransaction.run(state, fn -> advance(state, size, opts[:cursor]) end)
    else
      {:error, :invalid_options}
    end
  end

  defp valid_options?(repo, repo_id, tenant_id, size, prefix) do
    is_atom(repo) and Code.ensure_loaded?(repo) and function_exported?(repo, :__adapter__, 0) and
      is_binary(repo_id) and is_binary(tenant_id) and is_integer(size) and size > 0 and
      is_binary(prefix) and prefix =~ ~r/\A[A-Za-z0-9_]*\z/
  end

  defp advance(state, size, nil), do: receipts(state, "edges", size, nil, "", nil)

  defp advance(state, size, cursor) when is_binary(cursor) do
    scope = [state.prefix, state.tenant_id, state.repo_id]

    with {:ok, [^scope, phase, kind, last, digest, expected]} <- JSON.decode(cursor),
         true <- kind == "nodes" or (kind == "receipts" and phase != "keys"),
         true <- is_nil(last) or is_binary(last),
         true <- valid_digests?(phase, digest, expected) do
      case kind do
        "receipts" -> receipts(state, phase, size, last, digest, expected)
        "nodes" -> page(state, phase, size, last, digest, expected)
      end
    else
      _ -> {:error, :invalid_cursor}
    end
  end

  defp advance(_state, _size, _cursor), do: {:error, :invalid_cursor}

  defp valid_digests?("edges", <<_::binary-size(64)>>, nil), do: true
  defp valid_digests?("keys", "", <<_::binary-size(64)>>), do: true

  defp valid_digests?("verify", digest, <<_::binary-size(64)>>),
    do: is_binary(digest) and byte_size(digest) in [0, 64]

  defp valid_digests?(_, _, _), do: false

  defp more(state, phase, fields) do
    scope = [state.prefix, state.tenant_id, state.repo_id]
    {:ok, {:more, JSON.encode!([scope, phase | fields])}}
  end

  defp receipts(state, phase, size, last, digest, expected) do
    query =
      from i in "#{state.prefix}ingestions",
        where: i.tenant_id == ^state.tenant_id and i.repo_id == ^state.repo_id,
        order_by: i.source_id,
        limit: ^size,
        select:
          {i.source_id, i.audience, i.payload_digest, i.fingerprint_version, i.node_ids,
           i.stored_at}

    query = if last, do: where(query, [i], i.source_id > ^last), else: query

    case state.repo.all(query) do
      [] ->
        page(state, phase, size, nil, digest, expected)

      rows ->
        last = elem(List.last(rows), 0)
        more(state, phase, ["receipts", last, fingerprint(rows, digest), expected])
    end
  end

  # Hash in key order, one row at a time so retries can change batch size.
  defp fingerprint(rows, digest) do
    Enum.reduce(rows, digest, fn row, acc ->
      :crypto.hash(:sha256, [acc, :erlang.term_to_binary(row, [:deterministic])])
      |> Base.encode16()
    end)
  end

  defp page(state, phase, size, cursor, digest, expected) do
    nodes = NodeQueries.scoped(state)
    nodes = if cursor, do: where(nodes, [n], n.id > ^cursor), else: nodes
    query = from n in nodes, order_by: n.id, limit: ^size

    rows = state.repo.all(inventory(query, phase, state))

    case List.last(rows) do
      nil ->
        finish(state, phase, digest, expected)

      {last, _} ->
        digest = if phase in ["edges", "verify"], do: fingerprint(rows, digest), else: digest

        with :ok <- process(state, phase, where(nodes, [n], n.id <= ^last)) do
          more(state, phase, ["nodes", last, digest, expected])
        end
    end
  end

  defp inventory(query, phase, state) when phase in ["edges", "verify"] do
    from n in query,
      left_join: m in ^"#{state.prefix}node_metadata",
      on: m.tenant_id == n.tenant_id and m.node_id == n.id,
      select: {n.id, m.node_id}
  end

  defp inventory(query, _, _), do: select(query, [n], {n.id, nil})

  defp finish(_state, "edges", "", _), do: {:ok, :done}

  defp finish(state, "edges", digest, _),
    do: more(state, "keys", ["nodes", nil, "", digest])

  defp finish(state, "keys", _, expected),
    do: more(state, "verify", ["receipts", nil, "", expected])

  defp finish(_state, "verify", digest, digest), do: {:ok, :done}
  defp finish(_state, "verify", _, _), do: {:error, :source_changed}

  defp process(state, "keys", nodes) do
    rows = state.repo.all(from n in nodes, where: n.type == "tag", select: {n.id, n.data})
    tags = for {id, data} <- rows, do: %{id: id, label: data["label"], aliases: data["aliases"]}
    with {:ok, _} <- TagKeys.index(tags, state), do: :ok
  end

  defp process(state, phase, nodes) do
    page = select(nodes, [n], {n.tenant_id, n.repo_id, n.id, n.links})
    {sql, params} = state.repo.to_sql(:all, page)
    legacy = "WITH page AS (#{sql}), legacy AS (#{expand(state.adapter)})"
    edges = ~s("#{state.prefix}edges")

    case phase do
      "edges" ->
        with :ok <- validate(state, legacy, params) do
          copy_edges(state, legacy, edges, params)
        end

      "verify" ->
        verify(state, legacy, edges, params)
    end
  end

  defp expand(Adapter.Postgres) do
    """
    SELECT p.tenant_id, p.repo_id, p.id, k.key AS type, v.value #>> '{}' AS neighbor,
           jsonb_typeof(v.value) = 'string' AS valid
    FROM page p CROSS JOIN jsonb_each(p.links) k
    LEFT JOIN jsonb_array_elements(k.value) v ON TRUE
    """
  end

  defp expand(Adapter.SQLite) do
    """
    SELECT p.tenant_id, p.repo_id, p.id, k.key AS type, v.value AS neighbor,
           json_type(p.links) = 'object' AND k.type = 'array' AND v.type = 'text' AS valid
    FROM page p CROSS JOIN json_each(p.links) k
    LEFT JOIN json_each(CASE WHEN k.type = 'array' THEN k.value ELSE '[null]' END) v ON TRUE
    """
  end

  defp validate(state, legacy, params) do
    metadata = ~s("#{state.prefix}node_metadata")

    sql =
      legacy <>
        """
        , checked AS (
          SELECT CASE
            WHEN l.type NOT IN ('membership','hierarchical','provenance','sibling') THEN 'invalid_type'
            WHEN NOT l.valid THEN 'invalid_id'
            WHEN l.neighbor IS NULL THEN NULL
            WHEN l.id = l.neighbor THEN 'self'
            WHEN n.id IS NULL THEN 'dangling'
            WHEN n.tenant_id <> l.tenant_id OR n.repo_id <> l.repo_id THEN 'cross_scope'
            WHEN #{audience(state.adapter, "a")} <> #{audience(state.adapter, "b")} THEN 'audience_mismatch'
            WHEN NOT (#{reciprocal(state.adapter)}) THEN 'asymmetric'
          END AS reason, l.id, l.type, l.neighbor
          FROM legacy l LEFT JOIN "#{state.prefix}nodes" n ON n.id = l.neighbor
          LEFT JOIN #{metadata} a ON a.tenant_id = l.tenant_id AND a.node_id = l.id
          LEFT JOIN #{metadata} b ON b.tenant_id = l.tenant_id AND b.node_id = l.neighbor
        ) SELECT * FROM checked WHERE reason IS NOT NULL LIMIT 1
        """

    case state.repo.query!(sql, params).rows do
      [] -> :ok
      [[reason, id, type, dst]] -> {:error, {:invalid_edge, reason, id, type, dst}}
    end
  end

  # Unclassified V2 nodes have the same audience as explicit :repo nodes.
  @repo_encodings for version <- [1, 2],
                      do: Base.encode16(:erlang.term_to_binary(:repo, minor_version: version))
  defp audience(adapter, table) do
    hex =
      case adapter do
        Adapter.Postgres -> "upper(encode(#{table}.audience, 'hex'))"
        Adapter.SQLite -> "hex(#{table}.audience)"
      end

    "CASE WHEN #{table}.audience IS NULL OR #{hex} IN ('#{Enum.join(@repo_encodings, "','")}') THEN '' ELSE #{hex} END"
  end

  defp reciprocal(Adapter.Postgres),
    do: "COALESCE((n.links -> l.type) @> jsonb_build_array(l.id), false)"

  defp reciprocal(Adapter.SQLite) do
    "EXISTS (SELECT 1 FROM json_each(n.links, '$.' || l.type) r WHERE r.type = 'text' AND r.value = l.id)"
  end

  # Either endpoint can be the first to encounter a repaired pair.
  defp copy_edges(state, legacy, edges, params) do
    order = if state.adapter == Adapter.Postgres, do: ~S( COLLATE "C"), else: ""

    sql =
      legacy <>
        """
        INSERT INTO #{edges} (tenant_id, repo_id, node_a, type, node_b)
        SELECT tenant_id, repo_id,
               CASE WHEN id < neighbor#{order} THEN id ELSE neighbor END, type,
               CASE WHEN id < neighbor#{order} THEN neighbor ELSE id END
        FROM legacy WHERE neighbor IS NOT NULL ON CONFLICT DO NOTHING
        """

    state.repo.query!(sql, params)
    :ok
  end

  defp verify(state, legacy, edges, params) do
    sql =
      legacy <>
        """
        , actual AS (
          SELECT p.id, e.type, e.node_b FROM page p JOIN #{edges} e
            ON e.tenant_id = p.tenant_id AND e.repo_id = p.repo_id AND e.node_a = p.id
          UNION ALL
          SELECT p.id, e.type, e.node_a FROM page p JOIN #{edges} e
            ON e.tenant_id = p.tenant_id AND e.repo_id = p.repo_id AND e.node_b = p.id
        ), expected AS (SELECT id, type, neighbor FROM legacy WHERE neighbor IS NOT NULL),
        missing AS (SELECT * FROM expected EXCEPT SELECT * FROM actual),
        unexpected AS (SELECT * FROM actual EXCEPT SELECT * FROM expected)
        SELECT 'missing', * FROM missing UNION ALL SELECT 'unexpected', * FROM unexpected LIMIT 1
        """

    case state.repo.query!(sql, params).rows do
      [] -> :ok
      [row] -> {:error, {:edge_mismatch, row}}
    end
  end
end
