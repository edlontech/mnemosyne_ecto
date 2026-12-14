defmodule MnemosyneEcto.Backfill do
  @moduledoc """
  Resumable V2 to V3 data migration. Stop all writers before the V3 migration
  and keep them stopped until each scope returns `{:ok, :ready}`.
  """

  import Ecto.Query

  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @phases ~W(edges keys work verify)
  @subjects [tags: "tag", intents: "intent", semantics: "semantic"]

  @doc "True for activated scopes and empty scopes without a checkpoint."
  @spec ready?(map()) :: boolean()
  def ready?(state) do
    case state.repo.one(select(progress(state), [p], type(p.ready, :boolean))) do
      nil -> not state.repo.exists?(NodeQueries.scoped(state))
      ready -> ready
    end
  end

  @doc """
  Runs one transactional page. Pass `:repo`, `:repo_id`, `:tenant_id` (default
  `"default"`), `:prefix` (default `"mnemosyne_"`) and `:batch_size` (default 100).
  Repeat on `{:ok, :more}`. Correct reported errors before retrying.

  A populated scope without V3's migration marker returns `:missing_checkpoint`;
  it cannot safely be assumed to contain legacy data. The cursor is opaque.
  A changed receipt or node/metadata inventory returns `:source_changed`.
  This and `{:edge_mismatch, details}` rewind verification only, so repairs
  to either endpoint are checked without reseeding completed work.
  """
  @spec step(keyword()) :: {:ok, :more | :ready} | {:error, term()}
  def step(opts) do
    prefix = Keyword.get(opts, :prefix, "mnemosyne_")
    tenant_id = Keyword.get(opts, :tenant_id, "default")
    size = Keyword.get(opts, :batch_size, 100)
    repo = opts[:repo]
    repo_id = opts[:repo_id]

    with true <-
           is_atom(repo) and Code.ensure_loaded?(repo) and
             function_exported?(repo, :__adapter__, 0),
         true <- is_binary(repo_id) and is_binary(tenant_id),
         true <- is_integer(size) and size > 0,
         true <- is_binary(prefix) and prefix =~ ~r/\A[A-Za-z0-9_]*\z/ do
      state = %{
        repo: repo,
        adapter: Adapter.for_repo(repo),
        prefix: prefix,
        tenant_id: tenant_id,
        repo_id: repo_id
      }

      transact(state, size)
    else
      false -> {:error, :invalid_options}
    end
  end

  defp transact(state, size) do
    case Work.transaction(state, fn -> advance(state, size) end) do
      {:ok, {:rewound, reason}} -> {:error, reason}
      result -> result
    end
  end

  defp advance(state, size) do
    query = select(progress(state), [p], {p.phase, p.cursor, type(p.ready, :boolean)})
    query = if state.adapter == Adapter.Postgres, do: lock(query, "FOR UPDATE"), else: query

    case state.repo.one(query) do
      nil ->
        if state.repo.exists?(NodeQueries.scoped(state)),
          do: {:error, :missing_checkpoint},
          else: {:ok, :ready}

      {_, _, true} ->
        {:ok, :ready}

      {"edges", nil, false} ->
        receipts(state, "edges", size, nil, "", nil)

      {phase, cursor, false} when phase in @phases and is_binary(cursor) ->
        resume(state, phase, size, cursor)

      _ ->
        {:error, :invalid_checkpoint}
    end
  end

  # The cursor carries a streaming fingerprint, not a list of IDs or receipts.
  defp resume(state, phase, size, cursor) do
    with {:ok, [kind, last, digest, expected]} <- JSON.decode(cursor),
         true <- is_nil(last) or is_binary(last),
         true <- is_binary(digest) and (phase == "edges" or is_binary(expected)) do
      case kind do
        "receipts" when phase in ["edges", "verify"] ->
          receipts(state, phase, size, last, digest, expected)

        "nodes" ->
          page(state, phase, size, last, digest, expected)

        _ ->
          {:error, :invalid_checkpoint}
      end
    else
      _ -> {:error, :invalid_checkpoint}
    end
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
        checkpoint(state, phase, ["receipts", last, fingerprint(rows, digest), expected])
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

        case process(state, phase, where(nodes, [n], n.id <= ^last)) do
          :ok -> checkpoint(state, phase, ["nodes", last, digest, expected])
          {:error, reason} when phase == "verify" -> rewind(state, expected, reason)
          error -> error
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

  defp finish(state, "edges", digest, _),
    do: checkpoint(state, "keys", ["nodes", nil, "", digest])

  defp finish(state, "keys", _, expected),
    do: checkpoint(state, "work", ["nodes", nil, "", expected])

  defp finish(state, "work", _, expected),
    do: checkpoint(state, "verify", ["receipts", nil, "", expected])

  defp finish(state, "verify", digest, digest), do: checkpoint(state, "done", nil)

  defp finish(state, "verify", _, expected), do: rewind(state, expected, :source_changed)

  defp rewind(state, expected, reason) do
    checkpoint(state, "verify", ["receipts", nil, "", expected], {:rewound, reason})
  end

  defp checkpoint(state, phase, cursor, status \\ :more) do
    cursor = cursor && JSON.encode!(cursor)
    ready = phase == "done"

    query =
      from p in progress(state),
        update: [set: [phase: ^phase, cursor: ^cursor, ready: type(^ready, :boolean)]]

    {1, _} = state.repo.update_all(query, [])
    if ready, do: {:ok, :ready}, else: {:ok, status}
  end

  defp process(state, "keys", nodes) do
    rows = state.repo.all(from n in nodes, where: n.type == "tag", select: {n.id, n.data})
    tags = for {id, data} <- rows, do: %{id: id, label: data["label"], aliases: data["aliases"]}
    with {:ok, _} <- TagKeys.index(tags, state), do: :ok
  end

  defp process(state, "work", nodes) do
    Enum.reduce_while(@subjects, :ok, fn {op, type}, _ ->
      subjects = from n in nodes, where: n.type == ^type, select: n.id

      case Work.touch(op, subjects, state) do
        {:ok, _} -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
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

  defp reciprocal(Adapter.SQLite),
    do:
      "EXISTS (SELECT 1 FROM json_each(n.links, '$.' || l.type) r WHERE r.type = 'text' AND r.value = l.id)"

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

  defp progress(state) do
    from p in "#{state.prefix}maintenance_backfill",
      where: p.tenant_id == ^state.tenant_id and p.repo_id == ^state.repo_id
  end
end
