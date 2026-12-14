defmodule MnemosyneEcto.EdgeCutoverTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Errors.Framework.StorageError
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Edge
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.IngestionReceipt
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.Forget
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Migrations
  alias MnemosyneEcto.Queries.NodeQueries

  @at ~U[2026-01-01 00:00:00.000000Z]
  @vf %{module: Mnemosyne.ValueFunction.Default, params: %{}}

  defmodule OldSchema do
    use Ecto.Migration
    def up, do: Migrations.up(version: 2, embedding_dimensions: 3, prefix: "cutold_")
  end

  test "not_ready_fails_closed", %{state: state, repo: repo} do
    fresh = %{state | repo_id: "fresh"}
    assert {:ok, ^fresh} = Backend.init(Map.to_list(fresh))
    cs = %Changeset{additions: [tag("f-1", "first", links: %{membership: MapSet.new(["f-2"])})]}

    assert {:ok, ^fresh} =
             Backend.apply_changeset(%{cs | additions: [tag("f-2") | cs.additions]}, fresh)

    assert progress(repo, fresh) == {"done", nil, true}
    assert raw_links(repo, "f-1") == %{}
    assert {:ok, %Tag{links: %{membership: m}}, _} = Backend.get_node("f-1", fresh)
    assert m == MapSet.new(["f-2"])

    insert_node(state, id: "legacy", type: "tag", data: %{"label" => "legacy"})

    assert Enum.all?(
             closed(state, "legacy"),
             &match?(%StorageError{reason: :backfill_incomplete}, &1)
           )

    assert progress(repo, state) == nil
    assert_unchanged(state)

    repo.insert_all("mnemosyne_maintenance_backfill", [
      %{tenant_id: "t1", repo_id: "r1", phase: "verify", cursor: "c"},
      %{tenant_id: "t1", repo_id: "empty", phase: "edges", cursor: nil}
    ])

    assert Enum.all?(
             closed(state, "legacy"),
             &match?(%StorageError{reason: :backfill_incomplete}, &1)
           )

    assert progress(repo, state) == {"verify", "c", false}
    assert_unchanged(state)

    empty = %{state | repo_id: "empty"}

    assert {:error, %StorageError{reason: :backfill_incomplete}} =
             Backend.apply_changeset(cs, empty)

    assert progress(repo, empty) == {"edges", nil, false}

    Ecto.Migrator.up(repo, 31_000_000_000_001, OldSchema, log: false, migration_lock: false)
    old = %{state | prefix: "cutold_"}

    insert_node(old,
      id: "old",
      type: "tag",
      data: %{"label" => "legacy"},
      links: %{membership: MapSet.new(["x"])}
    )

    assert Enum.all?(closed(old, "old"), &is_exception/1)
  end

  test "edge_reads_ignore_stale_json", %{state: state, repo: repo} do
    cs = %Changeset{
      additions: [
        tag("t-a", "alpha", embedding: [1.0, 0.0, 0.0]),
        tag("t-b", "beta", embedding: [0.0, 1.0, 0.0]),
        semantic("s-1", [1.0, 0.0, 0.0], %{membership: MapSet.new(["t-a"])}),
        semantic("s-2", [0.0, 1.0, 0.0])
      ],
      links: [{"s-2", "t-b", :membership}, {"s-1", "s-2", :sibling}]
    }

    assert {:ok, ^state} = Backend.apply_changeset(cs, state)
    stale!(state)

    graph = %{
      "s-1" => %{membership: ["t-a"], sibling: ["s-2"]},
      "s-2" => %{membership: ["t-b"], sibling: ["s-1"]},
      "t-a" => %{membership: ["s-1"]},
      "t-b" => %{membership: ["s-2"]}
    }

    {result, edge_queries} =
      edge_queries(repo, fn -> Backend.get_nodes_by_type([:semantic, :tag], state) end)

    assert {:ok, nodes, ^state} = result
    assert adjacency(nodes) == graph
    assert edge_queries == 1

    assert {:ok, %Semantic{links: links}, ^state} = Backend.get_node("s-1", state)
    assert Enum.sort(Map.keys(links)) == Enum.sort(Edge.types())
    assert {:ok, nodes, ^state} = Backend.get_linked_nodes(["t-a", "t-b", "gone"], nil, state)
    assert adjacency(nodes) == Map.take(graph, ["t-a", "t-b"])
    assert {:ok, nodes, ^state} = Backend.get_tags_by_labels(["alpha"], state)
    assert adjacency(nodes) == Map.take(graph, ["t-a"])

    assert {:ok, nodes, ^state} =
             Backend.get_nearest_nodes(["s-1", "s-2"], [:semantic], [[1.0, 0.0, 0.0]], 1, state)

    assert adjacency(nodes) == Map.take(graph, ["s-1"])

    # This tests hydration of both rows, not ANN recall after earlier sandbox rollbacks.
    if repo.__adapter__() == Ecto.Adapters.Postgres,
      do: repo.query!("SET LOCAL enable_indexscan = off")

    assert {:ok, scored, ^state} =
             Backend.find_candidates([:semantic], [1.0, 0.0, 0.0], [], @vf, [], state)

    assert scored |> Enum.map(&elem(&1, 0)) |> adjacency() == Map.take(graph, ["s-1", "s-2"])

    link_only = %Changeset{links: [{"s-1", "t-b", :membership}]}

    repair = %Changeset{
      additions: [semantic("s-2", [0.0, 1.0, 0.0], %{membership: MapSet.new(["t-a"])})]
    }

    assert {:ok, ^state} = Backend.apply_changeset(link_only, state)
    assert {:ok, ^state} = Backend.apply_changeset(repair, state)
    assert {:ok, ^state} = Backend.delete_nodes(["t-a"], state)
    assert {:ok, nil, ^state} = Backend.get_node("t-a", state)

    record = record("forgotten", ["s-3", "t-c"])

    forgotten = %Changeset{
      additions: [semantic("s-3", [0.0, 0.0, 1.0]), tag("t-c")],
      links: [{"s-3", "t-c", :membership}, {"s-3", "t-b", :membership}]
    }

    assert {:ok, :inserted, _, ^state} = Backend.commit_ingestion(record, forgotten, state)
    stale!(state)

    assert {:ok, %{deleted_ids: deleted}, _} =
             Forget.forget("forgotten", backend: {Backend, state})

    assert Enum.sort(deleted) == ["s-3", "t-c"]

    assert {:ok, nodes, ^state} = Backend.get_nodes_by_type([:semantic, :tag], state)

    assert adjacency(nodes) == %{
             "s-1" => %{membership: ["t-b"]},
             "s-2" => %{},
             "t-b" => %{membership: ["s-1"]}
           }
  end

  test "scoped writes never overwrite or delete another repository's node", %{state: state} do
    metadata = NodeMetadata.new(created_at: @at, custom: %{"owner" => "r1"})

    cs = %Changeset{
      additions: [semantic("shared", [1.0, 0.0, 0.0]), tag("t-a")],
      links: [{"shared", "t-a", :membership}],
      metadata: %{"shared" => metadata}
    }

    assert {:ok, ^state} = Backend.apply_changeset(cs, state)
    other = %{state | repo_id: "r2"}

    impostor = %Changeset{
      additions: [%{semantic("shared", [0.0, 0.0, 1.0]) | proposition: "impostor"}]
    }

    assert {:error, %StorageError{reason: {:cross_scope, ["shared"]}}} =
             Backend.apply_changeset(impostor, other)

    assert {:error, %StorageError{}} =
             Backend.commit_ingestion(record("impostor", ["shared"]), impostor, other)

    linked = %Changeset{additions: [tag("t-b")], links: [{"t-b", "shared", :membership}]}

    assert {:error, %StorageError{reason: {:cross_scope, ["shared"]}}} =
             Backend.apply_changeset(linked, other)

    assert {:ok, ^other} = Backend.delete_nodes(["shared"], other)

    assert {:ok, nil, ^other} = Backend.get_node("shared", other)
    assert {:ok, nil, ^other} = Backend.get_node("t-b", other)
    assert {:ok, nil, ^other} = Backend.get_ingestion("impostor", other)

    assert {:ok, %Semantic{proposition: "fact shared", links: links}, _} =
             Backend.get_node("shared", state)

    assert links.membership == MapSet.new(["t-a"])
    assert {:ok, %{"shared" => ^metadata}, _} = Backend.get_metadata(["shared"], state)
  end

  defp closed(state, id) do
    cs = %Changeset{additions: [tag("new")], links: [{"new", id, :membership}]}

    raising = [
      fn -> Backend.get_node(id, state) end,
      fn -> Backend.get_linked_nodes([id], nil, state) end,
      fn -> Backend.get_nearest_nodes([id], [:tag], [[0.1, 0.2, 0.3]], 1, state) end
    ]

    returning = [
      fn -> Backend.get_nodes_by_type([:tag], state) end,
      fn -> Backend.get_tags_by_labels(["legacy"], state) end,
      fn -> Backend.find_candidates([:tag], [0.1, 0.2, 0.3], [], @vf, [], state) end,
      fn -> Backend.apply_changeset(cs, state) end,
      fn -> Backend.commit_ingestion(record("closed", ["new"]), cs, state) end,
      fn -> Backend.delete_nodes([id], state) end
    ]

    Enum.map(raising, fn op -> catch_error(op.()) end) ++
      Enum.map(returning, fn op ->
        assert {:error, error} = op.()
        error
      end)
  end

  defp assert_unchanged(state) do
    ids = state |> NodeQueries.scoped() |> select([n], n.id) |> state.repo.all()
    assert ids == ["legacy"]

    for table <- ~w(mnemosyne_edges mnemosyne_ingestions) do
      assert state.repo.aggregate(from(r in table, where: r.repo_id == ^state.repo_id), :count) ==
               0
    end
  end

  defp stale!(state) do
    ghost = %{membership: MapSet.new(["ghost"]), sibling: MapSet.new(["ghost"])}
    state.repo.update_all(NodeQueries.scoped(state), set: [links: ghost])
  end

  defp adjacency(nodes) do
    Map.new(nodes, fn node ->
      {node.id,
       for({type, ids} <- node.links, ids != MapSet.new(), into: %{}, do: {type, Enum.sort(ids)})}
    end)
  end

  defp edge_queries(repo, fun) do
    ref = make_ref()
    owner = self()

    :telemetry.attach(
      ref,
      repo.config()[:telemetry_prefix] ++ [:query],
      fn _, _, meta, _ ->
        if meta.query =~ "mnemosyne_edges", do: send(owner, {ref, :edges})
      end,
      nil
    )

    try do
      result = fun.()
      {result, count_messages(ref, 0)}
    after
      :telemetry.detach(ref)
    end
  end

  defp count_messages(ref, n) do
    receive do
      {^ref, :edges} -> count_messages(ref, n + 1)
    after
      0 -> n
    end
  end

  defp progress(repo, state) do
    repo.one(
      from p in "mnemosyne_maintenance_backfill",
        where: p.tenant_id == ^state.tenant_id and p.repo_id == ^state.repo_id,
        select: {p.phase, p.cursor, type(p.ready, :boolean)}
    )
  end

  defp raw_links(repo, id) do
    repo.one(from n in "mnemosyne_nodes", where: n.id == ^id, select: type(n.links, :map))
  end

  defp record(source_id, node_ids) do
    %{
      source_id: source_id,
      payload_digest: <<1>>,
      fingerprint_version: 1,
      receipt: %IngestionReceipt{source_id: source_id, node_ids: node_ids, stored_at: @at}
    }
  end

  defp tag(id, label \\ nil, opts \\ []) do
    %Tag{
      id: id,
      label: label || id,
      embedding: Keyword.get(opts, :embedding, [0.1, 0.2, 0.3]),
      links: Keyword.get(opts, :links, Edge.empty_links()),
      created_at: @at
    }
  end

  defp semantic(id, embedding, links \\ Edge.empty_links()) do
    %Semantic{
      id: id,
      proposition: "fact #{id}",
      confidence: 0.9,
      embedding: embedding,
      links: links,
      created_at: @at
    }
  end
end
