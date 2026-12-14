defmodule MnemosyneEcto.BackfillTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias MnemosyneEcto.Backfill
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Migrations
  alias MnemosyneEcto.Schema.Ingestion
  alias MnemosyneEcto.TagKeys

  defmodule Install do
    use Ecto.Migration
    def up, do: Migrations.up(version: 2, embedding_dimensions: 3, prefix: "copy_")
  end

  defmodule Upgrade do
    use Ecto.Migration
    def up, do: Migrations.up(version: 3, prefix: "copy_")
  end

  defmodule LegacyNode do
    use Ecto.Schema
    @primary_key {:id, :string, autogenerate: false}
    schema "copy_nodes" do
      field :tenant_id, :string, default: "t1"
      field :repo_id, :string, default: "r1"
      field :type, :string
      field :data, :map
      field :links, :map
      field :created_at, :utc_datetime_usec
    end
  end

  test "only empty or explicitly activated scopes are ready", %{state: state, repo: repo} do
    assert Backfill.ready?(state)
    assert Backfill.step(opts(state)) === {:ok, :ready}
    insert_node(state, id: "legacy")
    refute Backfill.ready?(state)
    assert {:error, :missing_checkpoint} = Backfill.step(opts(state))
    assert Backfill.ready?(%{state | tenant_id: "other"})
    assert Backfill.ready?(%{state | repo_id: "other"})

    repo.insert_all("mnemosyne_maintenance_backfill", [
      %{tenant_id: "t1", repo_id: "r1", phase: "edges"}
    ])

    refute Backfill.ready?(state)
    assert {:error, :invalid_options} = Backfill.step(opts(state, 0))
    assert {:error, :invalid_options} = Backfill.step(opts(%{state | prefix: "bad\""}))
  end

  test "resume_after_each_phase", %{state: state, repo: repo} do
    state = %{state | prefix: "copy_"}
    migrate(repo, 1, Install)
    legacy(repo, "z", "tag", %{"membership" => ["A", "A"]})
    legacy(repo, "A", "semantic", %{"membership" => ["z"], "hierarchical" => [], "sibling" => []})

    insert_node_metadata(state,
      node_id: "A",
      audience: :erlang.term_to_binary(:repo, minor_version: 1)
    )

    legacy(repo, "j", "intent", %{})
    legacy(repo, "k", "source", %{})
    legacy(repo, "b", "semantic", %{"unknown" => ["j"]}, repo_id: "r2")
    legacy(repo, "c", "semantic", %{}, tenant_id: "t2")
    migrate(repo, 2, Upgrade)
    refute Backfill.ready?(state)

    for {phase, table} <- [{"edges", "edges"}, {"keys", "tag_keys"}, {"work", "maintenance_work"}] do
      assert {^phase, _} = checkpoint(repo)
      assert repo.aggregate("copy_#{table}", :count) == 0
      advance_phase(state, phase)
      assert repo.aggregate("copy_#{table}", :count) > 0
      refute Backfill.ready?(state)
    end

    assert repo.all(from e in "copy_edges", select: {e.node_a, e.node_b, e.type}) == [
             {"A", "z", "membership"}
           ]

    assert TagKeys.owners(["Elixir"], nil, state) === {:ok, %{"elixir" => "z"}, state}
    assert Work.pending(state) === {:ok, %{tags: 1, intents: 1, semantics: 1}, state}
    assert {"verify", _} = checkpoint(repo)
    assert run(state) === {:ok, :ready}
    assert Backfill.ready?(state)
    refute Backfill.ready?(%{state | repo_id: "r2"})
    refute Backfill.ready?(%{state | tenant_id: "t2"})
    assert {"done", nil} = checkpoint(repo)

    case Work.claim_work(:tags, 1, state) do
      {:ok, [%{id: "z"} = item], ^state} ->
        assert Work.complete_work(item, state) === {:ok, state}

      other ->
        flunk("expected one seeded tag, got: #{inspect(other)}")
    end

    assert Backfill.step(opts(state)) === {:ok, :ready}
    assert Work.pending(state) === {:ok, %{tags: 0, intents: 1, semantics: 1}, state}

    assert repo.all(
             from n in "copy_nodes",
               where: n.revision != 0,
               order_by: n.id,
               select: {n.id, n.revision}
           ) == [{"A", 1}, {"j", 1}, {"z", 1}]
  end

  test "resume_duplicate_labels_and_invalid_edges", %{state: state, repo: repo} do
    state = %{state | prefix: "copy_"}
    migrate(repo, 1, Install)
    legacy(repo, "a", "semantic", %{})
    legacy(repo, "b", "tag", %{})
    legacy(repo, "c", "tag", %{})
    legacy(repo, "d", "semantic", %{}, repo_id: "r2")
    legacy(repo, "e", "semantic", %{}, tenant_id: "t2")
    legacy(repo, "f", "semantic", %{"membership" => ["c"]})
    audience = :erlang.term_to_binary([{"org", "private"}])
    insert_node_metadata(state, node_id: "f", audience: audience)
    insert_node_metadata(state, node_id: "a", custom: %{"key" => "value"})
    migrate(repo, 2, Upgrade)
    assert Backfill.step(opts(state, 2)) === {:ok, :more}
    saved = checkpoint(repo)

    for {type, dst, reason} <- [
          {"membership", "a", "asymmetric"},
          {"membership", "c", "self"},
          {"membership", "missing", "dangling"},
          {"membership", "d", "cross_scope"},
          {"membership", "e", "cross_scope"},
          {"membership", "f", "audience_mismatch"},
          {"invalid", "a", "invalid_type"}
        ] do
      links(repo, "c", %{type => [dst]})
      assert {:error, {:invalid_edge, ^reason, "c", ^type, ^dst}} = Backfill.step(opts(state))
      assert checkpoint(repo) == saved
      refute Backfill.ready?(state)
      assert repo.aggregate("copy_edges", :count) == 0
    end

    links(repo, "a", %{"membership" => ["c"]})
    links(repo, "c", %{"membership" => ["a"]})
    links(repo, "f", %{})
    assert run(state) === {:ok, :ready}
    assert repo.aggregate("copy_nodes", :count) == 6
    assert repo.aggregate("copy_node_metadata", :count) == 2

    assert repo.all(
             from k in "copy_tag_keys",
               where: k.kind == "label",
               order_by: k.node_id,
               select: k.node_id
           ) == ["b", "c"]

    assert TagKeys.owners(["Elixir", "Beam"], nil, state) ===
             {:ok, %{"elixir" => "c", "beam" => "c"}, state}

    assert repo.all(from e in "copy_edges", select: {e.node_a, e.node_b, e.type}) == [
             {"a", "c", "membership"}
           ]
  end

  test "receipt and metadata drift block activation until restored", %{state: state, repo: repo} do
    state = %{state | prefix: "copy_"}
    migrate(repo, 1, Install)
    legacy(repo, "fact", "semantic", %{})
    insert_node_metadata(state, node_id: "fact", custom: %{"source" => "original"})
    receipts = {"copy_ingestions", Ingestion}

    for id <- ["a", "b", "c"] do
      repo.insert_all(receipts, [
        %{
          tenant_id: "t1",
          repo_id: "r1",
          source_id: id,
          payload_digest: <<255, 0, 1>>,
          audience: :erlang.term_to_binary(:repo),
          fingerprint_version: 1,
          node_ids: ["historical", "fact"],
          stored_at: ~U[2024-12-01 00:00:00.123456Z]
        }
      ])
    end

    before = repo.all(from i in receipts, order_by: i.source_id)
    migrate(repo, 2, Upgrade)
    assert Backfill.step(opts(state)) === {:ok, :more}
    assert Backfill.step(opts(state)) === {:ok, :more}
    row = from i in receipts, where: i.source_id == "a"
    repo.update_all(row, set: [node_ids: ["fact", "historical"]])
    assert {:error, :source_changed} = run(state)
    refute Backfill.ready?(state)
    repo.update_all(row, set: [node_ids: ["historical", "fact"]])
    repo.update_all("copy_node_metadata", set: [tenant_id: "other"])
    assert {:error, :source_changed} = run(state)
    refute Backfill.ready?(state)
    repo.update_all("copy_node_metadata", set: [tenant_id: "t1"])
    assert run(state) === {:ok, :ready}
    assert repo.all(from i in receipts, order_by: i.source_id) == before
    assert repo.one(from n in "copy_nodes", select: n.revision) == 1
  end

  test "checkpoint failure rolls back the page; expansion stays in SQL", %{
    state: state,
    repo: repo
  } do
    state = %{state | prefix: "copy_"}
    migrate(repo, 1, Install)
    members = for i <- 1..100, do: "member-#{i}"
    legacy(repo, "hub", "tag", %{"membership" => members})
    for id <- members, do: legacy(repo, id, "semantic", %{"membership" => ["hub"]})
    legacy(repo, "another", "intent", %{}, repo_id: "other")
    migrate(repo, 2, Upgrade)
    other = from p in "copy_maintenance_backfill", where: p.repo_id == "other"
    repo.update_all(other, set: [cursor: "busy"])

    repo.query!(
      "CREATE UNIQUE INDEX reject_checkpoint ON copy_maintenance_backfill (phase) WHERE cursor IS NOT NULL"
    )

    assert {:error, _} = Backfill.step(opts(state))
    assert {"edges", nil} = checkpoint(repo)
    assert repo.aggregate("copy_edges", :count) == 0
    repo.update_all(other, set: [cursor: nil])

    event = repo.config()[:telemetry_prefix] ++ [:query]
    ref = make_ref()
    :ok = :telemetry.attach(ref, event, &__MODULE__.capture/4, {self(), ref})

    try do
      assert Backfill.step(opts(state)) === {:ok, :more}
      assert repo.aggregate("copy_edges", :count) == 100
      assert Backfill.step(opts(state, 100)) === {:ok, :more}
      assert Backfill.step(opts(state, 100)) === {:ok, :more}
      assert {"keys", _} = checkpoint(repo)
      assert run(state, 101) === {:ok, :ready}
    after
      :telemetry.detach(ref)
    end

    assert_received {^ref, :expanded}
    refute_received {^ref, :unbounded, _}
  end

  def capture(_, _, %{query: sql}, {pid, ref}) do
    if sql =~ ~r/jsonb?_each/i, do: send(pid, {ref, :expanded})
    if sql =~ ~r/embedding|^SELECT .*"links"|OFFSET/i, do: send(pid, {ref, :unbounded, sql})
  end

  test "verification rejects equal-count swaps and unexpected edges", %{state: state, repo: repo} do
    state = %{state | prefix: "copy_"}
    migrate(repo, 1, Install)
    legacy(repo, "a", "semantic", %{"provenance" => ["b"]})
    legacy(repo, "b", "source", %{"provenance" => ["a"]})
    migrate(repo, 2, Upgrade)
    for phase <- ~W(edges keys work), do: advance_phase(state, phase)
    repo.update_all("copy_edges", set: [type: "sibling"])

    assert {:error, {:edge_mismatch, ["missing", "a", "provenance", "b"]}} =
             Backfill.step(opts(state))

    refute Backfill.ready?(state)

    repo.insert_all("copy_edges", [
      %{tenant_id: "t1", repo_id: "r1", node_a: "a", node_b: "b", type: "provenance"}
    ])

    assert {:error, {:edge_mismatch, ["unexpected", "a", "sibling", "b"]}} =
             Backfill.step(opts(state))

    refute Backfill.ready?(state)
    links(repo, "a", %{"provenance" => ["b"], "sibling" => ["b"]})
    assert Backfill.step(opts(state)) === {:ok, :more}

    assert {:error, {:edge_mismatch, ["unexpected", "b", "sibling", "a"]}} =
             Backfill.step(opts(state))

    links(repo, "b", %{"provenance" => ["a"], "sibling" => ["a"]})
    links(repo, "a", %{"provenance" => ["b"]})
    assert {:error, {:edge_mismatch, ["unexpected", "a", "sibling", "b"]}} = run(state)
    refute Backfill.ready?(state)
    links(repo, "a", %{"provenance" => ["b"], "sibling" => ["b"]})
    assert run(state) === {:ok, :ready}
  end

  defp links(repo, id, links) do
    assert {1, _} =
             repo.update_all(from(n in LegacyNode, where: n.id == ^id), set: [links: links])
  end

  defp migrate(repo, n, module) do
    assert :ok =
             Ecto.Migrator.up(repo, 31_000_000_000_000 + n, module,
               log: false,
               migration_lock: false
             )
  end

  defp legacy(repo, id, type, links, opts \\ []) do
    row = %LegacyNode{
      id: id,
      type: type,
      links: links,
      data: %{"label" => "Elixir", "aliases" => ["BEAM"]},
      created_at: ~U[2025-01-01 00:00:00.000000Z]
    }

    repo.insert!(struct!(row, opts))
  end

  defp checkpoint(repo) do
    repo.one(
      from p in "copy_maintenance_backfill",
        where: p.tenant_id == "t1" and p.repo_id == "r1",
        select: {p.phase, p.cursor}
    )
  end

  defp advance_phase(state, phase) do
    Enum.reduce_while(1..10, nil, fn _, _ ->
      assert Backfill.step(opts(state)) === {:ok, :more}
      if elem(checkpoint(state.repo), 0) == phase, do: {:cont, nil}, else: {:halt, :ok}
    end)
  end

  defp run(state, size \\ 1) do
    Enum.reduce_while(1..50, nil, fn _, _ ->
      case Backfill.step(opts(state, size)) do
        {:ok, :more} -> {:cont, nil}
        result -> {:halt, result}
      end
    end)
  end

  defp opts(state, size \\ 1), do: [batch_size: size] ++ Map.to_list(state)
end
