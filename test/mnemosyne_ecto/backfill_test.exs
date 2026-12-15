defmodule MnemosyneEcto.BackfillTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias MnemosyneEcto.Backfill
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

  test "fresh scopes need no work", %{state: state} do
    assert Backfill.step(opts(state)) == {:ok, :done}
    assert Backfill.run(opts(state)) == :ok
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

    assert {:ok, {:more, cursor}} = Backfill.step(opts(state))
    assert {:ok, _} = JSON.decode(cursor)

    assert {:error, :invalid_cursor} =
             Backfill.step([cursor: cursor] ++ opts(%{state | repo_id: "r2"}))

    assert {:error, :invalid_cursor} = Backfill.step([cursor: cursor <> "!"] ++ opts(state))

    final =
      Enum.reduce_while(1..30, cursor, fn _, previous ->
        args = [cursor: previous] ++ opts(state, 2)
        result = Backfill.step(args)
        assert Backfill.step(args) == result

        case result do
          {:ok, {:more, next}} -> {:cont, JSON.decode!(JSON.encode!(next))}
          {:ok, :done} -> {:halt, :done}
        end
      end)

    assert final == :done

    assert repo.all(from e in "copy_edges", select: {e.node_a, e.node_b, e.type}) == [
             {"A", "z", "membership"}
           ]

    assert TagKeys.owners(["Elixir"], nil, state) === %{"elixir" => "z"}
    assert :ok = Backfill.run(opts(state))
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
    assert {:ok, {:more, saved}} = Backfill.step(opts(state, 2))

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

      assert {:error, {:invalid_edge, ^reason, "c", ^type, ^dst}} =
               Backfill.step([cursor: saved] ++ opts(state))

      assert repo.aggregate("copy_edges", :count) == 0
    end

    links(repo, "a", %{"membership" => ["c"]})
    links(repo, "c", %{"membership" => ["a"]})
    links(repo, "f", %{})
    assert :ok = Backfill.run([cursor: saved] ++ opts(state))
    assert repo.aggregate("copy_nodes", :count) == 6
    assert repo.aggregate("copy_node_metadata", :count) == 2

    assert repo.all(
             from k in "copy_tag_keys",
               where: k.kind == "label",
               order_by: k.node_id,
               select: k.node_id
           ) == ["b", "c"]

    assert TagKeys.owners(["Elixir", "Beam"], nil, state) === %{"elixir" => "c", "beam" => "c"}

    assert repo.all(from e in "copy_edges", select: {e.node_a, e.node_b, e.type}) == [
             {"a", "c", "membership"}
           ]
  end

  test "verification detects receipt and metadata drift", %{state: state, repo: repo} do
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
    assert {:ok, {:more, cursor}} = Backfill.step(opts(state))
    assert {:ok, {:more, cursor}} = Backfill.step([cursor: cursor] ++ opts(state))
    row = from i in receipts, where: i.source_id == "a"
    repo.update_all(row, set: [node_ids: ["fact", "historical"]])
    assert {:error, :source_changed} = Backfill.run([cursor: cursor] ++ opts(state))
    repo.update_all(row, set: [node_ids: ["historical", "fact"]])
    assert {:ok, {:more, cursor}} = Backfill.step(opts(state, 10))
    assert {:ok, {:more, cursor}} = Backfill.step([cursor: cursor] ++ opts(state, 10))
    repo.update_all("copy_node_metadata", set: [tenant_id: "other"])
    assert {:error, :source_changed} = Backfill.run([cursor: cursor] ++ opts(state))
    repo.update_all("copy_node_metadata", set: [tenant_id: "t1"])
    assert :ok = Backfill.run(opts(state))
    assert repo.all(from i in receipts, order_by: i.source_id) == before
  end

  test "replayed pages keep expansion in SQL", %{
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

    event = repo.config()[:telemetry_prefix] ++ [:query]
    ref = make_ref()
    :ok = :telemetry.attach(ref, event, &__MODULE__.capture/4, {self(), ref})

    try do
      assert {:ok, {:more, cursor}} = Backfill.step(opts(state))
      assert {:ok, {:more, ^cursor}} = Backfill.step(opts(state))
      assert repo.aggregate("copy_edges", :count) == 100
      assert :ok = Backfill.run([cursor: cursor] ++ opts(state, 101))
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
    # Finish the edge and key phases, then corrupt the result before verification.
    cursor =
      Enum.reduce(1..4, nil, fn _, cursor ->
        assert {:ok, {:more, next}} = Backfill.step([cursor: cursor] ++ opts(state, 2))
        next
      end)

    repo.update_all("copy_edges", set: [type: "sibling"])

    assert {:error, {:edge_mismatch, ["missing", "a", "provenance", "b"]}} =
             Backfill.step([cursor: cursor] ++ opts(state))

    repo.insert_all("copy_edges", [
      %{tenant_id: "t1", repo_id: "r1", node_a: "a", node_b: "b", type: "provenance"}
    ])

    assert {:error, {:edge_mismatch, ["unexpected", "a", "sibling", "b"]}} =
             Backfill.run(opts(state))

    links(repo, "a", %{"provenance" => ["b"], "sibling" => ["b"]})
    links(repo, "b", %{"provenance" => ["a"], "sibling" => ["a"]})
    assert :ok = Backfill.run(opts(state))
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

  defp opts(state, size \\ 1), do: [batch_size: size] ++ Map.to_list(state)
end
