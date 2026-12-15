defmodule MnemosyneEcto.MaintenanceMergeTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.IngestionReceipt
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Maintenance.Merge
  alias MnemosyneEcto.Maintenance.TagCandidates
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.TagKeys

  @audience [{"org", "eng"}]
  @decision %{
    survivor: "keep",
    loser: "drop",
    label: "Feature Flag",
    aliases: ["FF", "Feature Flags", "Toggle"]
  }
  @tables ~w(nodes edges node_metadata node_maintenance tag_keys maintenance_work ingestions)

  setup %{repo: repo} do
    :ok = Sandbox.checkout(repo)
    id = Ecto.UUID.generate()
    {:ok, state} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    {:ok, state: state}
  end

  test "rollback_between_update_and_delete", %{state: s} do
    seed(s)
    {item, _claimed} = evidence("drop", s)
    {:ok, stored, ^s} = Backend.get_ingestion("source", s)
    before = snapshot(s)

    for {timing, row, id} <- [{"AFTER UPDATE", "NEW", "keep"}, {"BEFORE DELETE", "OLD", "drop"}] do
      cleanup = inject_failure(s, timing, row, id)
      assert {:error, reason} = Merge.commit_merge(item, @decision, s)
      refute reason == :stale
      assert snapshot(s) == before
      cleanup.()
    end

    assert {:ok, ^s} = Merge.commit_merge(item, @decision, s)
    merged = snapshot(s)
    assert {:error, :stale} = Merge.commit_merge(item, @decision, s)
    assert snapshot(s) == merged

    assert {:ok, nil, ^s} = Backend.get_node("drop", s)
    assert {:ok, %Tag{label: "Feature Flag"} = keep, ^s} = Backend.get_node("keep", s)
    assert Enum.sort(keep.aliases) == ["FF", "Feature Flags", "Toggle"]
    assert keep.links.membership == MapSet.new(~w(f_both f_drop f_keep))
    assert keep.links.hierarchical == MapSet.new(["parent"])
    assert keep.links.sibling == MapSet.new()
    assert {:ok, %Semantic{links: %{membership: members}}, ^s} = Backend.get_node("f_drop", s)
    assert members == MapSet.new(["keep"])
    assert {:ok, %Tag{links: %{hierarchical: parents}}, ^s} = Backend.get_node("parent", s)
    assert parents == MapSet.new(["keep"])

    assert {:ok, %{"keep" => meta} = metadata, ^s} = Backend.get_metadata(["keep", "drop"], s)
    assert Map.keys(metadata) == ["keep"]
    assert meta.audience == @audience
    assert {meta.access_count, meta.cumulative_reward, meta.reward_count} == {5, 1.5, 2}
    assert DateTime.compare(meta.created_at, ~U[2024-01-01 00:00:00Z]) == :eq
    assert DateTime.compare(meta.last_accessed_at, ~U[2024-04-01 00:00:00Z]) == :eq
    assert meta.custom == %{"shared" => "keep", "kept" => 1, "dropped" => 2}

    assert {:ok, owners, ^s} = TagKeys.owners(["Feature Flags", "Toggle", "FF"], @audience, s)
    assert owners == %{"feature flags" => "keep", "toggle" => "keep", "ff" => "keep"}
    assert {:ok, ^stored, ^s} = Backend.get_ingestion("source", s)
    assert "drop" in stored.receipt.node_ids
  end

  for change <- [:loser_edited, :evidence_edited, :loser_forgotten] do
    test "loser_changed_or_forgotten_during_model_call: #{change}", %{state: s} do
      seed(s)
      {item, _claimed} = evidence("keep", s)
      assert {:ok, ^s} = change(unquote(change), s)
      before = snapshot(s)

      assert {:error, :stale} = Merge.commit_merge(item, @decision, s)
      assert snapshot(s) == before
      assert {:ok, tags, ^s} = Work.claim_work(:tags, 5, s)
      assert Enum.find(tags, &(&1.id == "keep")).revision > item.revision
    end
  end

  for subject <- ["keep", "drop"] do
    test "a merge acknowledging the #{subject} generation keeps the winner pending and wakes drained facts",
         %{state: s} do
      seed(s)
      assert {:ok, facts, ^s} = Work.claim_work(:semantics, 5, s)
      for fact <- facts, do: assert({:ok, ^s} = Work.complete_work(fact, s))
      assert {:ok, %{semantics: 0}, ^s} = Work.pending(s)
      {item, claimed} = evidence(unquote(subject), s)

      assert {:ok, ^s} = Merge.commit_merge(item, @decision, s)
      assert {:error, :stale} = Work.complete_work(item, s)
      assert {:ok, tags, ^s} = Work.claim_work(:tags, 5, s)
      assert [winner] = Enum.filter(tags, &(&1.id in ["keep", "drop"]))
      assert winner.id == "keep"
      assert winner.revision > claimed["keep"].revision
      assert {:ok, woken, ^s} = Work.claim_work(:semantics, 5, s)
      assert woken |> Enum.map(& &1.id) |> Enum.sort() == ~w(f_both f_drop f_keep)
    end
  end

  defp seed(s) do
    now = DateTime.utc_now()

    tags = [
      %Tag{id: "keep", label: "Feature Flag", aliases: ["FF"], created_at: now},
      %Tag{id: "drop", label: "Feature Flags", aliases: ["Toggle"], created_at: now},
      %Tag{id: "parent", label: "Release", created_at: now}
    ]

    facts =
      for id <- ~w(f_keep f_drop f_both),
          do: %Semantic{id: id, proposition: id, confidence: 1.0, created_at: now}

    shared = NodeMetadata.new(audience: @audience)

    metadata =
      (tags ++ facts)
      |> Map.new(&{&1.id, shared})
      |> Map.merge(%{
        "keep" =>
          NodeMetadata.new(
            audience: @audience,
            created_at: ~U[2024-02-01 00:00:00.000000Z],
            last_accessed_at: ~U[2024-03-01 00:00:00.000000Z],
            access_count: 2,
            cumulative_reward: 1.0,
            reward_count: 1,
            custom: %{"shared" => "keep", "kept" => 1}
          ),
        "drop" =>
          NodeMetadata.new(
            audience: @audience,
            created_at: ~U[2024-01-01 00:00:00.000000Z],
            last_accessed_at: ~U[2024-04-01 00:00:00.000000Z],
            access_count: 3,
            cumulative_reward: 0.5,
            reward_count: 1,
            custom: %{"shared" => "drop", "dropped" => 2}
          )
      })

    cs = %Changeset{
      additions: tags ++ facts,
      links: [
        {"f_keep", "keep", :membership},
        {"f_drop", "drop", :membership},
        {"f_both", "keep", :membership},
        {"f_both", "drop", :membership},
        {"drop", "parent", :hierarchical},
        {"keep", "drop", :sibling}
      ],
      metadata: metadata
    }

    ids = Enum.map(cs.additions, & &1.id)

    record = %{
      source_id: "source",
      payload_digest: <<1>>,
      fingerprint_version: 1,
      audience: @audience,
      receipt: %IngestionReceipt{
        source_id: "source",
        node_ids: ids,
        stored_at: DateTime.utc_now()
      }
    }

    assert {:ok, :inserted, %{node_ids: ^ids}, ^s} = Backend.commit_ingestion(record, cs, s)
  end

  defp evidence(subject, s) do
    assert {:ok, items, ^s} = Work.claim_work(:tags, 5, s)
    item = Enum.find(items, &(&1.id == subject))
    assert {:ok, %{item: item}, ^s} = TagCandidates.candidates(item, [], s)
    assert %{"keep" => _, "drop" => _, "f_keep" => _, "f_drop" => _} = item.dependencies
    {item, Map.new(items, &{&1.id, &1})}
  end

  defp change(:loser_edited, s) do
    edit = %Tag{
      id: "drop",
      label: "Feature Flags",
      aliases: ["Toggle", "Switch"],
      created_at: DateTime.utc_now()
    }

    Backend.apply_changeset(Changeset.add_node(Changeset.new(), edit), s)
  end

  defp change(:evidence_edited, s) do
    Changeset.new()
    |> Changeset.add_node(%Semantic{
      id: "f_drop",
      proposition: "edited",
      confidence: 1.0,
      created_at: DateTime.utc_now()
    })
    |> Changeset.add_link("f_drop", "drop", :membership)
    |> Backend.apply_changeset(s)
  end

  defp change(:loser_forgotten, s), do: Backend.delete_nodes(["drop"], s)

  # Every scoped row the merge may touch, including leases, owners and receipts.
  defp snapshot(s) do
    Map.new(@tables, fn table ->
      sql = "SELECT * FROM #{s.prefix}#{table} WHERE tenant_id = '#{s.tenant_id}'"
      {table, Enum.sort(s.repo.query!(sql).rows)}
    end)
  end

  # The trigger lives in the sandbox transaction and is dropped before the retry.
  defp inject_failure(%{adapter: Adapter.Postgres} = s, timing, row, id) do
    s.repo.query!("""
    CREATE FUNCTION merge_test_fail() RETURNS trigger LANGUAGE plpgsql
    AS $$ BEGIN RAISE EXCEPTION 'injected merge failure'; END $$
    """)

    s.repo.query!("""
    CREATE TRIGGER merge_test_fail #{timing} ON #{s.prefix}nodes FOR EACH ROW
    WHEN (#{row}.id = '#{id}') EXECUTE FUNCTION merge_test_fail()
    """)

    fn -> s.repo.query!("DROP FUNCTION merge_test_fail() CASCADE") end
  end

  defp inject_failure(%{adapter: Adapter.SQLite} = s, timing, row, id) do
    s.repo.query!("""
    CREATE TEMP TRIGGER merge_test_fail #{timing} ON #{s.prefix}nodes FOR EACH ROW
    WHEN #{row}.id = '#{id}' BEGIN SELECT RAISE(ABORT, 'injected merge failure'); END
    """)

    fn -> s.repo.query!("DROP TRIGGER temp.merge_test_fail") end
  end
end
