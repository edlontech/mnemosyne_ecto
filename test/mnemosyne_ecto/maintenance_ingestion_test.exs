defmodule MnemosyneEcto.MaintenanceIngestionTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  import Ecto.Query

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Errors.Framework.StorageError
  alias Mnemosyne.Errors.Invalid.IngestionError
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.IngestionReceipt
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.TagKeys

  setup %{repo: repo} = context do
    unless context[:race], do: :ok = Sandbox.checkout(repo)
    id = Ecto.UUID.generate()
    {:ok, state} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    {:ok, state: state}
  end

  @tag :race
  test "concurrent_labels_keep_authoritative_receipts", %{repo: repo, state: s} do
    parent = self()
    audience = [{"org", "eng"}]

    contenders =
      for label <- ["Feature-Flag", "feature_flag"] do
        fact = %Semantic{
          id: Ecto.UUID.generate(),
          proposition: label,
          confidence: 1.0,
          created_at: DateTime.utc_now()
        }

        tag = %Tag{
          id: Ecto.UUID.generate(),
          label: label,
          aliases: ["FF"],
          created_at: DateTime.utc_now()
        }

        meta = NodeMetadata.new(audience: audience, access_count: 1)

        cs = %Changeset{
          additions: [fact, tag],
          links: [{fact.id, tag.id, :membership}],
          metadata: %{tag.id => meta, fact.id => meta}
        }

        {record(label, [tag.id, fact.id], audience), cs}
      end

    on_exit(fn ->
      Sandbox.unboxed_run(repo, fn ->
        for {record, _} <- contenders, do: Backend.delete_ingestion(record.source_id, s)
        Backend.delete_nodes(Enum.flat_map(contenders, fn {r, _} -> r.receipt.node_ids end), s)

        repo.delete_all(
          from p in "mnemosyne_maintenance_backfill", where: p.tenant_id == ^s.tenant_id
        )
      end)
    end)

    tasks =
      for {record, cs} <- contenders do
        Task.async(fn ->
          Sandbox.unboxed_run(repo, fn ->
            send(parent, {:ready, self()})
            assert_receive :go, 5_000
            Backend.commit_ingestion(record, cs, s)
          end)
        end)
      end

    for %{pid: pid} <- tasks, do: assert_receive({:ready, ^pid}, 5_000)
    for task <- tasks, do: send(task.pid, :go)
    results = Task.await_many(tasks, 15_000)

    Sandbox.unboxed_run(repo, fn ->
      assert {:ok, [%Tag{id: owner, links: links}], ^s} = Backend.get_nodes_by_type([:tag], s)

      assert {:ok, %{"feature flag" => ^owner, "ff" => ^owner}, ^s} =
               TagKeys.owners(["feature flag", "ff"], audience, s)

      assert links.membership == MapSet.new(contenders, fn {_, cs} -> hd(cs.additions).id end)
      tag_ids = for {r, _} <- contenders, do: hd(r.receipt.node_ids)
      assert {:ok, metadata, ^s} = Backend.get_metadata(tag_ids, s)
      assert Map.keys(metadata) == [owner]
      assert metadata[owner].access_count == 2

      assert {:ok, [leased], _} = Work.claim_work(:tags, 1, s)

      for {{record, cs}, result} <- Enum.zip(contenders, results) do
        [tag, fact] = record.receipt.node_ids
        expected = %{record.receipt | node_ids: if(tag == owner, do: [tag, fact], else: [fact])}
        assert {:ok, :inserted, ^expected, ^s} = result
        assert {:ok, :existing, ^expected, ^s} = Backend.commit_ingestion(record, cs, s)

        assert {:error, %IngestionError{reason: :source_conflict}} =
                 Backend.commit_ingestion(%{record | payload_digest: <<2>>}, cs, s)
      end

      assert {:ok, _} = Work.complete_work(leased, s)
    end)
  end

  test "first classification moves alias ownership before mixed audience reuse", %{state: s} do
    private = [{"org", "private"}]
    tag = %Tag{id: "owner", label: "Feature Flag", aliases: ["FF"]}
    assert {:ok, _} = Backend.apply_changeset(Changeset.add_node(Changeset.new(), tag), s)
    meta = NodeMetadata.new(audience: private, access_count: 2)
    assert {:ok, _} = Backend.update_metadata(%{tag.id => meta}, s)
    assert {:ok, %{"ff" => "owner"}, _} = TagKeys.owners(["ff"], private, s)

    cs =
      Changeset.new()
      |> Changeset.add_node(tag)
      |> Changeset.add_node(%Tag{id: "public", label: "ff"})
      |> Changeset.add_node(%Tag{id: "replaced", label: "ff"})
      |> Changeset.put_metadata("replaced", meta)

    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, %Tag{label: "Feature Flag"}, _} = Backend.get_node("owner", s)
    assert {:ok, nil, _} = Backend.get_node("replaced", s)
    assert {:ok, %{"owner" => %{access_count: 4}}, _} = Backend.get_metadata(["owner"], s)
    assert {:ok, %{"ff" => "public"}, _} = TagKeys.owners(["ff"], nil, s)
  end

  test "long_label_wakes_existing_acronym", %{state: s} do
    short = %Tag{id: "short", label: "MCP"}
    long = %Tag{id: "long", label: "Model Context Protocol"}

    for {first, second} <- [{short, long}, {long, short}] do
      assert {:ok, _} = Backend.apply_changeset(Changeset.add_node(Changeset.new(), first), s)
      assert {:ok, [item], _} = Work.claim_work(:tags, 1, s)
      assert {:ok, _} = Work.complete_work(item, s)
      assert {:ok, _} = Backend.apply_changeset(Changeset.add_node(Changeset.new(), second), s)
      assert {:ok, items, _} = Work.claim_work(:tags, 3, s)
      assert Enum.sort(Enum.map(items, & &1.id)) == ["long", "short"]
      assert Enum.find(items, &(&1.id == first.id)).revision > item.revision
      assert {:ok, _} = Backend.delete_nodes([second.id], s)
      for old <- items, do: assert({:error, :stale} = Work.complete_work(old, s))
      assert {:ok, [next], _} = Work.claim_work(:tags, 2, s)
      assert next.id == first.id
      assert {:ok, owners, _} = TagKeys.owners([second.label], nil, s)
      assert owners == %{}
      assert {:ok, _} = Backend.delete_nodes([first.id], s)
    end
  end

  test "unchanged snapshots, exact reuse and access metadata leave leases and completed work alone",
       %{state: s} do
    cs =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "tag", label: "Data Base", aliases: ["DB"]})
      |> Changeset.add_node(%Semantic{
        id: "fact",
        proposition: "original",
        confidence: 1.0,
        embedding: [0.1, 0.2, 0.3]
      })
      |> Changeset.add_link("tag", "fact", :membership)

    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, [tag], _} = Work.claim_work(:tags, 1, s)
    assert {:ok, [fact], _} = Work.claim_work(:semantics, 1, s)
    assert {:ok, _} = Work.complete_work(fact, s)
    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, _} = Backend.update_metadata(%{"fact" => NodeMetadata.new(access_count: 7)}, s)

    reused =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "alias", label: "db"})
      |> Changeset.add_link("fact", "alias", :membership)
      |> Changeset.put_metadata("alias", NodeMetadata.new(access_count: 1))

    assert {:ok, :inserted, %{node_ids: []}, _} =
             Backend.commit_ingestion(record("alias", ["alias"], nil), reused, s)

    assert {:ok, _} = Work.complete_work(tag, s)
    assert {:ok, %{tags: 0, semantics: 0}, _} = Work.pending(s)
  end

  test "link only, prompt edit, snapshot removal and forget invalidate both neighborhoods", %{
    state: s
  } do
    fact = %Semantic{id: "fact", proposition: "original", confidence: 1.0}
    tag = %Tag{id: "tag", label: "Data Base"}
    cs = Changeset.new() |> Changeset.add_node(tag) |> Changeset.add_node(fact)
    assert {:ok, _} = Backend.apply_changeset(cs, s)
    link = Changeset.add_link(Changeset.new(), "fact", "tag", :membership)
    edit = Changeset.add_node(link, %{fact | proposition: "edited"})
    unlink = Changeset.add_node(Changeset.new(), tag)

    for change <- [link, edit, unlink, link] do
      assert {:ok, [leased], _} = Work.claim_work(:tags, 1, s)
      assert {:ok, [other], _} = Work.claim_work(:semantics, 1, s)
      assert {:ok, _} = Backend.apply_changeset(change, s)
      assert {:error, :stale} = Work.complete_work(leased, s)
      assert {:error, :stale} = Work.complete_work(other, s)
    end

    assert {:ok, [leased], _} = Work.claim_work(:tags, 1, s)
    assert {:ok, _} = Backend.delete_nodes(["fact"], s)
    assert {:error, :stale} = Work.complete_work(leased, s)
    assert {:ok, %{tags: 1, semantics: 0}, _} = Work.pending(s)
  end

  test "a newly classified owner cannot absorb a public addition in the same write", %{state: s} do
    original = Changeset.add_node(Changeset.new(), %Tag{id: "owner", label: "Data Base"})
    assert {:ok, _} = Backend.apply_changeset(original, s)
    private = [{"org", "private"}]

    cs =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "new", label: "data_base"})
      |> Changeset.put_metadata("owner", NodeMetadata.new(audience: private))
      |> Changeset.put_metadata("new", NodeMetadata.new(access_count: 7))

    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, %{"data base" => "new"}, _} = TagKeys.owners(["data-base"], :repo, s)
    assert {:ok, %{"data base" => "owner"}, _} = TagKeys.owners(["data-base"], private, s)

    assert {:ok, %{"owner" => %{access_count: 0}, "new" => %{access_count: 7}}, _} =
             Backend.get_metadata(["owner", "new"], s)
  end

  test "receipt failure after key election rolls back owners, edges, metadata and work", %{
    state: s
  } do
    cs =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "tag", label: "Data Base"})
      |> Changeset.add_node(%Semantic{id: "fact", proposition: "original", confidence: 1.0})
      |> Changeset.add_link("tag", "fact", :membership)
      |> Changeset.put_metadata("tag", NodeMetadata.new(access_count: 7))

    invalid = %{record("broken", ["tag", "fact"], nil) | payload_digest: nil}

    assert {:error, %StorageError{operation: :commit_ingestion}} =
             Backend.commit_ingestion(invalid, cs, s)

    assert {:ok, nil, _} = Backend.get_ingestion("broken", s)
    assert {:ok, nil, _} = Backend.get_node("tag", s)
    assert {:ok, nil, _} = Backend.get_node("fact", s)
    assert {:ok, metadata, _} = Backend.get_metadata(["tag"], s)
    assert metadata == %{}
    assert {:ok, owners, _} = TagKeys.owners(["data-base"], nil, s)
    assert owners == %{}
    assert {:ok, %{tags: 0, semantics: 0}, _} = Work.pending(s)
  end

  test "raw rename and new ownership in one changeset use the final labels", %{state: s} do
    original = %Tag{id: "owner", label: "Data Base", aliases: ["DB"]}
    assert {:ok, _} = Backend.apply_changeset(Changeset.add_node(Changeset.new(), original), s)

    cs =
      Changeset.new()
      |> Changeset.add_node(%{original | label: "Storage", aliases: []})
      |> Changeset.add_node(%Tag{id: "replacement", label: "DB"})
      |> Changeset.add_node(%Tag{id: "absorbed", label: "STORAGE"})

    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, %Tag{label: "Storage"}, _} = Backend.get_node("owner", s)
    assert {:ok, %Tag{label: "DB"}, _} = Backend.get_node("replacement", s)
    assert {:ok, nil, _} = Backend.get_node("absorbed", s)
  end

  defp record(source, ids, audience) do
    %{
      source_id: source,
      payload_digest: <<1>>,
      fingerprint_version: 1,
      audience: audience,
      receipt: %IngestionReceipt{source_id: source, node_ids: ids, stored_at: DateTime.utc_now()}
    }
  end
end
