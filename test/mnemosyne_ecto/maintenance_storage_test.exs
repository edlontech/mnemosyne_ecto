defmodule MnemosyneEcto.MaintenanceStorageTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.NodeQueries

  test "revision advances and rejections never rewrite vector rows", %{state: state, repo: repo} do
    %{id: id} = insert_node(state)
    subjects = NodeQueries.by_ids(NodeQueries.scoped(state), [id])
    forbid_node_updates(repo)

    assert {:ok, ^state} = Work.touch(:semantics, subjects, state)
    assert {:ok, [%{revision: 1} = item], ^state} = Work.claim_work(:semantics, 1, state)
    assert {:ok, ^state} = Work.complete_work(%{item | negative_digest: <<0, 255>>}, state)
    assert {:ok, ^state} = Work.touch(:semantics, subjects, state)
    assert {:ok, [%{revision: 2}], ^state} = Work.claim_work(:semantics, 1, state)
    assert {:error, :stale} = Work.complete_work(item, state)
  end

  test "an additive write advances the shared neighborhood just once", %{state: state} do
    graph =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "hub", label: "Topic"})
      |> Changeset.add_node(%Semantic{id: "a", proposition: "first", confidence: 1.0})
      |> Changeset.add_link("hub", "a", :membership)

    assert {:ok, _} = Backend.apply_changeset(graph, state)
    assert {:ok, [claimed], _} = Work.claim_work(:semantics, 1, state)

    addition =
      Changeset.new()
      |> Changeset.add_node(%Tag{id: "reuse", label: "topic"})
      |> Changeset.add_node(%Semantic{id: "b", proposition: "second", confidence: 1.0})
      |> Changeset.add_link("reuse", "b", :membership)

    assert {:ok, _} = Backend.apply_changeset(addition, state)
    assert {:error, :stale} = Work.complete_work(claimed, state)
    assert {:ok, items, _} = Work.claim_work(:semantics, 2, state)
    assert Map.new(items, &{&1.id, &1.revision}) == %{"a" => claimed.revision + 1, "b" => 1}
  end

  defp forbid_node_updates(MnemosyneEcto.TestRepo.Postgres = repo) do
    repo.query!("""
    CREATE FUNCTION reject_vector_update() RETURNS trigger LANGUAGE plpgsql
    AS $$ BEGIN RAISE EXCEPTION 'rewrote a vector row'; END $$
    """)

    repo.query!(
      "CREATE TRIGGER reject_vector_update BEFORE UPDATE ON mnemosyne_nodes FOR EACH ROW EXECUTE FUNCTION reject_vector_update()"
    )
  end

  defp forbid_node_updates(MnemosyneEcto.TestRepo.SQLite = repo) do
    repo.query!("""
    CREATE TEMP TRIGGER reject_vector_update BEFORE UPDATE ON mnemosyne_nodes
    BEGIN SELECT RAISE(ABORT, 'rewrote a vector row'); END
    """)
  end
end
