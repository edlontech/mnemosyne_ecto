defmodule MnemosyneEcto.MaintenanceIdentityTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Intent
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Maintenance.Merge
  alias MnemosyneEcto.Maintenance.VectorCandidates
  alias MnemosyneEcto.Maintenance.Work

  test "identity reuses the existing vector and refuses an unobserved endpoint", %{state: s} do
    additions =
      for id <- ~w(a b),
          do: %Intent{
            id: id,
            description: id,
            created_at: DateTime.utc_now(),
            embedding: [1.0, 0.0, 0.0]
          }

    assert {:ok, _} = Backend.apply_changeset(%Changeset{additions: additions}, s)
    assert {:ok, [item], _} = Work.claim_work(:intents, 1, s)
    decision = %{survivor: "a", loser: "b"}
    assert {:error, :stale} = Merge.commit_merge(item, decision, s)
    assert {:ok, evidence, _} = VectorCandidates.candidates(item, [], s)
    assert {:ok, ^s} = Merge.commit_merge(evidence.item, decision, s)
    assert {:ok, nil, _} = Backend.get_node("b", s)

    assert {:ok, %Intent{description: "a", embedding: vector}, _} = Backend.get_node("a", s)
    assert vector == [1.0, 0.0, 0.0]

    assert {:ok, %{intents: 1}, _} = Work.pending(s)
  end
end
