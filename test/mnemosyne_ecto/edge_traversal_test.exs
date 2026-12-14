defmodule MnemosyneEcto.EdgeTraversalTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Tag
  alias MnemosyneEcto.Edges

  test "hydration and transfer probe both endpoint indexes in one read", %{
    state: state,
    repo: repo
  } do
    for id <- ~w(a b c d), do: insert_node(state, %{id: id})
    cs = %Changeset{links: [{"a", "b", :membership}, {"b", "c", :membership}]}
    assert {:ok, _} = Edges.apply_changeset(cs, state)
    ref = make_ref()
    owner = self()

    :telemetry.attach(
      ref,
      repo.config()[:telemetry_prefix] ++ [:query],
      fn _, _, %{query: query}, _ ->
        if query =~ "mnemosyne_edges" and query =~ "SELECT", do: send(owner, {ref, query})
      end,
      nil
    )

    try do
      assert {:ok, [b], _} = Edges.hydrate([%Tag{id: "b", label: "B"}], state)
      assert b.links.membership == MapSet.new(["a", "c"])
      assert {:ok, _} = Edges.transfer("b", "d", state)

      for _ <- 1..2 do
        assert_received {^ref, query}
        assert query =~ "UNION ALL"
      end

      refute_received {^ref, _}
    after
      :telemetry.detach(ref)
    end
  end
end
