defmodule MnemosyneEcto.MaintenanceInvalidationTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias MnemosyneEcto.Edges
  alias MnemosyneEcto.Maintenance.Invalidation
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.TagKeys

  test "prompt changes propagate through tags to acronyms and facts in the same scope", %{
    state: s
  } do
    for id <- ~w(a z alone), do: insert_node(s, %{id: id})

    for {id, label} <- [
          {"middle", "Model Context Protocol"},
          {"short", "MCP"},
          {"private", "MCP"},
          {"other", "Berlin"}
        ] do
      insert_node(s, %{id: id, type: "tag", data: %{"label" => label}})

      if id == "private",
        do:
          insert_node_metadata(s, %{
            node_id: id,
            audience: :erlang.term_to_binary([{"acme", "eng"}])
          })

      assert {:ok, _} = TagKeys.index([%{id: id, label: label}], s)
    end

    assert {:ok, _} =
             Edges.apply_changeset(
               %Changeset{
                 links: [
                   {"a", "middle", :membership},
                   {"middle", "z", :membership},
                   {"alone", "middle", :sibling}
                 ]
               },
               s
             )

    assert {:ok, ^s} = Invalidation.changed(["a"], s)
    assert {:ok, %{semantics: 2, tags: 2, intents: 0}, ^s} = Work.pending(s)
    assert {:ok, tags, _} = Work.claim_work(:tags, 5, s)
    assert Enum.sort(Enum.map(tags, & &1.id)) == ["middle", "short"]
    assert {:ok, ^s} = Invalidation.changed(["short"], s)
    for tag <- tags, do: assert({:error, :stale} = Work.complete_work(tag, s))
  end

  test "a foreign repo cannot classify another repo's owner", %{state: s} do
    insert_node(s, %{id: "foreign", repo_id: "r2"})
    meta = Mnemosyne.NodeMetadata.new(audience: [{"acme", "eng"}])
    assert {:error, _} = MnemosyneEcto.Backend.update_metadata(%{"foreign" => meta}, s)

    assert {:ok, metadata, _} =
             MnemosyneEcto.Backend.get_metadata(["foreign"], %{s | repo_id: "r2"})

    assert metadata == %{}
  end

  test "intent revisions only wake their own audience and scope", %{state: s} do
    for id <- ~w(a b private foreign) do
      insert_node(s, %{id: id, type: "intent", repo_id: if(id == "foreign", do: "r2", else: "r1")})
    end

    insert_node_metadata(s, %{
      node_id: "private",
      audience: :erlang.term_to_binary([{"acme", "qa"}])
    })

    insert_node_metadata(s, %{node_id: "a", audience: :erlang.term_to_binary(:repo)})
    assert {:ok, ^s} = Invalidation.changed(["a"], s)
    assert {:ok, items, _} = Work.claim_work(:intents, 5, s)
    assert Enum.sort(Enum.map(items, & &1.id)) == ["a", "b"]
  end
end
