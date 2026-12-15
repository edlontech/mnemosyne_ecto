defmodule MnemosyneEcto.IndexedDecayTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.Decay
  alias MnemosyneEcto.Backend

  @config %Mnemosyne.Config{llm: %{}, embedding: %{}, value_function: %{params: %{}}}
  @old ~U[2020-01-01 00:00:00.000000Z]

  defp insert_fact(state, id, meta) do
    cs =
      Changeset.new()
      |> Changeset.add_node(%Semantic{id: id, proposition: id, confidence: 1.0})
      |> Changeset.put_metadata(id, meta)

    assert Backend.apply_changeset(cs, state) == {:ok, state}
  end

  defp run_decay(state, opts \\ []) do
    case Decay.decay([backend: {Backend, state}, config: @config] ++ opts) do
      {:ok, result, _} -> result
      {:error, reason} -> flunk(inspect(reason))
    end
  end

  test "a stale deadline is rechecked and renewed, then reward changes can expire it", %{
    state: state
  } do
    meta = NodeMetadata.new()
    insert_fact(state, "updated", meta)

    state.repo.update_all(from(d in "mnemosyne_decay", where: d.node_id == "updated"),
      set: [decay_at: 0]
    )

    assert %{checked: 1, deleted: 0} = run_decay(state)
    assert %{checked: 0} = run_decay(state)

    updates = %{"updated" => NodeMetadata.update_reward(meta, -1.0)}
    assert Backend.update_metadata(updates, state) == {:ok, state}

    assert %{deleted_ids: ["updated"]} = run_decay(state)
  end

  test "missing metadata, changed thresholds and unindexed migration seeds are revisited", %{
    state: state
  } do
    insert_fact(state, "missing", NodeMetadata.new())
    assert Backend.delete_metadata(["missing"], state) == {:ok, state}
    assert %{deleted_ids: ["missing"]} = run_decay(state)
    insert_fact(state, "seed", NodeMetadata.new())

    state.repo.update_all(from(d in "mnemosyne_decay", where: d.node_id == "seed"),
      set: [policy: "", decay_at: 0]
    )

    assert %{checked: 1, deleted: 0} = run_decay(state)
    assert %{checked: 0} = run_decay(state)
    assert %{deleted_ids: ["seed"]} = run_decay(state, threshold: 0.4)
  end

  test "the cursor seeks past ties without skipping the lookahead row", %{state: state} do
    for id <- ~W(a b c), do: insert_fact(state, id, NodeMetadata.new(created_at: @old))
    assert %{deleted_ids: ["a"], cursor: first} = run_decay(state, batch_size: 1)
    assert is_binary(first)
    insert_fact(state, "0", NodeMetadata.new(created_at: @old))
    assert %{deleted_ids: ["b"], cursor: second} = run_decay(state, batch_size: 1, cursor: first)
    assert is_binary(second) and second != first
    assert %{deleted_ids: ["c"], cursor: nil} = run_decay(state, cursor: second)
    assert %{deleted_ids: ["0"]} = run_decay(state)
  end

  test "only due IDs in this scope are visited, with one bounded page per call", %{state: state} do
    for id <- ~W(a b c), do: insert_fact(state, id, NodeMetadata.new(created_at: @old))
    insert_fact(%{state | repo_id: "other"}, "elsewhere", NodeMetadata.new(created_at: @old))
    insert_fact(state, "new", NodeMetadata.new())
    assert Backend.record_access(["c"], DateTime.utc_now(), state) == {:ok, state}
    assert %{checked: 1, deleted: 1, more?: true} = run_decay(state, batch_size: 1)
    assert %{checked: 1, deleted: 1, more?: false} = run_decay(state, batch_size: 1)
    assert %{checked: 0, deleted: 0} = run_decay(state)
    assert match?({:ok, %Semantic{}, _}, Backend.get_node("c", state))

    assert match?(
             {:ok, %Semantic{}, _},
             Backend.get_node("elsewhere", %{state | repo_id: "other"})
           )
  end
end
