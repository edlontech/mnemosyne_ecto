defmodule MnemosyneEcto.VectorCandidatesTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Similarity
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Maintenance.VectorCandidates

  @protected [{"acme", "eng"}]
  @nodes "mnemosyne_nodes"

  defp item(operation, id) do
    %{
      id: id,
      operation: operation,
      revision: 1,
      lease_token: "token",
      leased_until: 0,
      dependencies: %{},
      negative_digest: nil
    }
  end

  defp node!(state, id, type, embedding, audience, overrides \\ %{}) do
    data =
      if type == "intent", do: %{"description" => id}, else: %{"proposition" => id}

    attrs = Map.merge(%{id: id, type: type, embedding: embedding, data: data}, overrides)
    insert_node(state, attrs)

    insert_node_metadata(state, %{
      tenant_id: Map.get(overrides, :tenant_id, "t1"),
      node_id: id,
      audience: audience && :erlang.term_to_binary(audience, [:deterministic])
    })

    {id, embedding}
  end

  # Rows are stored canonically, so the ID order decides which endpoint is which.
  defp edges!(state, type, pairs) do
    rows =
      for {x, y} <- pairs do
        [a, b] = Enum.sort([x, y])
        %{tenant_id: "t1", repo_id: "r1", node_a: a, node_b: b, type: type}
      end

    state.repo.insert_all("mnemosyne_edges", rows)
  end

  defp revise!(state, id, revision, digest) do
    source = "#{state.prefix}node_maintenance"

    state.repo.insert_all(source, [
      %{tenant_id: state.tenant_id, repo_id: state.repo_id, node_id: id, revision: revision}
    ])

    from(r in source,
      where: r.node_id == ^id,
      update: [set: [negative_digest: type(^digest, :binary)]]
    )
    |> state.repo.update_all([])
  end

  defp query_rows(repo, fun) do
    ref = make_ref()
    test = self()

    :telemetry.attach(
      ref,
      repo.config()[:telemetry_prefix] ++ [:query],
      fn _event, _measurements, %{result: {:ok, %{num_rows: rows}}}, _config ->
        send(test, {ref, rows})
      end,
      nil
    )

    result =
      try do
        fun.()
      after
        :telemetry.detach(ref)
      end

    rows =
      Stream.repeatedly(fn -> receive do: ({^ref, rows} -> rows), after: (0 -> nil) end)
      |> Enum.take_while(& &1)

    {result, rows}
  end

  # Takes the winner, deletes it and asks again, so every eligible neighbor
  # must surface in core order and no decoy ever does.
  defp drain(state, operation, subject, opts) do
    Stream.repeatedly(fn ->
      assert {:ok, %{candidates: candidates}, ^state} =
               VectorCandidates.candidates(item(operation, subject), opts, state)

      case candidates do
        [] ->
          nil

        [%{id: id, score: score}] ->
          state.repo.delete_all(from(n in @nodes, where: n.id == ^id))
          {id, score}
      end
    end)
    |> Enum.take_while(& &1)
  end

  defp core_order({_id, subject}, eligible, qualifies? \\ fn _score -> true end) do
    for({id, embedding} <- eligible, do: {id, Similarity.cosine_similarity(subject, embedding)})
    |> Enum.filter(fn {_id, score} -> qualifies?.(score) end)
    |> Enum.sort_by(fn {id, score} -> {-score, id} end)
  end

  defp assert_ranked(actual, expected) do
    assert Enum.map(actual, &elem(&1, 0)) == Enum.map(expected, &elem(&1, 0))

    for {{_, score}, {_, exact}} <- Enum.zip(actual, expected),
        do: assert_in_delta(score, exact, 1.0e-6)
  end

  test "eligible_neighbor_beats_global_decoys", %{state: state} do
    best = [1.0, 0.0, 0.0]

    intent = node!(state, "i-m", "intent", best, @protected)

    eligible =
      for {id, embedding} <- [
            {"i-near", [0.8, 0.6, 0.0]},
            {"i-mid", [0.6, 0.8, 0.0]},
            {"i-far", [0.0, 1.0, 0.0]}
          ],
          do: node!(state, id, "intent", embedding, @protected)

    for n <- 1..12, do: node!(state, "i-aud-#{n}", "intent", best, nil)
    node!(state, "i-aud-repo", "intent", best, :repo)
    node!(state, "i-type", "semantic", best, @protected)
    node!(state, "i-missing", "intent", nil, @protected)
    node!(state, "i-repo", "intent", best, @protected, %{repo_id: "r2"})
    node!(state, "i-tenant", "intent", best, @protected, %{tenant_id: "t2"})

    assert_ranked(drain(state, :intents, "i-m", []), core_order(intent, eligible))

    fact = node!(state, "m-fact", "semantic", best, @protected)
    for id <- ~w(a-tag z-tag n-tag), do: node!(state, id, "tag", nil, @protected)
    node!(state, "e-tag", "tag", nil, nil)
    node!(state, "r-hub", "intent", nil, @protected)

    peers =
      for {id, embedding} <- [
            {"A-peer", [0.6, 0.8, 0.0]},
            {"b-peer", [0.8, 0.6, 0.0]},
            {"c-peer", [0.7, 0.7, 0.0]},
            {"y-peer", [0.75, 0.66, 0.0]},
            {"zz-peer", [0.9, 0.1, 0.0]},
            {"low-peer", [0.0, 1.0, 0.0]}
          ],
          do: node!(state, id, "semantic", embedding, @protected)

    node!(state, "d-offaud", "semantic", best, nil)
    node!(state, "g-offtag", "semantic", best, @protected)
    node!(state, "h-unshared", "semantic", best, @protected)
    node!(state, "j-intent", "intent", best, @protected)
    node!(state, "k-missing", "semantic", nil, @protected)
    node!(state, "p-provenance", "semantic", best, @protected)
    node!(state, "q-viahub", "semantic", best, @protected)

    # m-fact is node_b toward a-tag and node_a toward z-tag; A-peer and y-peer
    # are node_a toward their tag, the others node_b. b-peer shares both tags.
    edges!(state, "membership", [
      {"m-fact", "a-tag"},
      {"m-fact", "z-tag"},
      {"m-fact", "e-tag"},
      {"m-fact", "r-hub"},
      {"a-tag", "A-peer"},
      {"a-tag", "b-peer"},
      {"a-tag", "c-peer"},
      {"a-tag", "low-peer"},
      {"z-tag", "b-peer"},
      {"z-tag", "y-peer"},
      {"z-tag", "zz-peer"},
      {"a-tag", "d-offaud"},
      {"a-tag", "j-intent"},
      {"a-tag", "k-missing"},
      {"e-tag", "g-offtag"},
      {"n-tag", "h-unshared"},
      {"r-hub", "q-viahub"}
    ])

    edges!(state, "provenance", [{"a-tag", "p-provenance"}])

    threshold = 0.5
    expected = core_order(fact, peers, &(&1 > threshold))
    assert length(expected) == 5

    assert_ranked(drain(state, :semantics, "m-fact", threshold: threshold), expected)
  end

  test "zero_vectors_ties_and_threshold_match_core", %{state: state} do
    zero = node!(state, "z-m", "intent", [1.0, 0.0, 0.0], @protected)

    zeros =
      for {id, embedding} <- [
            {"z-zero", [0.0, 0.0, 0.0]},
            {"z-pos", [0.1, 1.0, 0.0]},
            {"z-neg", [-1.0, 0.0, 0.0]}
          ],
          do: node!(state, id, "intent", embedding, @protected)

    assert_ranked(drain(state, :intents, "z-m", []), core_order(zero, zeros))

    ops = [{"acme", "ops"}]
    tie = node!(state, "t-m", "intent", [0.0, 1.0, 0.0], ops)
    later = node!(state, "t-b", "intent", [0.0, 2.0, 0.0], ops)
    earlier = node!(state, "t-a", "intent", [0.0, 1.0, 0.0], ops)

    assert [{"t-a", 1.0}, {"t-b", 1.0}] = expected = core_order(tie, [later, earlier])
    assert_ranked(drain(state, :intents, "t-m", []), expected)

    blank = [{"acme", "blank"}]
    node!(state, "s-m", "intent", [0.0, 0.0, 0.0], blank)
    node!(state, "s-other", "intent", [1.0, 0.0, 0.0], blank)
    assert drain(state, :intents, "s-m", []) == [{"s-other", 0.0}]

    node!(state, "eq-m", "semantic", [1.0, 0.0, 0.0], @protected)
    node!(state, "eq-tag", "tag", nil, @protected)
    node!(state, "eq-peer", "semantic", [2.0, 0.0, 0.0], @protected)
    edges!(state, "membership", [{"eq-m", "eq-tag"}, {"eq-peer", "eq-tag"}])

    assert {:ok, %{candidates: []}, ^state} =
             VectorCandidates.candidates(item(:semantics, "eq-m"), [threshold: 1], state)

    assert drain(state, :semantics, "eq-m", threshold: 0.999) == [{"eq-peer", 1.0}]
  end

  test "projects_bounded_evidence_with_dependencies", %{state: state, repo: repo} do
    created = ~U[2026-01-02 03:04:05.123456Z]
    accessed = ~U[2026-02-03 04:05:06.654321Z]
    later = ~U[2026-03-04 05:06:07.000001Z]

    semantic = fn id, embedding, overrides ->
      insert_node(
        state,
        Map.merge(%{id: id, embedding: embedding, data: %{"proposition" => id}}, overrides)
      )
    end

    semantic.("m-fact", [1.0, 0.0, 0.0], %{created_at: created})
    revise!(state, "m-fact", 4, <<1, 2>>)

    insert_node_metadata(state, %{
      node_id: "m-fact",
      audience: :erlang.term_to_binary(:repo, [:deterministic]),
      custom: %{"secret" => "x"},
      access_count: 3,
      last_accessed_at: accessed,
      created_at: created,
      cumulative_reward: 1.5,
      reward_count: 2
    })

    semantic.("p-fact", [2.0, 0.0, 0.0], %{created_at: later})
    revise!(state, "p-fact", 9, <<3>>)
    semantic.("k-fact", nil, %{})
    insert_node(state, %{id: "a-tag", type: "tag", embedding: nil, data: %{"label" => "a"}})
    for n <- 1..30, do: semantic.("x-#{n}", [1.0, 0.5, 0.0], %{})

    edges!(
      state,
      "membership",
      for(id <- ["m-fact", "p-fact", "k-fact"] ++ Enum.map(1..30, &"x-#{&1}"), do: {id, "a-tag"})
    )

    claimed = item(:semantics, "m-fact")

    {result, rows} = query_rows(repo, fn -> VectorCandidates.candidates(claimed, [], state) end)
    assert rows == [1, 1]
    assert {:ok, evidence, ^state} = result
    assert evidence.item == %{claimed | dependencies: %{"m-fact" => 4, "p-fact" => 9}}

    assert evidence.subject == %{
             id: "m-fact",
             revision: 4,
             negative_digest: <<1, 2>>,
             created_at: created,
             audience: :repo,
             proposition: "m-fact",
             metadata: %NodeMetadata{
               audience: :repo,
               custom: %{},
               access_count: 3,
               last_accessed_at: accessed,
               created_at: created,
               cumulative_reward: 1.5,
               reward_count: 2
             }
           }

    assert [%{score: score} = candidate] = evidence.candidates
    assert_in_delta score, 1.0, 1.0e-6

    assert Map.delete(candidate, :score) == %{
             id: "p-fact",
             revision: 9,
             negative_digest: <<3>>,
             created_at: later,
             audience: :repo,
             proposition: "p-fact",
             metadata: nil
           }

    node!(state, "i-m", "intent", [1.0, 0.0, 0.0], @protected, %{created_at: created})
    node!(state, "i-n", "intent", [0.0, 1.0, 0.0], @protected, %{created_at: later})

    assert {:ok, %{subject: subject, candidates: [neighbor]}, ^state} =
             VectorCandidates.candidates(item(:intents, "i-m"), [], state)

    projected = %{revision: 0, negative_digest: nil, audience: @protected}
    assert subject == Map.merge(projected, %{id: "i-m", created_at: created, description: "i-m"})

    assert neighbor ==
             Map.merge(projected, %{id: "i-n", created_at: later, description: "i-n", score: 0.0})

    assert {:ok, %{item: %{dependencies: %{"k-fact" => 0} = only}, candidates: []}, ^state} =
             VectorCandidates.candidates(item(:semantics, "k-fact"), [], state)

    assert map_size(only) == 1

    semantic.("r-fact", [1.0, 0.0, 0.0], %{repo_id: "r2"})

    for {operation, id} <- [semantics: "gone", intents: "m-fact", semantics: "r-fact"] do
      assert {:error, :stale} = VectorCandidates.candidates(item(operation, id), [], state)
    end
  end
end
