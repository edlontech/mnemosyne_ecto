defmodule MnemosyneEcto.TagCandidatesTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Pipeline.TagKeys, as: LexicalKeys
  alias MnemosyneEcto.Maintenance.TagCandidates
  alias MnemosyneEcto.TagKeys

  @protected [{"acme", "eng"}]
  @nodes "mnemosyne_nodes"

  defp item(id) do
    %{
      id: id,
      operation: :tags,
      revision: 1,
      lease_token: "token",
      leased_until: 0,
      dependencies: %{},
      negative_digest: nil
    }
  end

  defp node!(state, id, type, data, audience, overrides \\ %{}) do
    attrs = Map.merge(%{id: id, type: type, data: data, repo_id: state.repo_id}, overrides)
    insert_node(state, attrs)

    insert_node_metadata(state, %{
      node_id: id,
      audience: audience && :erlang.term_to_binary(audience, [:deterministic])
    })

    id
  end

  # Members are facts of the tag's audience unless `:member_audience` says otherwise.
  defp tag!(state, id, label, audience, opts \\ []) do
    aliases = Keyword.get(opts, :aliases, [])
    overrides = Map.new(Keyword.take(opts, [:created_at]))
    node!(state, id, "tag", %{"label" => label, "aliases" => aliases}, audience, overrides)

    members =
      for n <- 1..Keyword.get(opts, :members, 0)//1 do
        node!(
          state,
          "#{id}-m#{n}",
          "semantic",
          %{"proposition" => "#{id} fact #{n}"},
          Keyword.get(opts, :member_audience, audience)
        )
      end

    edges!(state, "membership", for(member <- members, do: {id, member}))
    assert {:ok, ^state} = TagKeys.index([%{id: id, label: label, aliases: aliases}], state)
    id
  end

  defp edges!(state, type, pairs) do
    rows =
      for {x, y} <- pairs do
        [a, b] = Enum.sort([x, y])
        %{tenant_id: "t1", repo_id: state.repo_id, node_a: a, node_b: b, type: type}
      end

    state.repo.insert_all("mnemosyne_edges", rows)
  end

  defp ids(state, subject) do
    assert {:ok, %{candidates: candidates}, ^state} =
             TagCandidates.candidates(item(subject), [], state)

    Enum.map(candidates, & &1.id)
  end

  # Takes each batch of at most five, deletes it and asks again, so every
  # eligible tag must surface in rank order and no decoy ever does.
  defp drain(state, subject) do
    Stream.repeatedly(fn ->
      batch = ids(state, subject)
      assert length(batch) <= 5
      state.repo.delete_all(from(n in @nodes, where: n.id in ^batch))
      batch
    end)
    |> Enum.take_while(&(&1 != []))
  end

  test "filter_before_five", %{state: state} do
    tag!(state, "s-subject", "API Gateways", @protected)

    tag!(state, "x-exact-1", "api gateway", @protected,
      members: 1,
      created_at: ~U[2024-03-01 00:00:00.000000Z]
    )

    tag!(state, "x-exact-2", "API-Gateway", @protected,
      created_at: ~U[2024-02-01 00:00:00.000000Z]
    )

    tag!(state, "x-exact-3", "api_gateways", @protected,
      created_at: ~U[2024-01-01 00:00:00.000000Z]
    )

    tag!(state, "f-fuller", "API Gateway Service", @protected, members: 3)
    tag!(state, "f-api", "APIs", @protected, members: 2)
    tag!(state, "f-gateway", "Gateway", @protected, members: 2)
    tag!(state, "f-dup", "api gateway gateway", @protected, members: 1)
    ag = tag!(state, "f-ag", "AG", @protected, members: 1)

    # Off-audience members are not eligible, so they must not lift f-ag's rank.
    off = for n <- 1..5, do: node!(state, "f-ag-off#{n}", "semantic", %{}, nil)
    edges!(state, "membership", for(id <- off, do: {ag, id}))

    # Permutations and repeated terms share every token, then fail the core check.
    duplicates =
      [
        "Gateway API",
        "gateway gateway",
        "gateways APIs",
        "api api",
        "Gateway Api",
        "gateway gateways"
      ]

    for {label, n} <- Enum.with_index(duplicates),
        do: tag!(state, "d-#{n}", label, @protected, members: 10)

    for n <- 1..6, do: tag!(state, "z-client-#{n}", "API Client #{n}", @protected, members: 10)
    tag!(state, "o-repo", "API Gateway", nil, members: 10)
    tag!(state, "o-ops", "Gateway", [{"acme", "ops"}], members: 10)
    tag!(%{state | repo_id: "r2"}, "o-r2", "Gateway", @protected, members: 10)

    assert drain(state, "s-subject") == [
             ~w(x-exact-1 x-exact-3 x-exact-2 f-fuller f-api),
             ~w(f-gateway f-ag f-dup)
           ]

    # Keys indexed before a nil audience was labeled must not leak that tag.
    tag!(state, "r-subject", "gateway", nil)
    tag!(state, "r-stale", "gateway service", nil)

    from(m in "mnemosyne_node_metadata", where: m.node_id == "r-stale")
    |> state.repo.update_all(set: [audience: :erlang.term_to_binary(@protected)])

    assert ids(state, "r-subject") == ["o-repo"]
  end

  test "repeated and permuted tokens are filtered in one ranking query", %{
    state: state,
    repo: repo
  } do
    tag!(state, "subject", "api gateway", nil)
    tag!(state, "z", "api gateway server", nil)

    for i <- 1..30,
        do: tag!(state, "d#{i}", if(rem(i, 2) == 0, do: "api api", else: "gateway api"), nil)

    ref = make_ref()
    test = self()

    :telemetry.attach(
      ref,
      repo.config()[:telemetry_prefix] ++ [:query],
      fn _, _, _, _ -> send(test, ref) end,
      nil
    )

    try do
      assert ids(state, "subject") == ["z"]
      for _ <- 1..4, do: assert_received(^ref)
      refute_received ^ref
    after
      :telemetry.detach(ref)
    end
  end

  test "only_project_prompt_facts", %{state: state, repo: repo} do
    tag!(state, "a-tag", "Model Context Protocol", nil, members: 4)
    node!(state, "a-tag-intent", "intent", %{"description" => "i"}, nil)
    node!(state, "a-tag-m0", "semantic", %{"proposition" => "off"}, [{"acme", "x"}])
    edges!(state, "membership", [{"a-tag", "a-tag-intent"}, {"a-tag", "a-tag-m0"}])
    edges!(state, "provenance", [{"a-tag", "a-tag-m4"}])
    tag!(state, "b-tag", "MCP", nil, members: 1)
    for n <- 1..7, do: tag!(state, "c-#{n}", "Model #{n}", nil)

    ref = make_ref()
    test = self()
    event = repo.config()[:telemetry_prefix] ++ [:query]
    handler = fn _e, _m, %{result: {:ok, %{num_rows: rows}}}, _c -> send(test, {ref, rows}) end
    :telemetry.attach(ref, event, handler, nil)
    result = TagCandidates.candidates(item("b-tag"), [], state)
    :telemetry.detach(ref)
    rows = for _ <- 1..4, do: elem(assert_received({^ref, _}), 1)
    refute_received {^ref, _}
    assert Enum.max(rows) <= 5

    assert {:ok, %{item: %{dependencies: deps}, subject: subject, candidates: [a]}, ^state} =
             result

    assert subject.facts == ["b-tag fact 1"] and subject.membership_count == 1
    assert a.id == "a-tag" and a.membership_count == 5 and a.audience == :repo
    assert a.facts == ["a-tag fact 1", "a-tag fact 2", "a-tag fact 3"]
    assert a.label == "Model Context Protocol" and a.aliases == [] and a.revision == 0
    refute Map.has_key?(a, :embedding) or Map.has_key?(a, :links)

    assert deps == Map.new(~w(a-tag b-tag b-tag-m1 a-tag-m1 a-tag-m2 a-tag-m3), &{&1, 0})
  end

  test "lexical_parity_in_both_insertion_orders", %{state: state} do
    pairs = [
      {"John", "John Doe", true},
      {"Doe John", "John Doe", false},
      {"MCP", "Model Context Protocol", true},
      {"MCP", "Model Protocol", false},
      {"ab", "Alpha Beta", true},
      {"abc", "Alpha Beta", false},
      {"new new", "new york", false},
      {"new new", "new new york", true},
      {"gateway", "gateway gateway", true},
      {"cats", "cat", true},
      {"IO", "iOS", false},
      {"model context", "Model Context Protocol", true}
    ]

    for {{short, long, expected}, n} <- Enum.with_index(pairs),
        {first, second} <- [{short, long}, {long, short}] do
      audience = [{"parity", "#{n}-#{first}"}]
      a = tag!(state, "p#{n}-#{first}-a", first, audience)
      b = tag!(state, "p#{n}-#{first}-b", second, audience)

      core =
        LexicalKeys.singular(short) == LexicalKeys.singular(long) or
          LexicalKeys.candidate?(short, long) or LexicalKeys.candidate?(long, short)

      assert core == expected, "core disagrees on #{inspect({short, long})}"
      assert ids(state, a) == if(expected, do: [b], else: [])
      assert ids(state, b) == if(expected, do: [a], else: [])
    end
  end
end
