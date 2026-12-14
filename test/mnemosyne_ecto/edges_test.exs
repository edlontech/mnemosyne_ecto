defmodule MnemosyneEcto.EdgesTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Edge
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Edges
  alias MnemosyneEcto.Queries.NodeQueries

  @protected [{"acme", "eng"}]

  defp node!(state, id, overrides \\ %{}), do: insert_node(state, Map.put(overrides, :id, id))

  defp audience!(state, id, audience) do
    encoded = audience && :erlang.term_to_binary(audience, [:deterministic])
    insert_node_metadata(state, %{node_id: id, audience: encoded})
  end

  defp semantic(id, links), do: %Semantic{id: id, proposition: id, confidence: 1.0, links: links}

  defp links(pairs) do
    Enum.reduce(pairs, Edge.empty_links(), fn {type, ids}, acc ->
      %{acc | type => MapSet.new(ids)}
    end)
  end

  defp adjacency(state, ids) do
    nodes = Enum.map(ids, &semantic(&1, links(membership: ["stale-json"])))
    assert {:ok, hydrated, ^state} = Edges.hydrate(nodes, state)
    assert Enum.map(hydrated, & &1.id) == ids
    Map.new(hydrated, &{&1.id, &1.links})
  end

  defp count_edge_queries(repo, fun) do
    ref = make_ref()
    test = self()
    event = repo.config()[:telemetry_prefix] ++ [:query]

    :telemetry.attach(
      ref,
      event,
      fn _event, _measurements, %{source: source}, _config ->
        if source == "mnemosyne_edges", do: send(test, {ref, :edge_query})
      end,
      nil
    )

    result =
      try do
        fun.()
      after
        :telemetry.detach(ref)
      end

    queries =
      Stream.repeatedly(fn -> receive do: ({^ref, :edge_query} -> 1), after: (0 -> nil) end)
      |> Enum.take_while(& &1)
      |> length()

    {result, queries}
  end

  test "typed_edges_round_trip_both_ways", %{state: state, repo: repo} do
    for id <- ~w(B-node a-node c-node d-node tag p-fact lonely new-fact), do: node!(state, id)
    node!(state, "x-repo", %{repo_id: "r2"})
    node!(state, "x-tenant", %{tenant_id: "t2"})

    for id <- ~w(tag p-fact), do: audience!(state, id, @protected)
    audience!(state, "B-node", :repo)
    audience!(state, "c-node", nil)

    additive = %Changeset{
      links: [
        {"a-node", "B-node", :membership},
        {"B-node", "a-node", :membership},
        {"a-node", "c-node", :hierarchical},
        {"c-node", "d-node", :provenance},
        {"d-node", "a-node", :sibling},
        {"a-node", "never-stored", :membership},
        {"a-node", "a-node", :sibling}
      ]
    }

    assert {:ok, ^state} = Edges.apply_changeset(additive, state)
    assert {:ok, ^state} = Edges.apply_changeset(additive, state)

    assert adjacency(state, ~w(a-node B-node c-node d-node lonely)) == %{
             "a-node" =>
               links(membership: ["B-node"], hierarchical: ["c-node"], sibling: ["d-node"]),
             "B-node" => links(membership: ["a-node"]),
             "c-node" => links(hierarchical: ["a-node"], provenance: ["d-node"]),
             "d-node" => links(provenance: ["c-node"], sibling: ["a-node"]),
             "lonely" => Edge.empty_links()
           }

    assert {:ok, ^state} =
             Edges.apply_changeset(%Changeset{links: [{"tag", "p-fact", :membership}]}, state)

    assert adjacency(state, ["tag"])["tag"] == links(membership: ["p-fact"])

    replacement = %Changeset{
      additions: [
        semantic("a-node", %{
          membership: MapSet.new(["never-stored"]),
          provenance: MapSet.new(["c-node"])
        })
      ],
      links: [{"d-node", "a-node", :sibling}]
    }

    assert {:ok, ^state} = Edges.apply_changeset(replacement, state)

    assert adjacency(state, ~w(a-node B-node c-node d-node tag)) == %{
             "a-node" => links(provenance: ["c-node"], sibling: ["d-node"]),
             "B-node" => Edge.empty_links(),
             "c-node" => links(provenance: ["a-node", "d-node"]),
             "d-node" => links(provenance: ["c-node"], sibling: ["a-node"]),
             "tag" => links(membership: ["p-fact"])
           }

    before = adjacency(state, ~w(a-node c-node tag p-fact lonely))

    for {rejected, ids} <- [
          {%Changeset{links: [{"c-node", "B-node", :sibling}, {"a-node", "tag", :membership}]},
           ["a-node", "tag"]},
          {%Changeset{additions: [semantic("a-node", links(membership: ["tag"]))]},
           ["a-node", "tag"]},
          {%Changeset{additions: [semantic("p-fact", links(sibling: ["c-node"]))]},
           ["c-node", "p-fact"]},
          {%Changeset{
             links: [{"lonely", "a-node", :sibling}],
             metadata: %{"lonely" => NodeMetadata.new(audience: @protected)}
           }, ["a-node", "lonely"]},
          {%Changeset{
             links: [{"lonely", "tag", :sibling}],
             metadata: %{"tag" => NodeMetadata.new(audience: :repo)}
           }, ["lonely", "tag"]}
        ] do
      assert {:error, {:audience_mismatch, ^ids}} = Edges.apply_changeset(rejected, state)
    end

    assert adjacency(state, ~w(a-node c-node tag p-fact lonely)) == before

    assert {:ok, ^state} =
             Edges.apply_changeset(
               %Changeset{
                 links: [{"new-fact", "tag", :membership}],
                 metadata: %{"new-fact" => NodeMetadata.new(audience: @protected)}
               },
               state
             )

    assert adjacency(state, ["tag"])["tag"] == links(membership: ["new-fact", "p-fact"])

    before = adjacency(state, ~w(a-node c-node))

    for rejected <- [
          %Changeset{links: [{"c-node", "B-node", :sibling}, {"a-node", "x-repo", :membership}]},
          %Changeset{
            additions: [%Tag{id: "x-tenant", label: "x", links: links(membership: ["a-node"])}]
          },
          %Changeset{
            additions: [semantic("c-node", Edge.empty_links())],
            links: [{"x-tenant", "c-node", :sibling}]
          }
        ] do
      assert {:error, {:cross_scope, [_]}} = Edges.apply_changeset(rejected, state)
    end

    assert adjacency(state, ~w(a-node c-node)) == before

    chain = for i <- 1..1001, do: "chain-#{String.pad_leading(Integer.to_string(i), 4, "0")}"
    for id <- chain, do: node!(state, id)

    chain_links =
      chain |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> {a, b, :sibling} end)

    assert {:ok, ^state} = Edges.apply_changeset(%Changeset{links: chain_links}, state)

    {chain_adjacency, queries} = count_edge_queries(repo, fn -> adjacency(state, chain) end)
    assert queries in 2..3
    assert chain_adjacency["chain-0001"].sibling == MapSet.new(["chain-0002"])
    assert chain_adjacency["chain-0501"].sibling == MapSet.new(["chain-0500", "chain-0502"])
    assert chain_adjacency["chain-1001"] == links(sibling: ["chain-1000"])
  end

  test "transfer_is_set_based", %{state: state, repo: repo} do
    hub = ["Z-up" | for(i <- 1..40, do: "hub-#{i}")]
    ids = ~w(A-low k-lose l-mid m-surv z-high shared p-lose p-other p-surv) ++ hub
    for id <- ids, do: node!(state, id)
    node!(state, "x-repo", %{repo_id: "r2"})
    audience!(state, "k-lose", :repo)
    for id <- ~w(p-lose p-other p-surv), do: audience!(state, id, @protected)

    links =
      [
        {"k-lose", "A-low", :membership},
        {"k-lose", "l-mid", :hierarchical},
        {"k-lose", "z-high", :provenance},
        {"k-lose", "shared", :sibling},
        {"m-surv", "shared", :sibling},
        {"k-lose", "shared", :provenance},
        {"k-lose", "m-surv", :membership},
        {"A-low", "z-high", :sibling}
      ] ++ Enum.map(hub, &{"k-lose", &1, :membership})

    assert {:ok, ^state} = Edges.apply_changeset(%Changeset{links: links}, state)

    {result, queries} =
      count_edge_queries(repo, fn -> Edges.transfer("k-lose", "m-surv", state) end)

    assert {:ok, ^state} = result
    assert queries == 2

    adjacency = adjacency(state, ~w(m-surv k-lose A-low l-mid z-high shared hub-40))

    assert adjacency["m-surv"] ==
             links(
               membership: ["A-low" | hub],
               hierarchical: ["l-mid"],
               provenance: ["z-high", "shared"],
               sibling: ["shared"]
             )

    assert adjacency["k-lose"] == Edge.empty_links()
    assert adjacency["A-low"] == links(membership: ["m-surv"], sibling: ["z-high"])
    assert adjacency["l-mid"] == links(hierarchical: ["m-surv"])
    assert adjacency["z-high"] == links(provenance: ["m-surv"], sibling: ["A-low"])
    assert adjacency["shared"] == links(provenance: ["m-surv"], sibling: ["m-surv"])
    assert adjacency["hub-40"] == links(membership: ["m-surv"])

    assert {:ok, ^state} = Edges.transfer("z-high", "A-low", state)

    assert adjacency(state, ["A-low"])["A-low"] ==
             links(membership: ["m-surv"], provenance: ["m-surv"])

    nodes = NodeQueries.source(state)
    repo.delete_all(from n in nodes, where: n.id in ["k-lose", "l-mid"])

    assert adjacency(state, ["m-surv"])["m-surv"].hierarchical == MapSet.new()
    assert adjacency(state, ["m-surv"])["m-surv"].membership == MapSet.new(["A-low" | hub])

    assert {:ok, ^state} =
             Edges.apply_changeset(%Changeset{links: [{"p-lose", "p-other", :sibling}]}, state)

    assert {:error, {:audience_mismatch, ["m-surv", "p-lose"]}} =
             Edges.transfer("p-lose", "m-surv", state)

    assert adjacency(state, ~w(p-lose m-surv))["p-lose"] == links(sibling: ["p-other"])
    assert {:ok, ^state} = Edges.transfer("p-lose", "p-surv", state)

    assert adjacency(state, ~w(p-lose p-surv)) == %{
             "p-lose" => Edge.empty_links(),
             "p-surv" => links(sibling: ["p-other"])
           }

    assert {:error, {:cross_scope, ["x-repo"]}} = Edges.transfer("x-repo", "m-surv", state)
    assert {:error, {:missing, ["ghost"]}} = Edges.transfer("m-surv", "ghost", state)
    assert {:error, {:self_transfer, "m-surv"}} = Edges.transfer("m-surv", "m-surv", state)
  end
end
