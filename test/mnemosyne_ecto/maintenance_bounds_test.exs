defmodule MnemosyneEcto.MaintenanceBoundsTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Config
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Intent
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.Maintenance
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @old ~U[2024-01-01 00:00:00.000000Z]
  @new ~U[2024-02-01 00:00:00.000000Z]

  defmodule MergeLLM do
    @moduledoc false
    @behaviour Mnemosyne.LLM

    @impl true
    def chat(_messages, _opts), do: raise("unstructured LLM call")

    @impl true
    def chat_structured(_messages, _schema, _opts) do
      content = %{merged_statement: "Flags gate releases", relationship: "UPDATE_SAME_FACT"}
      {:ok, %Mnemosyne.LLM.Response{content: content, model: "test-llm", usage: %{}}}
    end
  end

  defmodule FixedEmbedding do
    @moduledoc false
    @behaviour Mnemosyne.Embedding

    @impl true
    def embed(_text, _opts), do: embed_batch([nil], [])

    @impl true
    def embed_batch(texts, _opts) do
      vectors = Enum.map(texts, fn _ -> [1.0, 0.0, 0.0] end)
      {:ok, %Mnemosyne.Embedding.Response{vectors: vectors, model: "test-embedding", usage: %{}}}
    end
  end

  setup %{repo: repo} do
    owner = Sandbox.start_owner!(repo, shared: true)
    on_exit(fn -> Sandbox.stop_owner(owner) end)

    sup = :"mnemosyne_ecto_bounds_#{System.unique_integer([:positive])}"

    start_supervised!(
      {Mnemosyne.Supervisor,
       name: sup, config: config(), llm: MergeLLM, embedding: FixedEmbedding},
      id: sup
    )

    {:ok, sup: sup}
  end

  # A hub tag absorbs a same-key tag and every operation runs one fixed batch.
  # Only the hub, its neighborhood and unrelated nodes grow, so the BEAM-side
  # cost of the batches and the query count of a public read must not.
  test "hub_merge_has_bounded_hydration", %{repo: repo, sup: sup} do
    small = run(repo, sup, 10)
    large = run(repo, sup, 40)

    assert large.batches == small.batches
    assert Enum.all?(small.batches, fn {_op, stats} -> stats.embeddings == 0 end)
    assert large.read.sql == small.read.sql
    assert {small.read.embeddings, large.read.embeddings} == {2 * 10 + 1, 2 * 40 + 1}
  end

  defp run(repo, sup, n) do
    ids = graph!(repo, n)
    opts = [supervisor: sup, batch_size: 1]

    assert {:ok, _} =
             Mnemosyne.open_repo(ids.repo_id,
               supervisor: sup,
               backend: {Backend, repo: repo, tenant_id: ids.repo_id}
             )

    batches =
      for {op, consolidate} <- [
            semantics: &Maintenance.consolidate_semantics/2,
            intents: &Maintenance.consolidate_intents/2,
            tags: &Maintenance.consolidate_tags/2
          ] do
        {result, stats} = measure(repo, fn -> consolidate.(ids.repo_id, opts) end)
        assert {:ok, %{checked: 1, merged: 1}} = result, "#{op}: #{inspect(result)}"
        {op, stats}
      end

    assert {:ok, %Tag{links: links}} = Mnemosyne.get_node(ids.repo_id, ids.keep, opts)
    members = Enum.sort(MapSet.to_list(links.membership))
    assert length(members) == 2 * n + 1

    {{:ok, nodes}, read} =
      measure(repo, fn -> Mnemosyne.get_nodes(ids.repo_id, members, opts) end)

    assert length(nodes) == length(members)
    assert Enum.all?(nodes, &(&1.links.membership == MapSet.new([ids.keep])))

    %{batches: batches, read: read}
  end

  # Targets go through the backend, so only they are enqueued. Filler is
  # bulk-inserted afterwards: hub members, members of the merged-away tag and
  # unrelated tags, facts and intents.
  defp graph!(repo, n) do
    scope = "bounds-#{n}-#{System.unique_integer([:positive])}"
    {:ok, s} = Backend.init(repo: repo, tenant_id: scope, repo_id: scope)
    id = &"#{scope}:#{&1}"

    targets = [
      %Tag{id: id.("keep"), label: "Feature Flag", created_at: @old},
      %Tag{id: id.("drop"), label: "Feature Flags", created_at: @new},
      %Semantic{id: id.("s1"), proposition: "Flags gate releases", confidence: 1.0},
      %Semantic{id: id.("s2"), proposition: "Releases use flags", confidence: 1.0},
      %Intent{id: id.("i1"), description: "Ship behind a flag", embedding: [0.0, 1.0, 0.0]},
      %Intent{id: id.("i2"), description: "Release behind a flag", embedding: [0.0, 1.0, 0.0]}
    ]

    targets =
      Enum.map(targets, fn
        %Tag{} = tag -> tag
        %Semantic{} = fact -> %{fact | embedding: [1.0, 0.0, 0.0], created_at: @old}
        %Intent{} = intent -> %{intent | created_at: @old}
      end)

    assert {:ok, ^s} =
             Backend.apply_changeset(
               %Changeset{
                 additions: targets,
                 links: [
                   {id.("s1"), id.("keep"), :membership},
                   {id.("s2"), id.("keep"), :membership}
                 ],
                 metadata: Map.new(targets, &{&1.id, NodeMetadata.new(created_at: @old)})
               },
               s
             )

    unrelated = [0.0, 0.0, 1.0]

    filler =
      for k <- 1..n,
          {key, type, data} <- [
            {"hub-#{k}", "semantic", %{"proposition" => "hub fact #{k}", "confidence" => 0.5}},
            {"dropped-#{k}", "semantic",
             %{"proposition" => "dropped fact #{k}", "confidence" => 0.5}},
            {"tag-#{k}", "tag", %{"label" => "topic#{k}", "aliases" => []}},
            {"fact-#{k}", "semantic",
             %{"proposition" => "unrelated fact #{k}", "confidence" => 0.5}},
            {"intent-#{k}", "intent", %{"description" => "unrelated intent #{k}"}}
          ] do
        %{
          id: id.(key),
          tenant_id: scope,
          repo_id: scope,
          type: type,
          data: data,
          embedding: if(type == "tag", do: nil, else: s.adapter.encode_embedding(unrelated)),
          links: %{},
          created_at: @new
        }
      end

    repo.insert_all(NodeQueries.source(s), filler)

    tags = for k <- 1..n, do: %{id: id.("tag-#{k}"), label: "topic#{k}", aliases: []}
    assert {:ok, _} = TagKeys.index(tags, s)

    edges =
      for k <- 1..n,
          pair <- [
            {"hub-#{k}", "keep"},
            {"dropped-#{k}", "drop"},
            {"fact-#{k}", "tag-#{k}"}
          ] do
        [a, b] = pair |> Tuple.to_list() |> Enum.map(id) |> Enum.sort()
        %{tenant_id: scope, repo_id: scope, node_a: a, node_b: b, type: "membership"}
      end

    repo.insert_all("#{s.prefix}edges", edges)

    %{repo_id: scope, keep: id.("keep")}
  end

  # Counts every statement on the repo, the rows it returned and the non-nil
  # values of returned `embedding` columns.
  defp measure(repo, fun) do
    ref = make_ref()
    event = repo.config()[:telemetry_prefix] ++ [:query]
    :ok = :telemetry.attach(ref, event, &__MODULE__.count/4, {self(), ref})

    result =
      try do
        fun.()
      after
        :telemetry.detach(ref)
      end

    {result, collect(ref, %{sql: 0, rows: 0, embeddings: 0})}
  end

  @doc false
  def count(_event, _measurements, metadata, {test, ref}) do
    {rows, embeddings} =
      case metadata.result do
        {:ok, %{columns: columns, rows: rows}} when is_list(rows) ->
          {length(rows), embeddings(columns, rows)}

        _ ->
          {0, 0}
      end

    send(test, {ref, rows, embeddings})
  end

  defp embeddings(columns, rows) do
    case Enum.find_index(columns || [], &(&1 == "embedding")) do
      nil -> 0
      index -> Enum.count(rows, &(Enum.at(&1, index) != nil))
    end
  end

  defp collect(ref, acc) do
    receive do
      {^ref, rows, embeddings} ->
        collect(ref, %{
          sql: acc.sql + 1,
          rows: acc.rows + rows,
          embeddings: acc.embeddings + embeddings
        })
    after
      0 -> acc
    end
  end

  defp config do
    Zoi.parse!(Config.t(), %{
      llm: %{model: "test-llm", opts: %{}},
      embedding: %{model: "test-embedding", opts: %{}}
    })
  end
end
