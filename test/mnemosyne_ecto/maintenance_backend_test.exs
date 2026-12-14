defmodule MnemosyneEcto.MaintenanceBackendTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  import Ecto.Query
  import Mimic

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Config
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Intent
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.IngestionReceipt
  alias Mnemosyne.Maintenance
  alias Mnemosyne.MaintenanceBackend
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.Ingestion
  alias Mnemosyne.Trajectory
  alias MnemosyneEcto.Backend

  @audience [{"org", "eng"}]
  @scans [:get_nodes_by_type, :find_candidates, :get_tags_by_labels]

  setup :set_mimic_global
  setup :verify_on_exit!

  defmodule MergeLLM do
    @moduledoc false
    @behaviour Mnemosyne.LLM

    @impl true
    def chat(_messages, _opts), do: raise("unstructured LLM call")

    @impl true
    def chat_structured(_messages, _schema, _opts) do
      content = %{
        merged_statement: "Feature flags gate releases",
        relationship: "UPDATE_SAME_FACT"
      }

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
      vectors = Enum.map(texts, fn _ -> [0.0, 1.0, 0.0] end)
      {:ok, %Mnemosyne.Embedding.Response{vectors: vectors, model: "test-embedding", usage: %{}}}
    end
  end

  test "recall_increment_does_not_overwrite_merge", %{repo: repo} do
    id = "access-merge-#{System.unique_integer([:positive, :monotonic])}"
    {:ok, s} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    on_exit(fn -> Sandbox.unboxed_run(repo, fn -> purge(s) end) end)
    keep = "keep-#{id}"
    drop = "drop-#{id}"
    decision = %{survivor: keep, loser: drop, label: "Feature Flag", aliases: ["Feature Flags"]}

    item =
      Sandbox.unboxed_run(repo, fn ->
        assert {:ok, ^s} = Backend.apply_changeset(seed(keep, drop), s)
        assert {:ok, items, ^s} = Backend.claim_work(:tags, 5, s)

        assert {:ok, %{item: item}, ^s} =
                 Backend.candidates(Enum.find(items, &(&1.id == keep)), [], s)

        item
      end)

    stamps = [
      ~U[2030-01-01 00:00:00.000000Z],
      ~U[2030-01-03 00:00:00.000000Z],
      ~U[2030-01-02 00:00:00.000000Z]
    ]

    accesses = Enum.map(stamps, fn at -> fn -> Backend.record_access([keep, drop], at, s) end end)
    results = race(repo, [fn -> Backend.commit_merge(item, decision, s) end | accesses])
    assert Enum.all?(results, &match?({:ok, ^s}, &1)), inspect(results)

    Sandbox.unboxed_run(repo, fn ->
      assert {:ok, nil, ^s} = Backend.get_node(drop, s)
      assert {:ok, %{^keep => meta} = stored, ^s} = Backend.get_metadata([keep, drop], s)
      assert Map.keys(stored) == [keep]
      # Survivor 2 + loser 3 + one per access; loser accesses before the merge also carry over.
      assert meta.access_count in 8..11
      assert DateTime.compare(meta.last_accessed_at, ~U[2030-01-03 00:00:00Z]) == :eq
      assert DateTime.compare(meta.created_at, ~U[2024-01-01 00:00:00Z]) == :eq
      assert meta.audience == @audience
      assert meta.custom == %{"shared" => "keep", "kept" => 1, "dropped" => 2}
      assert {meta.cumulative_reward, meta.reward_count} == {1.5, 2}

      assert {:ok, [%{id: ^keep} = survivor], ^s} = Backend.claim_work(:tags, 5, s)
      ghost = "ghost-#{id}"
      assert {:ok, ^s} = Backend.record_access([keep, drop, ghost], ~U[2001-01-01 00:00:00Z], s)
      assert {:ok, %{^keep => late} = stored, ^s} = Backend.get_metadata([keep, drop, ghost], s)
      assert Map.keys(stored) == [keep]
      assert late.access_count == meta.access_count + 1
      assert late.last_accessed_at == meta.last_accessed_at
      assert {late.custom, late.audience, late.reward_count} == {meta.custom, @audience, 2}

      assert {:ok, ^s} = Backend.complete_work(survivor, s)
      assert {:ok, ^s} = Backend.record_access([keep], ~U[2031-01-01 00:00:00Z], s)
      assert {:ok, %{tags: 0, intents: 0, semantics: 0}, ^s} = Backend.pending(s)
    end)
  end

  test "supported_backend_skips_full_graph_view", %{repo: repo} do
    owner = Sandbox.start_owner!(repo, shared: true)
    on_exit(fn -> Sandbox.stop_owner(owner) end)

    unique = System.unique_integer([:positive, :monotonic])
    ids = Map.new(~W(keep drop i1 i2 s1 s2)a, &{&1, "#{&1}-#{unique}"})
    sup = :"mnemosyne_ecto_maintenance_#{unique}"
    repo_id = "maintenance-#{unique}"

    opts = [
      supervisor: sup,
      authorization: %{principal: "worker", repos: [repo_id], groups: @audience}
    ]

    query = repo.config()[:telemetry_prefix] ++ [:query]
    handler = "#{inspect(__MODULE__)}-#{unique}"
    scans = for name <- @scans, do: [:mnemosyne_ecto, name, :start]
    :ok = :telemetry.attach_many(handler, [query | scans], &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    expect(Ingestion, :run, fn _trajectory, _opts -> {:ok, graph(ids)} end)

    start_supervised!(
      {Mnemosyne.Supervisor,
       name: sup, config: config(), llm: MergeLLM, embedding: FixedEmbedding},
      id: sup
    )

    assert {:ok, _pid} =
             Mnemosyne.open_repo(repo_id,
               supervisor: sup,
               backend: {Backend, repo: repo, tenant_id: repo_id},
               access_control: []
             )

    trajectory = %Trajectory{
      source_id: "source-#{unique}",
      goal: "Consolidate the release vocabulary",
      steps: [%{observation: "Flags gate releases", action: "Remember"}],
      audience: @audience
    }

    assert {:ok, %IngestionReceipt{}} = Mnemosyne.ingest(repo_id, trajectory, opts)
    written = drain()
    assert scanned(written) == []

    assert [_] =
             for(
               {^query, _, %{source: "mnemosyne_node_metadata", query: "INSERT" <> _}} <- written,
               do: :write
             )

    assert MaintenanceBackend.execution(Backend) == :caller
    assert {:ok, %{merged: 1}} = Maintenance.consolidate_tags(repo_id, opts)
    assert {:ok, %{merged: 1}} = Maintenance.consolidate_intents(repo_id, opts)
    assert {:ok, %{merged: 1}} = Maintenance.consolidate_semantics(repo_id, opts)
    batches = drain()
    assert scanned(batches) == []
    assert Enum.any?(batches, &match?({_, _, %{source: "mnemosyne_maintenance_work"}}, &1))
    assert Enum.uniq(for {event, pid, _} <- batches, do: {event, pid}) == [{query, self()}]

    assert {:ok, %Tag{label: "feature flag", aliases: ["feature flags"]}} =
             Mnemosyne.get_node(repo_id, ids.keep, opts)

    assert {:ok, nil} = Mnemosyne.get_node(repo_id, ids.drop, opts)
    assert {:ok, %Intent{}} = Mnemosyne.get_node(repo_id, ids.i1, opts)
    assert {:ok, nil} = Mnemosyne.get_node(repo_id, ids.i2, opts)

    assert {:ok, [%Semantic{proposition: "Feature flags gate releases"}]} =
             Mnemosyne.get_nodes_by_type(repo_id, [:semantic], opts)
  end

  @doc false
  def forward(event, _measurements, metadata, parent) do
    send(parent, {:telemetry, event, self(), Map.take(metadata, [:source, :query])})
  end

  defp drain do
    receive do
      {:telemetry, event, pid, metadata} -> [{event, pid, metadata} | drain()]
    after
      0 -> []
    end
  end

  defp scanned(events), do: for({[:mnemosyne_ecto, name, :start], _, _} <- events, do: name)

  defp race(repo, funs) do
    parent = self()
    barrier = make_ref()

    tasks =
      Enum.map(funs, fn fun ->
        Task.async(fn ->
          Sandbox.unboxed_run(repo, fn ->
            send(parent, {:ready, self(), barrier})

            receive do
              {:go, ^barrier} -> fun.()
            after
              5_000 -> flunk("race was not released")
            end
          end)
        end)
      end)

    Enum.each(tasks, fn task ->
      pid = task.pid
      assert_receive {:ready, ^pid, ^barrier}, 5_000
    end)

    Enum.each(tasks, &send(&1.pid, {:go, barrier}))
    Enum.map(tasks, &Task.await(&1, 15_000))
  end

  defp seed(keep, drop) do
    metadata = %{
      keep =>
        NodeMetadata.new(
          audience: @audience,
          created_at: ~U[2024-02-01 00:00:00.000000Z],
          last_accessed_at: ~U[2024-03-01 00:00:00.000000Z],
          access_count: 2,
          cumulative_reward: 1.0,
          reward_count: 1,
          custom: %{"shared" => "keep", "kept" => 1}
        ),
      drop =>
        NodeMetadata.new(
          audience: @audience,
          created_at: ~U[2024-01-01 00:00:00.000000Z],
          last_accessed_at: ~U[2024-04-01 00:00:00.000000Z],
          access_count: 3,
          cumulative_reward: 0.5,
          reward_count: 1,
          custom: %{"shared" => "drop", "dropped" => 2}
        )
    }

    %Changeset{
      additions: [
        %Tag{id: keep, label: "Feature Flag", created_at: ~U[2024-02-01 00:00:00.000000Z]},
        %Tag{id: drop, label: "Feature Flags", created_at: ~U[2024-01-01 00:00:00.000000Z]}
      ],
      metadata: metadata
    }
  end

  defp graph(ids) do
    old = ~U[2024-01-01 00:00:00.000000Z]
    new = ~U[2024-02-01 00:00:00.000000Z]

    nodes = [
      %Tag{id: ids.keep, label: "Feature Flag", created_at: old},
      %Tag{id: ids.drop, label: "Feature Flags", created_at: new},
      %Intent{
        id: ids.i1,
        description: "Ship behind a flag",
        embedding: [1.0, 0.0, 0.0],
        created_at: old
      },
      %Intent{
        id: ids.i2,
        description: "Release behind a toggle",
        embedding: [1.0, 0.0, 0.0],
        created_at: new
      },
      %Semantic{
        id: ids.s1,
        proposition: "Flags gate releases",
        confidence: 1.0,
        embedding: [1.0, 0.0, 0.0],
        created_at: old
      },
      %Semantic{
        id: ids.s2,
        proposition: "Releases are gated by flags",
        confidence: 1.0,
        embedding: [0.96, 0.28, 0.0],
        created_at: new
      }
    ]

    %Changeset{
      additions: nodes,
      links: [{ids.s1, ids.keep, :membership}, {ids.s2, ids.keep, :membership}],
      metadata: Map.new(nodes, &{&1.id, NodeMetadata.new(created_at: &1.created_at)})
    }
  end

  defp config do
    Zoi.parse!(Config.t(), %{
      llm: %{model: "test-llm", opts: %{}},
      embedding: %{model: "test-embedding", opts: %{}}
    })
  end

  defp purge(s) do
    for table <-
          ~W(maintenance_work tag_keys edges node_metadata ingestions nodes maintenance_backfill) do
      s.repo.delete_all(from r in "#{s.prefix}#{table}", where: r.tenant_id == ^s.tenant_id)
    end
  end
end
