defmodule MnemosyneEcto.AtomicIngestionTest do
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
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.Ingestion
  alias Mnemosyne.Trajectory
  alias MnemosyneEcto.Backend

  @audience [{"org", "eng"}]
  @scans [:get_nodes_by_type, :find_candidates, :get_tags_by_labels]

  setup :set_mimic_global
  setup :verify_on_exit!

  defmodule UnusedLLM do
    @moduledoc false
    @behaviour Mnemosyne.LLM

    @impl true
    def chat(_messages, _opts), do: raise("unstructured LLM call")

    @impl true
    def chat_structured(_, _, _), do: raise("unexpected model call")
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

  test "concurrent recall increments leave the latest access timestamp", %{repo: repo} do
    id = "access-#{System.unique_integer([:positive, :monotonic])}"
    {:ok, s} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    on_exit(fn -> Sandbox.unboxed_run(repo, fn -> purge(s) end) end)
    keep = "keep-#{id}"
    drop = "drop-#{id}"

    Sandbox.unboxed_run(repo, fn ->
      assert {:ok, ^s} = Backend.apply_changeset(seed(keep, drop), s)
    end)

    stamps = [
      ~U[2030-01-01 00:00:00.000000Z],
      ~U[2030-01-03 00:00:00.000000Z],
      ~U[2030-01-02 00:00:00.000000Z]
    ]

    accesses = Enum.map(stamps, fn at -> fn -> Backend.record_access([keep, drop], at, s) end end)
    results = race(repo, accesses)
    assert Enum.all?(results, &match?({:ok, ^s}, &1))

    Sandbox.unboxed_run(repo, fn ->
      assert {:ok, %{^keep => meta, ^drop => other}, ^s} = Backend.get_metadata([keep, drop], s)
      assert {meta.access_count, other.access_count} == {5, 6}
      assert DateTime.compare(meta.last_accessed_at, ~U[2030-01-03 00:00:00Z]) == :eq
      assert meta.audience == @audience
      assert meta.custom == %{"shared" => "keep", "kept" => 1}
      assert {meta.cumulative_reward, meta.reward_count} == {1.0, 1}
    end)
  end

  test "decay removes expired facts and newly orphaned tags, not unrelated orphans", %{repo: repo} do
    owner = Sandbox.start_owner!(repo, shared: true)
    on_exit(fn -> Sandbox.stop_owner(owner) end)
    id = Ecto.UUID.generate()
    ids = Map.new(~w(keep drop i1 i2 s1 s2)a, &{&1, "#{id}-#{&1}"})
    {:ok, state} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    assert {:ok, _} = Backend.apply_changeset(graph(ids), state)

    assert {:ok, %{checked: 2, deleted_ids: deleted}, _} =
             Mnemosyne.Pipeline.Decay.decay(
               backend: {Backend, state},
               config: config(),
               threshold: 1.0
             )

    assert Enum.sort(deleted) == Enum.sort([ids.s1, ids.s2, ids.keep])

    for id <- [ids.drop, ids.i1, ids.i2] do
      assert {:ok, %{id: ^id}, _} = Backend.get_node(id, state)
    end

    assert {:ok, metadata, _} = Backend.get_metadata(deleted, state)
    assert metadata == %{}
    assert MnemosyneEcto.TagKeys.owners(["Feature Flag"], nil, state) == %{}
    assert Map.values(MnemosyneEcto.TagKeys.owners(["Feature Flags"], nil, state)) == [ids.drop]
  end

  test "supported_backend_skips_full_graph_view", %{repo: repo} do
    owner = Sandbox.start_owner!(repo, shared: true)
    on_exit(fn -> Sandbox.stop_owner(owner) end)

    unique = System.unique_integer([:positive, :monotonic])
    ids = Map.new(~W(keep drop i1 i2 s1 s2)a, &{&1, "#{&1}-#{unique}"})
    sup = :"mnemosyne_ecto_atomic_#{unique}"
    repo_id = "atomic-#{unique}"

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
       name: sup, config: config(), llm: UnusedLLM, embedding: FixedEmbedding},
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
      goal: "Record release vocabulary",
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

    assert {:ok, %Intent{}} = Mnemosyne.get_node(repo_id, ids.i1, opts)
    assert {:ok, %Intent{}} = Mnemosyne.get_node(repo_id, ids.i2, opts)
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
          ~W(tag_keys edges node_metadata ingestions nodes) do
      s.repo.delete_all(from r in "#{s.prefix}#{table}", where: r.tenant_id == ^s.tenant_id)
    end
  end
end
