defmodule MnemosyneEcto.MaintenanceLifecycleTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  import Ecto.Query
  import Mimic

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Config
  alias Mnemosyne.Errors.Invalid.AccessError
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Intent
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.Maintenance
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.Ingestion
  alias Mnemosyne.Pipeline.Prompts.MergeIntent
  alias Mnemosyne.Pipeline.Prompts.MergeSemantic
  alias Mnemosyne.Pipeline.Prompts.MergeTag
  alias Mnemosyne.Trajectory
  alias MnemosyneEcto.Backend

  @sup __MODULE__.Supervisor
  @old ~U[2025-01-01 00:00:00.000000Z]
  @new ~U[2025-01-02 00:00:00.000000Z]
  @vector [1.0, 0.0, 0.0]
  @neighbor [0.9, 0.43589, 0.0]
  @empty %{tags: 0, intents: 0, semantics: 0}

  setup :set_mimic_global
  setup :verify_on_exit!

  defmodule Model do
    @behaviour Mnemosyne.LLM
    @behaviour Mnemosyne.Embedding
    @impl true
    def chat(_, _), do: raise("unexpected unstructured request")
    @impl true
    def chat_structured(messages, _, _) do
      repo = Process.get(:probe_repo)

      send(
        MnemosyneEcto.MaintenanceLifecycleTest,
        {:prompt, self(), repo.checked_out?(), repo.in_transaction?(), messages}
      )

      receive do
        {:reply, content} ->
          {:ok, %Mnemosyne.LLM.Response{content: content, model: "test", usage: %{}}}
      after
        5_000 -> raise "model barrier timed out"
      end
    end

    @impl true
    def embed(text, opts), do: embed_batch([text], opts)
    @impl true
    def embed_batch(texts, _) do
      vectors = Enum.map(texts, fn _ -> [1.0, 0.0, 0.0] end)
      {:ok, %Mnemosyne.Embedding.Response{vectors: vectors, model: "test", usage: %{}}}
    end
  end

  defmodule Notifier do
    @behaviour Mnemosyne.Notifier
    @impl true
    def notify(_, {:trajectory_ingested, _, _}), do: raise("notification lost")

    def notify(_, event) do
      send(MnemosyneEcto.MaintenanceLifecycleTest, event)
      :ok
    end
  end

  setup %{repo: repo} do
    Process.register(self(), __MODULE__)
    id = Ecto.UUID.generate()
    :ok = Sandbox.mode(repo, :auto)

    on_exit(fn ->
      try do
        for table <- ~w(nodes ingestions maintenance_backfill) do
          repo.delete_all(
            from r in "mnemosyne_#{table}", where: r.tenant_id in ^[id, id <> "-other"]
          )
        end
      after
        Sandbox.mode(repo, :manual)
      end
    end)

    config =
      Zoi.parse!(Config.t(), %{llm: %{model: "test:llm"}, embedding: %{model: "test:embed"}})

    start_supervised!(
      {Mnemosyne.Supervisor, name: @sup, config: config, llm: Model, embedding: Model}
    )

    assert {:ok, _} =
             Mnemosyne.open_repo(id,
               supervisor: @sup,
               backend: {Backend, repo: repo, tenant_id: id},
               access_control: [],
               notifier: Notifier
             )

    opts = [supervisor: @sup, authorization: %{principal: "worker", repos: [id], groups: []}]
    {:ok, state} = Backend.init(repo: repo, tenant_id: id, repo_id: id)
    {:ok, id: id, opts: opts, state: state}
  end

  defp worker(ctx, operation, extra \\ []) do
    Task.async(fn ->
      Process.put(:probe_repo, ctx.repo)
      apply(Maintenance, operation, [ctx.id, extra ++ ctx.opts])
    end)
  end

  defp prompt(%Task{pid: pid}) do
    assert_receive {:prompt, ^pid, false, false, messages}, 3_000
    messages
  end

  defp reply(task, content) do
    send(task.pid, {:reply, content})
    Task.await(task, 5_000)
  end

  test "scope_precedes_limit_and_prompt", %{id: id, opts: opts, state: s} = ctx do
    for {scope, suffix, audience} <- [
          {%{s | tenant_id: id <> "-other"}, "tenant", :repo},
          {%{s | repo_id: id <> "-other"}, "repo", :repo},
          {s, "private", [{"org", "private"}]}
        ] do
      prefix = id <> "-" <> suffix

      nodes = [
        %Tag{
          id: prefix,
          label: "Application Programming Interface",
          aliases: ["API"],
          created_at: @old
        },
        %Intent{id: prefix <> "i", description: suffix, embedding: @vector, created_at: @old},
        %Semantic{
          id: prefix <> "s",
          proposition: suffix,
          confidence: 1.0,
          embedding: @vector,
          created_at: @old
        }
      ]

      metadata = Map.new(nodes, &{&1.id, NodeMetadata.new(audience: audience, created_at: @old)})

      assert {:ok, _} =
               Backend.apply_changeset(
                 %Changeset{
                   additions: nodes,
                   links: [{prefix, prefix <> "s", :membership}],
                   metadata: metadata
                 },
                 scope
               )
    end

    for n <- 1..6 do
      decoy = id <> "-hidden-#{n}"
      tag = %Tag{id: decoy, label: "APIs", created_at: @old}
      meta = NodeMetadata.new(audience: [{"org", "private-#{n}"}])

      assert {:ok, _} =
               Backend.apply_changeset(
                 %Changeset{additions: [tag], metadata: %{decoy => meta}},
                 s
               )
    end

    short = id <> "-short"
    long = id <> "-long"
    older = id <> "-older"
    newer = id <> "-newer"
    a = id <> "-x"
    b = id <> "-y"

    nodes = [
      %Tag{id: short, label: "API", created_at: @old},
      %Tag{id: long, label: "API Gateway", created_at: @new},
      %Intent{id: older, description: "Route traffic", embedding: @vector, created_at: @old},
      %Intent{id: newer, description: "Forward requests", embedding: @neighbor, created_at: @new},
      %Semantic{
        id: a,
        proposition: "First",
        confidence: 1.0,
        embedding: @vector,
        created_at: @old
      },
      %Semantic{
        id: b,
        proposition: "Second",
        confidence: 1.0,
        embedding: @neighbor,
        created_at: @new
      }
    ]

    # The older nodes are unclassified V2 rows. The new ones explicitly belong to :repo.
    metadata =
      Map.new(nodes, fn node ->
        audience = if node.created_at == @new, do: :repo
        {node.id, NodeMetadata.new(audience: audience, created_at: node.created_at)}
      end)

    cs = %Changeset{
      additions: nodes,
      metadata: metadata,
      links: [{short, a, :membership}, {long, b, :membership}]
    }

    assert {:ok, _} = Backend.apply_changeset(cs, s)
    assert {:ok, %Tag{}} = Mnemosyne.get_node(id, short, opts)
    assert {:ok, before} = Maintenance.pending(id, opts)

    for op <- [:pending, :consolidate_tags, :consolidate_intents, :consolidate_semantics],
        auth <- [nil, %{principal: "outsider", repos: [], groups: []}] do
      assert {:error, %AccessError{}} =
               apply(Maintenance, op, [id, Keyword.put(opts, :authorization, auth)])
    end

    assert {:ok, ^before} = Maintenance.pending(id, opts)

    tags = worker(ctx, :consolidate_tags)

    assert prompt(tags) ==
             MergeTag.build_messages(%{
               tag: %{label: "api", facts: ["First"]},
               candidates: [%{label: "api gateway", facts: ["Second"]}]
             })

    assert {:ok, %{merged: 1}} = reply(tags, %{match: 1})
    assert {:ok, %Tag{aliases: ["api"]}} = Mnemosyne.get_node(id, long, opts)
    assert {:ok, nil} = Mnemosyne.get_node(id, short, opts)

    intents = worker(ctx, :consolidate_intents)

    assert prompt(intents) ==
             MergeIntent.build_messages(%{
               existing_intent: "Route traffic",
               new_intent: "Forward requests"
             })

    assert {:ok, %{merged: 1}} = reply(intents, %{merged_intent: "Route requests"})
    assert {:ok, %Intent{description: "Route requests"}} = Mnemosyne.get_node(id, older, opts)
    assert {:ok, nil} = Mnemosyne.get_node(id, newer, opts)

    facts = worker(ctx, :consolidate_semantics)
    assert prompt(facts) == MergeSemantic.build_messages(%{earlier: "First", later: "Second"})

    assert {:ok, %{merged: 1}} =
             reply(facts, %{merged_statement: "Combined", relationship: "UPDATE_SAME_FACT"})

    assert {:ok, [%Semantic{proposition: "Combined"}]} =
             Mnemosyne.get_nodes_by_type(id, [:semantic], opts)

    assert {:ok, %Semantic{proposition: "private"}, _} = Backend.get_node(id <> "-privates", s)

    # The merged proposition changed the surviving tag's prompt evidence.
    assert {:ok, %{tags: 1, intents: 0, semantics: 0}} = Maintenance.pending(id, opts)

    assert {:ok, %{checked: 1, merged: 0, remaining?: false}} =
             Maintenance.consolidate_tags(id, opts)

    assert {:ok, @empty} = Maintenance.pending(id, opts)
    refute_received {:prompt, _, _, _, _}
  end

  test "worker_exit_and_late_reply", %{id: id, opts: opts, state: s, repo: repo} = ctx do
    short = id <> "-a"
    long = id <> "-b"
    a = id <> "-x"
    b = id <> "-y"

    nodes = [
      %Tag{id: short, label: "MCP", created_at: @old},
      %Tag{id: long, label: "Model Context Protocol", created_at: @new},
      %Semantic{
        id: a,
        proposition: "First",
        confidence: 1.0,
        embedding: @vector,
        created_at: @old
      },
      %Semantic{
        id: b,
        proposition: "Second",
        confidence: 1.0,
        embedding: @neighbor,
        created_at: @new
      }
    ]

    metadata =
      Map.new(nodes, &{&1.id, NodeMetadata.new(access_count: 2, created_at: &1.created_at)})

    graph = %Changeset{
      additions: nodes,
      metadata: metadata,
      links: [{a, short, :membership}, {b, long, :membership}]
    }

    expect(Ingestion, :run, fn _, _ -> {:ok, graph} end)

    trajectory = %Trajectory{
      source_id: id,
      goal: "Remember",
      steps: [%{observation: "One", action: "Save"}],
      audience: :repo
    }

    assert {:ok, receipt} = Mnemosyne.ingest(id, trajectory, opts)
    assert {:ok, %Tag{}} = Mnemosyne.get_node(id, short, opts)
    assert {:ok, %{tags: 2, semantics: 2}} = Maintenance.pending(id, opts)

    abandoned = worker(ctx, :consolidate_tags, batch_size: 1)
    messages = prompt(abandoned)
    Task.shutdown(abandoned, :brutal_kill)
    late = worker(ctx, :consolidate_tags, batch_size: 1)
    assert prompt(late) == messages
    assert {:ok, %{checked: 0, remaining?: false}} = Maintenance.consolidate_tags(id, opts)
    assert {:ok, %{tags: 2}} = Maintenance.pending(id, opts)

    leased =
      from w in "mnemosyne_maintenance_work",
        where: w.tenant_id == ^id and w.operation == "tags" and not is_nil(w.lease_token)

    past =
      if repo.__adapter__() == Ecto.Adapters.SQLite3, do: DateTime.to_iso8601(@old), else: @old

    assert {2, _} = repo.update_all(leased, set: [leased_until: past])
    resumed = worker(ctx, :consolidate_tags)
    assert prompt(resumed) == messages
    assert {:ok, %{merged: 1, remaining?: false}} = reply(resumed, %{match: 1})
    assert {:ok, %{checked: 1, merged: 0, skipped: 1}} = reply(late, %{match: 1})
    assert {:ok, %{^long => %{access_count: 4}}, _} = Backend.get_metadata([long], s)
    assert {:ok, ^receipt} = Mnemosyne.ingest(id, trajectory, opts)
    assert {:ok, nil} = Mnemosyne.get_node(id, short, opts)

    rejection = worker(ctx, :consolidate_semantics)
    prompt(rejection)

    assert {:ok, %{checked: 2, merged: 0, remaining?: false}} =
             reply(rejection, %{merged_statement: "", relationship: "WEAK_RELATED_STITCH_RISK"})

    assert {:ok, @empty} = Maintenance.pending(id, opts)
    assert {:ok, %{checked: 0, remaining?: false}} = Maintenance.consolidate_semantics(id, opts)
    refute_received {:prompt, _, _, _, _}
    assert :ok = Mnemosyne.repair_graph(id, opts)
    assert_receive {:repair_completed, _, _}, 3_000
    assert :ok = Mnemosyne.decay_nodes(id, opts ++ [threshold: 0.0])
    assert_receive {:decay_completed, _, _}, 3_000
    assert {:ok, %{deleted_ids: deleted}} = Mnemosyne.forget(id, id, opts)
    assert Enum.sort(deleted) == Enum.sort([a, b, long])
    assert {:ok, @empty} = Maintenance.pending(id, opts)
  end
end
