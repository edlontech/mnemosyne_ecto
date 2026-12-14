# Opt-in hub merge benchmark. See benchmark/maintenance.md for the method,
# reproduction steps and recorded results.
#
#     MIX_ENV=test mix run --no-start benchmark/maintenance.exs
#
# BENCH_SIZES (default 1000,10000,100000), BENCH_ADAPTERS (postgres,sqlite)
# and BENCH_DIMS (384) select the runs. Every run creates a fresh table prefix
# inside a sandbox transaction that is rolled back, so nothing is kept.

defmodule MaintenanceBench.Install do
  @moduledoc false
  use Ecto.Migration

  def up do
    {prefix, dims} = :persistent_term.get(__MODULE__)

    MnemosyneEcto.Migrations.up(embedding_dimensions: dims, prefix: prefix)
  end
end

defmodule MaintenanceBench.LLM do
  @moduledoc false
  @behaviour Mnemosyne.LLM

  @impl true
  def chat(_messages, _opts), do: raise("unstructured LLM call")

  @impl true
  def chat_structured(_messages, _schema, _opts) do
    content = %{merged_statement: "Flags gate releases", relationship: "UPDATE_SAME_FACT"}
    {:ok, %Mnemosyne.LLM.Response{content: content, model: "bench-llm", usage: %{}}}
  end
end

defmodule MaintenanceBench.Embedding do
  @moduledoc false
  @behaviour Mnemosyne.Embedding

  @impl true
  def embed(text, opts), do: embed_batch([text], opts)

  @impl true
  def embed_batch(texts, _opts) do
    vectors = Enum.map(texts, fn _ -> MaintenanceBench.basis(0) end)
    {:ok, %Mnemosyne.Embedding.Response{vectors: vectors, model: "bench-embedding", usage: %{}}}
  end
end

defmodule MaintenanceBench do
  @moduledoc false

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Intent
  alias Mnemosyne.Graph.Node.Semantic
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.IngestionReceipt
  alias Mnemosyne.Maintenance
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @repos %{
    "postgres" => MnemosyneEcto.TestRepo.Postgres,
    "sqlite" => MnemosyneEcto.TestRepo.SQLite
  }
  @old ~U[2024-01-01 00:00:00.000000Z]
  @new ~U[2024-02-01 00:00:00.000000Z]
  @chunk 3000

  def main do
    Mix.env() == :test || raise "run with MIX_ENV=test; the benchmark repos use the SQL sandbox"

    {:ok, _} = Application.ensure_all_started(:mnemosyne_ecto)
    Logger.configure(level: :warning)

    sizes = env("BENCH_SIZES", "1000,10000,100000") |> Enum.map(&String.to_integer/1)
    adapters = env("BENCH_ADAPTERS", "postgres,sqlite")
    dims = "BENCH_DIMS" |> System.get_env("384") |> String.to_integer()
    :persistent_term.put({__MODULE__, :dims}, dims)

    sup = :mnemosyne_maintenance_bench

    {:ok, _} =
      Mnemosyne.Supervisor.start_link(
        name: sup,
        config: config(),
        llm: MaintenanceBench.LLM,
        embedding: MaintenanceBench.Embedding
      )

    IO.puts("# #{header()}")

    for name <- adapters do
      repo = Map.fetch!(@repos, name)
      Sandbox.mode(repo, :manual)
      :ok = Sandbox.checkout(repo)
      IO.puts("\n## #{name}: #{server(repo)}")
      Sandbox.checkin(repo)

      IO.puts(
        "\n| nodes | phase | result | wall ms | SQL | SQL ms | rows | row KiB | embeddings | BEAM peak KiB | model calls | pending after |"
      )

      IO.puts("|---|---|---|---|---|---|---|---|---|---|---|---|")
      plans = for n <- sizes, do: run(repo, sup, n, dims)

      IO.puts(
        "\n### #{name} plans, #{List.last(sizes)} nodes, three slowest statements per phase"
      )

      Enum.each(List.last(plans), &print_plans/1)
    end
  end

  defp run(repo, sup, n, dims) do
    :ok = Sandbox.checkout(repo, ownership_timeout: :infinity, mode: :immediate)
    Sandbox.mode(repo, {:shared, self()})

    try do
      prefix = "bench#{dims}_#{System.unique_integer([:positive])}_"
      :persistent_term.put(MaintenanceBench.Install, {prefix, dims})

      Ecto.Migrator.up(repo, 40_000_000_000_000, MaintenanceBench.Install,
        log: false,
        migration_lock: false
      )

      scope = "bench-#{n}"
      {:ok, state} = Backend.init(repo: repo, tenant_id: scope, repo_id: scope, prefix: prefix)
      {load_us, counts} = :timer.tc(fn -> load(state, n, dims) end)

      analyze(state)
      IO.puts("| #{n} | fixture load | #{inspect(counts)} | #{ms(load_us)} | | | | | | | | |")

      {:ok, _} =
        Mnemosyne.open_repo(scope,
          supervisor: sup,
          backend: {Backend, repo: repo, tenant_id: scope, prefix: prefix}
        )

      phases = [
        {"semantics B=1 (pair)",
         fn -> Maintenance.consolidate_semantics(scope, batch(sup, 1)) end},
        {"intents B=1 (pair)", fn -> Maintenance.consolidate_intents(scope, batch(sup, 1)) end},
        {"tags B=1 (hub merge)", fn -> Maintenance.consolidate_tags(scope, batch(sup, 1)) end},
        {"semantics B=25 (hub fallout)",
         fn -> Maintenance.consolidate_semantics(scope, batch(sup, 25)) end}
      ]

      ingestions =
        for k <- 1..3,
            do: {"ingestion #{k} (3 nodes)", fn -> ingest(state, k, dims) end}

      plans =
        for {phase, fun} <- phases ++ ingestions do
          stats = measure(repo, fun)
          {:ok, pending, _} = Backend.pending(state)
          print_row(n, phase, stats, pending)
          {phase, stats.slowest}
        end

      :ok = Mnemosyne.close_repo(scope, supervisor: sup)

      # Work.touch removes its temporary ID set. Restore just its shape for EXPLAIN.
      if repo.__adapter__() == Ecto.Adapters.SQLite3 do
        repo.query!(
          "CREATE TEMP TABLE mnemosyne_work_touch_ids (tenant_id TEXT, repo_id TEXT, id TEXT PRIMARY KEY) WITHOUT ROWID"
        )
      end

      for {phase, statements} <- plans, do: {phase, explain(repo, statements)}
    after
      Sandbox.checkin(repo)
    end
  end

  defp batch(sup, size), do: [supervisor: sup, batch_size: size]

  # Targets are written by the backend, so they are the only queued work;
  # the rest is bulk-loaded. Composition: 10% hub facts, 5% facts of the tag
  # merged into the hub, 5% unrelated tags, 20% unrelated intents, the rest
  # unrelated facts, each a member of one unrelated tag.
  defp load(state, n, dims) do
    id = &"#{state.tenant_id}:#{&1}"

    targets = [
      %Tag{id: id.("keep"), label: "Feature Flag", created_at: @old},
      %Tag{id: id.("drop"), label: "Feature Flags", created_at: @new},
      %Semantic{id: id.("s1"), proposition: "Flags gate releases", confidence: 1.0},
      %Semantic{id: id.("s2"), proposition: "Releases use flags", confidence: 1.0},
      %Intent{id: id.("i1"), description: "Ship behind a flag"},
      %Intent{id: id.("i2"), description: "Release behind a flag"}
    ]

    targets =
      Enum.map(targets, fn
        %Tag{} = tag -> tag
        %Semantic{} = fact -> %{fact | embedding: basis(0), created_at: @old}
        %Intent{} = intent -> %{intent | embedding: basis(1), created_at: @old}
      end)

    {:ok, _} =
      Backend.apply_changeset(
        %Changeset{
          additions: targets,
          links: [{id.("s1"), id.("keep"), :membership}, {id.("s2"), id.("keep"), :membership}],
          metadata: Map.new(targets, &{&1.id, NodeMetadata.new(created_at: @old)})
        },
        state
      )

    hub = div(n, 10)
    dropped = div(n, 20)
    tags = max(div(n, 20), 1)
    intents = div(n, 5)
    facts = n - length(targets) - hub - dropped - tags - intents

    specs =
      Stream.concat([
        Stream.map(1..hub//1, &{"hub-#{&1}", "semantic", id.("keep")}),
        Stream.map(1..dropped//1, &{"dropped-#{&1}", "semantic", id.("drop")}),
        Stream.map(1..tags//1, &{"tag-#{&1}", "tag", nil}),
        Stream.map(1..intents//1, &{"intent-#{&1}", "intent", nil}),
        Stream.map(1..facts//1, &{"fact-#{&1}", "semantic", id.("tag-#{rem(&1, tags) + 1}")})
      ])

    specs
    |> Stream.with_index()
    |> Stream.chunk_every(@chunk)
    |> Stream.with_index()
    |> Enum.each(fn {chunk, batch} ->
      nodes = Enum.map(chunk, fn {spec, index} -> node_row(state, id, spec, index, dims) end)
      insert!(state, NodeQueries.source(state), nodes)

      # The sandbox transaction hides the new table from PostgreSQL auto-analyze.
      if state.adapter == MnemosyneEcto.Adapter.Postgres and rem(batch, 5) == 0 do
        state.repo.query!(~s(ANALYZE "#{state.prefix}nodes"), [], timeout: :infinity)
      end

      insert!(state, MetadataQueries.source(state), Enum.map(nodes, &metadata_row(state, &1)))

      edges = for {{key, _, tag}, _} <- chunk, tag, do: edge_row(state, id.(key), tag)
      insert!(state, "#{state.prefix}edges", edges)
    end)

    1..tags//1
    |> Stream.map(&%{id: id.("tag-#{&1}"), label: "topic#{&1}", aliases: []})
    |> Stream.chunk_every(500)
    |> Enum.each(fn chunk -> {:ok, _} = TagKeys.index(chunk, state) end)

    %{hub: hub + 2, dropped: dropped, tags: tags + 2, intents: intents + 2, facts: facts}
  end

  defp node_row(state, id, {key, type, _tag}, index, dims) do
    data =
      case type do
        "semantic" -> %{"proposition" => "#{key} proposition", "confidence" => 0.5}
        "intent" -> %{"description" => "#{key} description"}
        "tag" -> %{"label" => "topic#{String.trim_leading(key, "tag-")}", "aliases" => []}
      end

    embedding = if type == "tag", do: nil, else: random(index, dims)

    %{
      id: id.(key),
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      type: type,
      data: data,
      embedding: state.adapter.encode_embedding(embedding),
      links: %{},
      created_at: @new
    }
  end

  defp metadata_row(state, node) do
    %{
      tenant_id: state.tenant_id,
      node_id: node.id,
      custom: %{},
      access_count: 0,
      created_at: @new,
      cumulative_reward: 0.0,
      reward_count: 0
    }
  end

  defp edge_row(state, x, y) do
    [a, b] = Enum.sort([x, y])

    %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      node_a: a,
      node_b: b,
      type: "membership"
    }
  end

  defp insert!(_state, _source, []), do: :ok

  defp insert!(state, source, rows) do
    {count, _} = state.repo.insert_all(source, rows, timeout: :infinity)
    ^count = length(rows)
  end

  defp analyze(state) do
    case state.adapter do
      MnemosyneEcto.Adapter.Postgres ->
        for table <- ~W(nodes node_metadata node_maintenance edges tag_keys maintenance_work),
            do: state.repo.query!(~s(ANALYZE "#{state.prefix}#{table}"), [], timeout: :infinity)

      MnemosyneEcto.Adapter.SQLite ->
        state.repo.query!("ANALYZE", [], timeout: :infinity)
    end
  end

  # One public-ingest storage step: a new fact tagged "Feature Flag", which
  # reuses the hub by exact label, and a new intent.
  defp ingest(state, k, dims) do
    id = &"#{state.tenant_id}:ingest-#{k}-#{&1}"
    now = DateTime.utc_now()

    additions = [
      %Semantic{
        id: id.("fact"),
        proposition: "Flags gate release #{k}",
        confidence: 1.0,
        embedding: random(-k, dims),
        created_at: now
      },
      %Tag{id: id.("tag"), label: "Feature Flag", created_at: now},
      %Intent{
        id: id.("intent"),
        description: "Gate release #{k}",
        embedding: random(-k - 10, dims),
        created_at: now
      }
    ]

    changeset = %Changeset{
      additions: additions,
      links: [{id.("fact"), id.("tag"), :membership}],
      metadata: Map.new(additions, &{&1.id, NodeMetadata.new(created_at: now)})
    }

    source = "#{state.tenant_id}:source-#{k}"

    record = %{
      source_id: source,
      payload_digest: <<k>>,
      fingerprint_version: 1,
      audience: nil,
      receipt: %IngestionReceipt{
        source_id: source,
        node_ids: Enum.map(additions, & &1.id),
        stored_at: now
      }
    }

    {:ok, :inserted, receipt, _} = Backend.commit_ingestion(record, changeset, state)
    true = Enum.sort(receipt.node_ids) == [id.("fact"), id.("intent")]
    {:ok, receipt}
  end

  # Runs `fun` in a fresh process. Its garbage collections are traced for the
  # peak of heap, heap fragments and referenced binaries; repo statements and
  # maintenance batch events are summed while it runs.
  defp measure(repo, fun) do
    ref = make_ref()
    query = repo.config()[:telemetry_prefix] ++ [:query]
    batch = [:mnemosyne, :maintenance, :batch, :stop]
    :ok = :telemetry.attach_many(ref, [query, batch], &__MODULE__.forward/4, {self(), ref})

    try do
      {wall, {result, peak}} = :timer.tc(fn -> traced(fun) end)
      events = drain(ref, [])
      statements = for {:query, s} <- events, do: s
      model_calls = Enum.sum(for {:batch, calls} <- events, do: calls)

      %{
        result: result,
        wall_us: wall,
        peak: peak,
        sql: length(statements),
        sql_us: Enum.sum(Enum.map(statements, & &1.us)),
        rows: Enum.sum(Enum.map(statements, & &1.rows)),
        bytes: Enum.sum(Enum.map(statements, & &1.bytes)),
        embeddings: Enum.sum(Enum.map(statements, & &1.embeddings)),
        model_calls: model_calls,
        slowest:
          statements |> Enum.filter(&dml?(&1.sql)) |> Enum.sort_by(& &1.us, :desc) |> Enum.take(3)
      }
    after
      :telemetry.detach(ref)
    end
  end

  @doc false
  def forward([:mnemosyne, :maintenance, :batch, :stop], measurements, _meta, {pid, ref}),
    do: send(pid, {ref, {:batch, measurements.model_calls}})

  def forward(_event, measurements, meta, {pid, ref}) do
    {rows, embeddings, bytes} =
      case meta.result do
        {:ok, %{columns: columns, rows: rows}} when is_list(rows) ->
          {length(rows), embeddings(columns, rows), :erlang.external_size(rows)}

        _ ->
          {0, 0, 0}
      end

    us = System.convert_time_unit(measurements[:total_time] || 0, :native, :microsecond)

    statement = %{
      sql: meta.query,
      params: meta.params,
      us: us,
      rows: rows,
      bytes: bytes,
      embeddings: embeddings
    }

    send(pid, {ref, {:query, statement}})
  end

  defp embeddings(columns, rows) do
    case Enum.find_index(columns || [], &(&1 == "embedding")) do
      nil -> 0
      index -> Enum.count(rows, &(Enum.at(&1, index) != nil))
    end
  end

  defp drain(ref, acc) do
    receive do
      {^ref, event} -> drain(ref, [event | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp traced(fun) do
    parent = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        receive do: (:go -> :ok)
        {:ok, _} = result = fun.()
        {:memory, memory} = Process.info(self(), :memory)
        send(parent, {:traced, self(), result, memory})
      end)

    1 = :erlang.trace(pid, true, [:garbage_collection, {:tracer, self()}])
    send(pid, :go)
    await(pid, monitor, 0)
  end

  defp await(pid, monitor, peak) do
    receive do
      {:trace, ^pid, event, info} when event in [:gc_minor_start, :gc_major_start] ->
        words =
          Enum.sum(
            for key <- [
                  :heap_block_size,
                  :old_heap_block_size,
                  :mbuf_size,
                  :bin_vheap_size,
                  :bin_old_vheap_size
                ],
                do: Keyword.get(info, key, 0)
          )

        await(pid, monitor, max(peak, words * :erlang.system_info(:wordsize)))

      {:trace, ^pid, _event, _info} ->
        await(pid, monitor, peak)

      {:traced, ^pid, result, memory} ->
        Process.demonitor(monitor, [:flush])
        {result, max(peak, memory)}

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        raise "benchmark phase crashed: #{inspect(reason)}"
    end
  end

  defp dml?(sql), do: sql =~ ~r/^\s*(SELECT|INSERT|UPDATE|DELETE|WITH)/i

  defp explain(repo, statements) do
    prefix =
      if repo.__adapter__() == Ecto.Adapters.Postgres, do: "EXPLAIN ", else: "EXPLAIN QUERY PLAN "

    for statement <- statements do
      plan =
        case repo.query(prefix <> statement.sql, statement.params) do
          {:ok, %{rows: rows}} -> Enum.map_join(rows, "\n", &List.last/1)
          {:error, error} -> "EXPLAIN failed: #{Exception.message(error)}"
        end

      {statement, plan}
    end
  end

  defp print_row(n, phase, stats, pending) do
    result =
      case stats.result do
        {:ok, %{checked: c, merged: m}} -> "checked #{c}, merged #{m}"
        {:ok, %IngestionReceipt{node_ids: ids}} -> "#{length(ids)} receipt ids"
        other -> inspect(other)
      end

    cells = [
      n,
      phase,
      result,
      ms(stats.wall_us),
      stats.sql,
      ms(stats.sql_us),
      stats.rows,
      kib(stats.bytes),
      stats.embeddings,
      kib(stats.peak),
      stats.model_calls,
      "#{pending.tags}/#{pending.intents}/#{pending.semantics}"
    ]

    IO.puts("| " <> Enum.map_join(cells, " | ", &to_string/1) <> " |")
  end

  defp print_plans({phase, plans}) do
    IO.puts("\n#### #{phase}\n")

    for {statement, plan} <- plans do
      sql = statement.sql |> String.replace(~r/\s+/, " ") |> String.slice(0, 240)
      IO.puts("- #{ms(statement.us)} ms, #{statement.rows} rows: `#{sql}`")
      IO.puts("\n```\n#{plan}\n```\n")
    end
  end

  defp header do
    "OTP #{System.otp_release()}, Elixir #{System.version()}, " <>
      "#{:erlang.system_info(:system_architecture)}, " <>
      "#{System.schedulers_online()} schedulers, dims #{:persistent_term.get({__MODULE__, :dims})}"
  end

  defp server(MnemosyneEcto.TestRepo.Postgres = repo) do
    [[version]] = repo.query!("SHOW server_version").rows
    [[vector]] = repo.query!("SELECT extversion FROM pg_extension WHERE extname = 'vector'").rows
    "PostgreSQL #{version}, pgvector #{vector}"
  end

  defp server(repo) do
    [[version, vec]] = repo.query!("SELECT sqlite_version(), vec_version()").rows
    "SQLite #{version}, sqlite-vec #{vec}"
  end

  def basis(i) do
    dims = :persistent_term.get({__MODULE__, :dims})
    for j <- 0..(dims - 1), do: if(j == i, do: 1.0, else: 0.0)
  end

  # Deterministic per-node vectors, uniform in [-1, 1).
  defp random(seed, dims) do
    state = :rand.seed_s(:exsss, {seed, 22, 2026})

    {vector, _} =
      Enum.map_reduce(1..dims, state, fn _, s ->
        {x, s} = :rand.uniform_real_s(s)
        {2 * x - 1, s}
      end)

    vector
  end

  defp env(name, default), do: name |> System.get_env(default) |> String.split(",", trim: true)
  defp ms(us), do: Float.round(us / 1000, 1)
  defp kib(bytes), do: Float.round(bytes / 1024, 1)

  defp config do
    Zoi.parse!(Mnemosyne.Config.t(), %{
      llm: %{model: "bench-llm", opts: %{}},
      embedding: %{model: "bench-embedding", opts: %{}}
    })
  end
end

MaintenanceBench.main()
