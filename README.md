# MnemosyneEcto

> **Unreleased V3 branch.** The current Hex pair below does not include incremental maintenance. Core 0.11.0 lacks `Mnemosyne.MaintenanceBackend`. Do not deploy this branch with that dependency or run the V3 migration until compatible versions are available.

Database-agnostic Ecto backend for [Mnemosyne](https://github.com/edlontech/mnemosyne), the task-agnostic agentic memory library.

This library implements the `Mnemosyne.GraphBackend` behaviour and runs on either of two vector-capable engines. Configure your `Ecto.Repo` to choose the engine:

| Engine | Ecto adapter | Vector support | Required dep |
|--------|--------------|----------------|--------------|
| **PostgreSQL** | `Ecto.Adapters.Postgres` | [pgvector](https://github.com/pgvector/pgvector) (HNSW / IVFFlat) | `:pgvector` |
| **SQLite** | `Ecto.Adapters.SQLite3` | [sqlite-vec](https://github.com/asg017/sqlite-vec) (brute-force cosine) | `:ecto_sqlite3` |

The active engine is resolved at runtime from `repo.__adapter__()`. Engine-specific vector columns, similarity queries, migrations, and extension setup live behind `MnemosyneEcto.Adapter`.

## Installation

These are the published dependencies, not a way to install the unreleased V3 code. For local V3 testing, check out `feat/incremental-maintenance` in both sibling repositories. In a disposable checkout of this project, temporarily replace the `:mnemosyne` dependency with `{:mnemosyne, path: "../mnemosyne"}`. Verify `MIX_ENV=test mix run --no-start -e 'IO.inspect Mnemosyne.MaintenanceBackend.module_info(:compile)[:source]'` points to your sibling checkout. Keep the override out of commits and packages.

```elixir
def deps do
  [
    {:mnemosyne_ecto, "~> 0.7.0-rc.0"}, # x-release-please-version

    # For PostgreSQL:
    {:postgrex, ">= 0.0.0"},
    {:pgvector, "~> 0.3"},

    # For SQLite:
    {:ecto_sqlite3, "~> 0.24"}
  ]
end
```

`:pgvector` and `:ecto_sqlite3` are optional dependencies of `mnemosyne_ecto`; include only the ones for the engine you use. The `sqlite-vec` extension binary is downloaded automatically when `mnemosyne_ecto` compiles alongside `:ecto_sqlite3`.

## Choosing a database

You choose the database purely by which adapter your repo uses.

### PostgreSQL

```elixir
defmodule MyApp.Repo do
  use Ecto.Repo, otp_app: :my_app, adapter: Ecto.Adapters.Postgres
end
```

Ensure the `pgvector` extension is available in your PostgreSQL instance (v0.5+). The migration runs `CREATE EXTENSION IF NOT EXISTS vector` for you.

### SQLite

```elixir
defmodule MyApp.Repo do
  use Ecto.Repo, otp_app: :my_app, adapter: Ecto.Adapters.SQLite3
end
```

The `sqlite-vec` extension must be loaded on **every** connection via the repo's `:load_extensions` option:

```elixir
config :my_app, MyApp.Repo,
  database: "my_app.db",
  load_extensions: [MnemosyneEcto.SqliteVec.path()]
```

## Setup

### 1. Create a migration

For a **fresh V3 install**, create one migration and run `mix ecto.migrate`. Match the embedding dimensions to your model. An empty scope needs no backfill; its first graph write records readiness. For a populated database, follow the upgrade procedure below instead.

```elixir
defmodule MyApp.Repo.Migrations.AddMnemosyne do
  use Ecto.Migration

  def up, do: MnemosyneEcto.Migrations.up(version: 3, embedding_dimensions: 1536)
  def down, do: MnemosyneEcto.Migrations.down(version: 1)
end
```

#### Migration options

| Option | Default | Description |
|--------|---------|-------------|
| `:version` | `3` | Target migration version |
| `:embedding_dimensions` | -- (required) | Dimensionality of your embedding vectors |
| `:prefix` | `"mnemosyne_"` | Table name prefix |
| `:index_type` | `:hnsw` | **PostgreSQL only**: `:hnsw` or `:ivfflat` |
| `:hnsw_m` | pgvector default | **PostgreSQL only**: max connections per HNSW layer |
| `:hnsw_ef_construction` | pgvector default | **PostgreSQL only**: dynamic candidate list size for HNSW |
| `:ivfflat_lists` | pgvector default | **PostgreSQL only**: number of inverted lists for IVFFlat |

> SQLite uses a brute-force `vec_distance_cosine` scan that honors tenant, repository, and type SQL filters. PostgreSQL-only index options are ignored for SQLite repos.

### Upgrading populated V2 stores

1. Inventory every database and table prefix. Pause **all writers**, including recall access accounting, jobs, maintenance, imports, and old application instances. Keep traffic off these scopes until verification. Take a consistent backup and test restoration. Save per-scope node and metadata counts, ingestion receipts and the list of `(tenant_id, repo_id)` pairs. Include scopes known only to your application or receipts.
2. Add a new application migration per prefix, leaving the V2 migration intact. Use the same prefix everywhere. Run `mix ecto.migrate` with the new code and workers disabled. The migration creates the schema and records incomplete scopes. It does not convert the graph.

```elixir
defmodule MyApp.Repo.Migrations.UpgradeMemory do
  use Ecto.Migration

  def up, do: MnemosyneEcto.Migrations.up(version: 3, prefix: "mnemosyne_")
  def down, do: MnemosyneEcto.Migrations.down(version: 3, prefix: "mnemosyne_")
end
```

3. Enumerate scopes for each prefix. Compare against the inventory and investigate missing markers for populated scopes. For the default prefix:

```sql
SELECT tenant_id, repo_id FROM mnemosyne_nodes
UNION SELECT tenant_id, repo_id FROM mnemosyne_ingestions;

SELECT tenant_id, repo_id, phase, ready FROM mnemosyne_maintenance_backfill;
```

4. From a maintenance process with the Ecto repo running, call `step/1` repeatedly for **each** scope. Do not wrap the loop in an outer transaction. Each call commits a page with its opaque checkpoint. Rerun with the same scope after interruption. The process reads V2 links, builds typed edges and tag keys, seeds pending work, verifies both directions of adjacency and the inventory, then activates the scope. Duplicate tags are retained with one exact owner.

```elixir
defmodule MyApp.MemoryCutover do
  def run(opts) do
    case MnemosyneEcto.Backfill.step(opts) do
      {:ok, :more} -> run(opts)
      {:ok, :ready} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end
end

opts = [repo: MyApp.Repo, prefix: "mnemosyne_", tenant_id: "org-123",
        repo_id: "my-project", batch_size: 100]
:ok = MyApp.MemoryCutover.run(opts)
{:ok, state} = MnemosyneEcto.Backend.init(opts)
true = MnemosyneEcto.Backfill.ready?(state)
```

5. On error, keep writers stopped. For `:invalid_edge`, inspect both source endpoints, edge type, reciprocal links, scope and audience. Correct the source from trusted records before retrying. For `:edge_mismatch`, reconcile the reported missing or unexpected edge against the backup. For `:source_changed` or `:missing_checkpoint`, investigate the inventory and restore a known-good source if needed. Never force readiness, edit the cursor, or discard duplicates to pass verification.
6. Compare saved counts and exact receipts, check readiness for every scope, then start **only V3** application instances and resume workers. Old JSON links are no longer maintained. Before activation, `down(version: 3)` can undo the upgrade if no scope is live. Once activated, restore a backup plus replay or use a verified reverse export. **A schema-only downgrade cannot restore the graph.**

Development databases that ran an earlier draft of V3 with revisions on `nodes` need a fresh test store or an explicit conversion. Rerunning the same migration version is a no-op.

### 2. Configure the backend

Set the default backend in your supervision tree so you do not repeat it on every `open_repo` call:

```elixir
children = [
  {Mnemosyne.Supervisor,
    config: config,
    llm: MyApp.LLM,
    embedding: MyApp.Embedding,
    backend: {MnemosyneEcto.Backend, repo: MyApp.Repo}}
]
```

Then open a repo. `repo_id` is injected automatically from the first argument:

```elixir
# Single-tenant (the configured backend defaults tenant_id to "default")
{:ok, _pid} = Mnemosyne.open_repo("my-project")

# Multi-tenant (override the backend for this repository)
{:ok, _pid} =
  Mnemosyne.open_repo("my-project",
    backend: {MnemosyneEcto.Backend, repo: MyApp.Repo, tenant_id: "org-123"}
  )
```

#### Backend options

| Option | Default | Description |
|--------|---------|-------------|
| `:repo` | -- (required) | Your Ecto repo module (adapter selects the engine) |
| `:repo_id` | injected by `open_repo/1,2` | Logical repository identifier |
| `:tenant_id` | `"default"` | Tenant identifier for multi-tenant isolation |
| `:prefix` | `"mnemosyne_"` | Table name prefix (must match migration) |

## Trajectory ingestion

Use the public `Mnemosyne.ingest/3` API with a caller-owned completed `%Mnemosyne.Trajectory{}`. Through ordinary `MnemosyneEcto.Backend` configuration, it is a blocking stored-or-error boundary. On success, every returned node ID is immediately visible:

```elixir
trajectory = %Mnemosyne.Trajectory{
  source_id: "deploy-2026-08-26",
  goal: "Deploy the service",
  steps: [%{observation: "Health checks passed", action: "Completed deployment"}]
}

{:ok, receipt} = Mnemosyne.ingest("my-project", trajectory)

Enum.each(receipt.node_ids, fn node_id ->
  {:ok, _node} = Mnemosyne.get_node("my-project", node_id)
end)
```

The source key is scoped to the tenant, repository, and `source_id`. An equal retry returns the exact original receipt. Reusing that source ID with a different payload returns an ingestion conflict error without changing stored memory. The database is authoritative for concurrent callers: one writer stores the graph and receipt, and equal callers receive that stored receipt. Receipts survive repository restarts and graph-node deletion; an equal retry after deletion returns the historical receipt without recreating nodes. The same source ID remains independent across tenants and repositories.

PostgreSQL and SQLite expose the same behavior. SQLite internally retries one complete rolled-back transaction only when Exqlite raises its locked `"Database busy"` error. A second busy error or any nonmatching error remains a `StorageError`.

## Scheduling maintenance

Ingestion reuses exact labels and aliases within the same audience and commits pending work with the graph. Similar intents can coexist until an application worker runs. Resolve the correct tenant and open repo in trusted application code. Pass `supervisor:` when using a named supervisor and `authorization:` for protected scopes, including counts. Do not put credentials in job arguments.

```elixir
alias Mnemosyne.Maintenance

{:ok, counts} = Maintenance.pending("my-project")
{:ok, tags} = Maintenance.consolidate_tags("my-project", batch_size: 50)
{:ok, intents} = Maintenance.consolidate_intents("my-project", batch_size: 50)
{:ok, facts} = Maintenance.consolidate_semantics("my-project", batch_size: 25)
```

Run one operation per job outside any application transaction. Schedule another batch when `remaining?` is true. Surface errors to your runner for retry; earlier committed merges stand. Counts include delayed and leased work, whereas `remaining?` only covers immediately claimable items. Sweep all three operations periodically: a changed fact can wake a tag, a worker can die, or a notification can be lost. Claims expire after five minutes. Stale decisions cannot acknowledge newer work.

The asynchronous `Mnemosyne.consolidate_tags/2` and `Mnemosyne.consolidate_semantics/2` triggers run one batch, not a drain. Handle `:maintenance_busy` rather than assuming admission. See the core graph maintenance guide for an Oban example and [the hub benchmark](benchmark/maintenance.md) for SQL costs.

## Storage model

The configured prefix creates these tables:

| Table | Purpose |
|-------|---------|
| `#{prefix}nodes` | Graph nodes with JSON data and embeddings. Legacy links are ignored after cutover. |
| `#{prefix}edges` | Canonical typed pairs used to reconstruct public links. |
| `#{prefix}tag_keys` | Scoped lexical keys and exact label/alias owners. |
| `#{prefix}node_maintenance` | Revisions and rejection digests, separate from vector-indexed rows. |
| `#{prefix}maintenance_work` | Pending generations, retry times and leases. |
| `#{prefix}maintenance_backfill` | Per-scope phase, checkpoint and readiness. |
| `#{prefix}node_metadata` | Access/reward statistics, immutable audiences, and caller-owned custom metadata. |
| `#{prefix}ingestions` | Permanent ingestion records keyed by `tenant_id`, `repo_id`, and `source_id`. |

Each ingestion record stores the payload digest, fingerprint version, audience, ordered node IDs, and a microsecond-precision stored timestamp. It intentionally has no graph foreign key: receipt node IDs are historical output, so the receipt remains valid when graph nodes are deleted, decayed, consolidated, or repaired.

On PostgreSQL, vector indexes (HNSW or IVFFlat) are created per node type via partial indexes, avoiding the performance penalty of post-filtering across the full table. On SQLite, similarity search is an exact brute-force scan.

## Telemetry

`MnemosyneEcto.Telemetry` documents `get_ingestion` and `commit_ingestion` spans. They include tenant, repository, and source correlation; status metadata; and numeric record and node counts without payload or receipt contents.

## License

MIT
