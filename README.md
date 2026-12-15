# MnemosyneEcto

Database-agnostic Ecto backend for [Mnemosyne](https://github.com/edlontech/mnemosyne), the task-agnostic agentic memory library.

This library implements the `Mnemosyne.GraphBackend` behaviour and runs on either of two vector-capable engines. Configure your `Ecto.Repo` to choose the engine:

| Engine | Ecto adapter | Vector support | Required dep |
|--------|--------------|----------------|--------------|
| **PostgreSQL** | `Ecto.Adapters.Postgres` | [pgvector](https://github.com/pgvector/pgvector) (HNSW / IVFFlat) | `:pgvector` |
| **SQLite** | `Ecto.Adapters.SQLite3` | [sqlite-vec](https://github.com/asg017/sqlite-vec) (brute-force cosine) | `:ecto_sqlite3` |

The active engine is resolved at runtime from `repo.__adapter__()`. Engine-specific vector columns, similarity queries, migrations, and extension setup live behind `MnemosyneEcto.Adapter`.

## Installation

V3 requires `mnemosyne_ecto` 0.7, which pulls `{:mnemosyne, "~> 0.12.0-rc.1"}` from Hex. If you use 0.6, follow the [0.7 upgrade guide](guides/updating-to-0.7.md) before switching to V3.

```elixir
def deps do
  [
    {:mnemosyne_ecto, "~> 0.6.0"}, # x-release-please-version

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

For a **fresh install**, create one migration and run `mix ecto.migrate`.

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

## Decay and tag reuse

Ingestion reuses exact normalized tag labels and aliases within the same audience. Similar facts and intents remain separate. Ingestion does not enqueue background merges.

Call `Mnemosyne.decay_nodes/2` to prune low-value memories. Access and reward metadata remain available for scoring. See the core graph maintenance guide for decay, validation and repair.

## Storage model

The configured prefix creates these tables:

| Table | Purpose |
|-------|---------|
| `#{prefix}nodes` | Graph nodes with JSON data and embeddings. Legacy links are ignored after cutover. |
| `#{prefix}edges` | Canonical typed pairs used to reconstruct public links. |
| `#{prefix}tag_keys` | Scoped exact label and alias owners. |
| `#{prefix}node_metadata` | Access/reward statistics, immutable audiences, and caller-owned custom metadata. |
| `#{prefix}ingestions` | Permanent ingestion records keyed by `tenant_id`, `repo_id`, and `source_id`. |

Each ingestion record stores the payload digest, fingerprint version, audience, ordered node IDs, and a microsecond-precision stored timestamp. Receipt IDs are historical output, so the record remains valid when graph nodes are deleted, decayed, or repaired.

On PostgreSQL, vector indexes (HNSW or IVFFlat) are created per node type via partial indexes, avoiding the performance penalty of post-filtering across the full table. On SQLite, similarity search is an exact brute-force scan.

## Telemetry

`MnemosyneEcto.Telemetry` documents `get_ingestion` and `commit_ingestion` spans. They include tenant, repository, and source correlation; status metadata; and numeric record and node counts without payload or receipt contents.

## License

MIT
