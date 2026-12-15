defmodule MnemosyneEcto.Migrations do
  @current_version 3

  @moduledoc """
  Database-agnostic migrations for MnemosyneEcto tables and indexes.

  Write one migration in your application. `MnemosyneEcto.Adapter` emits the
  correct DDL for PostgreSQL with pgvector or SQLite with sqlite-vec. V1 creates
  all three dynamically prefixed tables: graph nodes, node metadata, and permanent
  ingestion records. V2 adds immutable audiences and JSON caller metadata.
  V3 adds typed edges and scoped tag keys. The migration does not copy
  legacy links. Complete the backfill before starting application traffic.

  ## Usage

      defmodule MyApp.Repo.Migrations.AddMnemosyne do
        use Ecto.Migration

        def up, do: MnemosyneEcto.Migrations.up(version: 3, embedding_dimensions: 1536)
        def down, do: MnemosyneEcto.Migrations.down(version: 1)
      end

  ## Upgrading V2 to V3

  Stop writers including recall accounting and maintenance, then back up the
  database. Use a new application migration for each existing prefix:

      def up, do: MnemosyneEcto.Migrations.up(version: 3, prefix: "mnemosyne_")
      def down, do: MnemosyneEcto.Migrations.down(version: 3, prefix: "mnemosyne_")

  Outside the migration, call `MnemosyneEcto.Backfill.run/1` per tenant and
  repo, or schedule `MnemosyneEcto.Backfill.step/1` with the returned cursor
  until `{:ok, :done}`. Stop and investigate errors. Check
  counts and receipts before starting V3 writers. Empty new scopes need no
  backfill. V3 refuses schema-only rollback if any nodes exist under the
  prefix because the JSON links may be stale. Restore a backup plus replay or use a verified
  reverse export instead. See [Updating to 0.7](updating-to-0-7.html)
  for the full procedure.

  ## Upgrading V1

  Add a new application migration calling `up(version: 2)` and `down(version: 2)`.
  Supply the same `:prefix` as the original migration. V2 preserves existing nodes
  and ingestion records; legacy audiences remain nil and custom metadata reads
  as an empty map. Complete the V3 upgrade above before starting this backend.

  Pre-ingestion schemas predating the rewritten V1 are not supported by this
  upgrade. Rolling back V2 removes audience labels and custom metadata; do not
  reopen formerly protected data without reviewing its access configuration.

  ## Options

    * `:version` - the target migration version (defaults to `#{@current_version}`)
    * `:embedding_dimensions` - required for V1; dimensionality of embedding vectors
    * `:index_type` - PostgreSQL only: `:hnsw` (default) or `:ivfflat`
    * `:hnsw_m` - PostgreSQL only: max number of connections per HNSW layer
    * `:hnsw_ef_construction` - PostgreSQL only: dynamic candidate list size for HNSW
    * `:ivfflat_lists` - PostgreSQL only: number of inverted lists for IVFFlat
    * `:prefix` - table name prefix, defaults to `"mnemosyne_"`

  SQLite uses a brute-force `vec_distance_cosine` scan, so PostgreSQL-only index
  options are ignored for SQLite repos.
  """
  use Ecto.Migration

  # Both adapter modules (Postgres/SQLite) are conditionally compiled depending on
  # whether their optional deps (pgvector / ecto_sqlite3) are present in the project.
  # `Adapter.for_repo/1` resolves the correct implementation at runtime from the
  # repo's Ecto adapter, so the compile-time references below are legitimately
  # to a module that may be absent (e.g. Postgres in a SQLite-only project).
  # Silence the resulting "module is not available" warnings.
  @compile {:no_warn_undefined, [MnemosyneEcto.Adapter.Postgres, MnemosyneEcto.Adapter.SQLite]}

  alias MnemosyneEcto.Adapter

  @version_modules %{
    1 => MnemosyneEcto.Migrations.V1,
    2 => MnemosyneEcto.Migrations.V2,
    3 => MnemosyneEcto.Migrations.V3
  }

  @doc "Returns the current migration version."
  @spec current_version() :: pos_integer()
  def current_version, do: @current_version

  @doc """
  Runs the `up` migration for the given version.

  Executes all migration versions from the currently migrated version
  up to the target version sequentially. A target at or below the migrated
  version is a no-op, so an older upgrade migration never lowers the recorded
  version of an install created at a newer version.
  """
  @spec up(keyword()) :: :ok
  def up(opts \\ []) do
    version = Keyword.get(opts, :version, @current_version)
    prefix = Keyword.get(opts, :prefix, "mnemosyne_")
    adapter = Adapter.for_repo(repo())

    initial = adapter.migrated_version(repo(), prefix)

    if version > initial do
      Enum.each((initial + 1)..version//1, fn vsn ->
        module = Map.fetch!(@version_modules, vsn)
        module.up(opts)
      end)

      adapter.set_version(prefix, version)
    end

    :ok
  end

  @doc """
  Runs the `down` migration for the given version.

  Rolls back from the currently migrated version down to the target version.
  When called with `version: 1`, it rolls back V1 (dropping all tables).
  """
  @spec down(keyword()) :: :ok
  def down(opts \\ []) do
    version = Keyword.get(opts, :version, @current_version)
    prefix = Keyword.get(opts, :prefix, "mnemosyne_")
    adapter = Adapter.for_repo(repo())

    current = adapter.migrated_version(repo(), prefix)

    Enum.each(current..version//-1, fn vsn ->
      module = Map.fetch!(@version_modules, vsn)
      module.down(opts)
    end)

    if version <= 1 do
      adapter.teardown(prefix)
    else
      adapter.set_version(prefix, version - 1)
    end

    :ok
  end

  @doc """
  Returns the version that has been migrated for the given prefix.

  Returns 0 if no migrations have run.
  """
  @spec migrated_version(Ecto.Repo.t(), String.t()) :: non_neg_integer()
  def migrated_version(repo, prefix \\ "mnemosyne_") do
    Adapter.for_repo(repo).migrated_version(repo, prefix)
  end
end
