defmodule MnemosyneEcto.Migrations.V3 do
  @moduledoc false
  use Ecto.Migration

  import Ecto.Query, only: [from: 2]

  @doc """
  Adds scoped node identity and revisions, typed edges, lexical tag keys, pending
  maintenance work and per-scope backfill progress.

  Purely additive: legacy JSON links, metadata and ingestion records are left
  untouched. Every scope that already holds nodes gets one incomplete backfill
  row (`phase: "edges"`, no cursor, not ready); scopes without nodes have no row.
  Composite foreign keys and checks are written as raw DDL because SQLite cannot
  add them after table creation and `ecto_sqlite3` only supports two-column
  composite references.
  """
  @spec up(keyword()) :: :ok
  def up(opts) do
    prefix = prefix!(opts)
    nodes = "#{prefix}nodes"
    sql = sql_types(repo().__adapter__())

    create unique_index(nodes, [:tenant_id, :repo_id, :id], name: "#{prefix}nodes_scope_index")

    # Keep high-fanout revision writes off rows indexed by pgvector.
    execute """
    CREATE TABLE "#{prefix}node_maintenance" (
      tenant_id TEXT NOT NULL,
      repo_id TEXT NOT NULL,
      node_id TEXT NOT NULL,
      revision #{sql.integer} NOT NULL DEFAULT 0,
      negative_digest #{sql.binary},
      PRIMARY KEY (tenant_id, repo_id, node_id),
      #{node_reference(prefix, "node_id")}
    )
    """

    execute """
    CREATE TABLE "#{prefix}edges" (
      tenant_id TEXT NOT NULL,
      repo_id TEXT NOT NULL,
      node_a TEXT NOT NULL,
      node_b TEXT NOT NULL,
      type TEXT NOT NULL,
      PRIMARY KEY (tenant_id, repo_id, node_a, type, node_b),
      CONSTRAINT "#{prefix}edges_canonical_check" CHECK (node_a < node_b#{sql.byte_order}),
      CONSTRAINT "#{prefix}edges_type_check"
        CHECK (type IN ('membership', 'hierarchical', 'provenance', 'sibling')),
      #{node_reference(prefix, "node_a")},
      #{node_reference(prefix, "node_b")}
    )
    """

    create index("#{prefix}edges", [:tenant_id, :repo_id, :node_b, :type, :node_a],
             name: "#{prefix}edges_reverse_index"
           )

    execute """
    CREATE TABLE "#{prefix}tag_keys" (
      tenant_id TEXT NOT NULL,
      repo_id TEXT NOT NULL,
      audience_key #{sql.binary} NOT NULL,
      kind TEXT NOT NULL,
      value TEXT NOT NULL,
      node_id TEXT NOT NULL,
      PRIMARY KEY (tenant_id, repo_id, audience_key, kind, value, node_id),
      #{node_reference(prefix, "node_id")}
    )
    """

    create index("#{prefix}tag_keys", [:tenant_id, :repo_id, :node_id],
             name: "#{prefix}tag_keys_node_index"
           )

    create unique_index("#{prefix}tag_keys", [:tenant_id, :repo_id, :audience_key, :value],
             name: "#{prefix}tag_keys_owner_index",
             where: "kind = 'owner'"
           )

    execute """
    CREATE TABLE "#{prefix}maintenance_work" (
      tenant_id TEXT NOT NULL,
      repo_id TEXT NOT NULL,
      node_id TEXT NOT NULL,
      operation TEXT NOT NULL,
      revision #{sql.integer} NOT NULL,
      available_at #{sql.timestamp} NOT NULL,
      leased_until #{sql.timestamp},
      lease_token #{sql.binary},
      PRIMARY KEY (tenant_id, repo_id, node_id, operation),
      CONSTRAINT "#{prefix}maintenance_work_operation_check"
        CHECK (operation IN ('tags', 'intents', 'semantics')),
      #{node_reference(prefix, "node_id")}
    )
    """

    create index(
             "#{prefix}maintenance_work",
             [:tenant_id, :repo_id, :operation, :available_at, :node_id],
             name: "#{prefix}maintenance_work_claim_index"
           )

    create table("#{prefix}maintenance_backfill", primary_key: false) do
      add :tenant_id, :text, null: false, primary_key: true
      add :repo_id, :text, null: false, primary_key: true
      add :phase, :text, null: false
      add :cursor, :text
      add :ready, :boolean, null: false, default: false
    end

    execute """
    INSERT INTO "#{prefix}maintenance_backfill" (tenant_id, repo_id, phase, ready)
    SELECT DISTINCT tenant_id, repo_id, 'edges', FALSE FROM "#{nodes}"
    """

    :ok
  end

  @doc """
  Drops every V3 structure, restoring the V2 schema. Legacy JSON is untouched.

  Raises `Ecto.MigrationError` once V3 storage is live, meaning a backfill scope
  was activated or nodes exist in a scope V3 never seeded (written after V3).
  Their adjacency lives only in V3 tables, so a schema-only rollback would lose it.
  """
  @spec down(keyword()) :: :ok
  def down(opts) do
    prefix = prefix!(opts)
    nodes = "#{prefix}nodes"

    refuse_live_storage!(prefix)

    drop table("#{prefix}maintenance_backfill")
    drop table("#{prefix}maintenance_work")
    drop table("#{prefix}tag_keys")
    drop table("#{prefix}edges")
    drop table("#{prefix}node_maintenance")
    drop index(nodes, [:tenant_id, :repo_id, :id], name: "#{prefix}nodes_scope_index")

    :ok
  end

  defp refuse_live_storage!(prefix) do
    backfill = "#{prefix}maintenance_backfill"
    activated = from b in backfill, where: b.ready == type(^true, :boolean)

    unseeded =
      from(n in "#{prefix}nodes",
        as: :node,
        where:
          not exists(
            from(b in backfill,
              where: b.tenant_id == parent_as(:node).tenant_id,
              where: b.repo_id == parent_as(:node).repo_id,
              select: 1
            )
          )
      )

    if repo().exists?(activated) or repo().exists?(unseeded) do
      raise Ecto.MigrationError,
            "refusing to roll back V3 for prefix #{inspect(prefix)}: graph storage is live " <>
              "(an activated backfill scope or nodes written after V3). Restore a backup " <>
              "or a verified reverse export instead of a schema-only rollback."
    end
  end

  defp prefix!(opts) do
    prefix = Keyword.get(opts, :prefix, "mnemosyne_")

    if is_binary(prefix) and prefix =~ ~r/\A[A-Za-z0-9_]*\z/ do
      prefix
    else
      raise ArgumentError,
            "V3 table prefix must contain only ASCII letters, digits and underscores, " <>
              "got: #{inspect(prefix)}"
    end
  end

  defp node_reference(prefix, column) do
    ~s|FOREIGN KEY (tenant_id, repo_id, #{column}) | <>
      ~s|REFERENCES "#{prefix}nodes" (tenant_id, repo_id, id) ON DELETE CASCADE|
  end

  # Canonical endpoints compare in byte order; PostgreSQL needs the C collation for that.
  defp sql_types(Ecto.Adapters.Postgres),
    do: %{
      integer: "bigint",
      binary: "bytea",
      timestamp: "timestamptz",
      byte_order: ~S( COLLATE "C")
    }

  defp sql_types(Ecto.Adapters.SQLite3),
    do: %{integer: "INTEGER", binary: "BLOB", timestamp: "TEXT", byte_order: ""}
end
