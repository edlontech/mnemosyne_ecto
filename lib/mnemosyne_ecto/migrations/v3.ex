defmodule MnemosyneEcto.Migrations.V3 do
  @moduledoc false
  use Ecto.Migration

  @doc """
  Adds scoped node identity, typed edges and exact tag keys. Legacy links,
  metadata and receipts are preserved.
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

    add_decay_index(opts)
  end

  @doc "Adds indexed deadlines to an existing pre-decay V3 install, seeding older nodes for bounded rechecks."
  @spec add_decay_index(keyword()) :: :ok
  def add_decay_index(opts) do
    prefix = prefix!(opts)

    execute """
    CREATE TABLE "#{prefix}decay" (
      tenant_id TEXT NOT NULL,
      repo_id TEXT NOT NULL,
      node_id TEXT NOT NULL,
      type TEXT NOT NULL,
      policy TEXT NOT NULL,
      decay_at BIGINT NOT NULL,
      PRIMARY KEY (tenant_id, repo_id, node_id),
      #{node_reference(prefix, "node_id")}
    )
    """

    execute """
    INSERT INTO "#{prefix}decay" (tenant_id, repo_id, node_id, type, policy, decay_at)
    SELECT tenant_id, repo_id, id, type, '', 0 FROM "#{prefix}nodes"
    """

    create index("#{prefix}decay", [:tenant_id, :repo_id, :type, :policy, :decay_at, :node_id],
             name: "#{prefix}decay_due_index"
           )

    :ok
  end

  @doc """
  Drops every V3 structure, restoring the V2 schema. Legacy JSON is untouched.

  Raises `Ecto.MigrationError` for a populated graph. V3 writes do not update
  the legacy JSON, so a schema-only downgrade could discard edges.
  """
  @spec down(keyword()) :: :ok
  def down(opts) do
    prefix = prefix!(opts)
    nodes = "#{prefix}nodes"

    if repo().exists?(nodes) do
      raise Ecto.MigrationError,
            "refusing to roll back V3 for prefix #{inspect(prefix)}: graph contains nodes. " <>
              "Restore a backup or use a verified reverse export."
    end

    drop_if_exists table("#{prefix}decay")
    drop table("#{prefix}tag_keys")
    drop table("#{prefix}edges")
    drop index(nodes, [:tenant_id, :repo_id, :id], name: "#{prefix}nodes_scope_index")

    :ok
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
      binary: "bytea",
      byte_order: ~S( COLLATE "C")
    }

  defp sql_types(Ecto.Adapters.SQLite3),
    do: %{binary: "BLOB", byte_order: ""}
end
