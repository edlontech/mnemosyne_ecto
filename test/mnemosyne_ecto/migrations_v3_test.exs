defmodule MnemosyneEcto.MigrationsV3Test do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias MnemosyneEcto.Migrations
  alias MnemosyneEcto.TestRepo

  @at ~U[2026-01-01 00:00:00.000000Z]

  defmodule LegacyNode do
    use Ecto.Schema

    @primary_key false
    schema "legacy_nodes" do
      field :id, :string
      field :tenant_id, :string
      field :repo_id, :string
      field :type, :string
      field :data, :map
      field :links, :map
      field :created_at, :utc_datetime_usec
    end
  end

  defmodule LegacyMetadata do
    use Ecto.Schema

    @primary_key false
    schema "legacy_metadata" do
      field :tenant_id, :string
      field :node_id, :string
      field :access_count, :integer
      field :created_at, :utc_datetime_usec
      field :cumulative_reward, :float
      field :reward_count, :integer
      field :audience, :binary
      field :custom, :map
    end
  end

  defmodule LegacyIngestion do
    use Ecto.Schema

    @primary_key false
    schema "legacy_ingestions" do
      field :tenant_id, :string
      field :repo_id, :string
      field :source_id, :string
      field :payload_digest, :binary
      field :fingerprint_version, :integer
      field :node_ids, {:array, :string}
      field :stored_at, :utc_datetime_usec
      field :audience, :binary
    end
  end

  defmodule Work do
    use Ecto.Schema

    @primary_key false
    schema "work" do
      field :tenant_id, :string
      field :repo_id, :string
      field :node_id, :string
      field :operation, :string
      field :revision, :integer
      field :available_at, :utc_datetime_usec
    end
  end

  defmodule FreshInstall do
    use Ecto.Migration

    def up, do: Migrations.up(embedding_dimensions: 3, prefix: "v3fresh_")
    def down, do: Migrations.down(version: 3, prefix: "v3fresh_")
  end

  defmodule LegacyInstall do
    use Ecto.Migration

    def up, do: Migrations.up(version: 2, embedding_dimensions: 3, prefix: "v3legacy_")
    def down, do: Migrations.down(version: 1, prefix: "v3legacy_")
  end

  defmodule LegacyUpgrade do
    use Ecto.Migration

    def up, do: Migrations.up(version: 3, prefix: "v3legacy_")
    def down, do: Migrations.down(version: 3, prefix: "v3legacy_")
  end

  defmodule LegacyReapply do
    use Ecto.Migration

    def up, do: Migrations.up(prefix: "v3legacy_")
    def down, do: :ok
  end

  defmodule FreshOlderRequest do
    use Ecto.Migration

    def up, do: Migrations.up(version: 2, prefix: "v3fresh_")
    def down, do: :ok
  end

  defmodule FreshDirectDown do
    use Ecto.Migration

    def up, do: :ok
    def down, do: Migrations.V3.down(prefix: "v3fresh_")
  end

  describe "v3_install_upgrade_and_prefixes" do
    test "fresh installs and shipped prefixes reach V3 with empty readiness", %{repo: repo} do
      assert :ok = migrate(repo, 1, FreshInstall)

      assert Migrations.current_version() == 3
      assert Migrations.migrated_version(repo, "v3fresh_") == 3
      assert Migrations.migrated_version(repo) == 3

      if repo == TestRepo.Postgres do
        assert Migrations.migrated_version(repo, "integration_") == 3
      end

      assert backfill(repo, "v3fresh_") == []

      assert :ok = migrate(repo, 2, FreshOlderRequest)
      assert Migrations.migrated_version(repo, "v3fresh_") == 3
      assert backfill(repo, "v3fresh_") == []
    end

    test "V2 upgrade retains rows and marks only populated scopes incomplete, once", %{
      repo: repo
    } do
      assert :ok = migrate(repo, 1, LegacyInstall)
      populate_legacy(repo, "v3legacy_")
      before = snapshot(repo, "v3legacy_")

      assert :ok = migrate(repo, 2, LegacyUpgrade)

      assert Migrations.migrated_version(repo, "v3legacy_") == 3
      assert snapshot(repo, "v3legacy_") == before

      assert %{links: %{"membership" => ["tag-1"]}} =
               Enum.find(before.nodes, &(&1.id == "fact-1"))

      assert repo.all(
               from n in "v3legacy_nodes",
                 left_join: r in "v3legacy_node_maintenance",
                 on: r.node_id == n.id and r.tenant_id == n.tenant_id and r.repo_id == n.repo_id,
                 select: {coalesce(r.revision, 0), r.negative_digest}
             ) ==
               [{0, nil}, {0, nil}, {0, nil}]

      for table <- ~w(edges tag_keys node_maintenance maintenance_work) do
        assert repo.aggregate("v3legacy_#{table}", :count) == 0
      end

      assert backfill(repo, "v3legacy_") == [
               {"t1", "r1", "edges", nil, false},
               {"t1", "r2", "edges", nil, false}
             ]

      repo.update_all(from(b in "v3legacy_maintenance_backfill", where: b.repo_id == "r1"),
        set: [phase: "keys", cursor: "fact-1"]
      )

      assert :ok = migrate(repo, 3, LegacyReapply)

      assert backfill(repo, "v3legacy_") == [
               {"t1", "r1", "keys", "fact-1", false},
               {"t1", "r2", "edges", nil, false}
             ]
    end

    test "rollback before cutover restores V2 and is refused once a scope is activated", %{
      repo: repo
    } do
      assert :ok = migrate(repo, 1, LegacyInstall)
      populate_legacy(repo, "v3legacy_")
      before = snapshot(repo, "v3legacy_")
      assert :ok = migrate(repo, 2, LegacyUpgrade)

      assert :ok = rollback(repo, 2, LegacyUpgrade)
      assert Migrations.migrated_version(repo, "v3legacy_") == 2
      assert snapshot(repo, "v3legacy_") == before

      assert :ok = migrate(repo, 3, LegacyUpgrade)

      repo.update_all(
        from(b in "v3legacy_maintenance_backfill",
          update: [set: [phase: "done", ready: type(^true, :boolean)]]
        ),
        []
      )

      assert_raise Ecto.MigrationError, ~r/v3legacy_/, fn -> rollback(repo, 3, LegacyUpgrade) end
      assert Migrations.migrated_version(repo, "v3legacy_") == 3
      assert [{"t1", "r1", "done", nil, true}, _] = backfill(repo, "v3legacy_")
    end

    test "rollback is refused after a fresh install starts writing V3 data", %{repo: repo} do
      assert :ok = migrate(repo, 1, FreshInstall)
      assert :ok = rollback(repo, 1, FreshInstall)
      assert Migrations.migrated_version(repo, "v3fresh_") == 2

      assert :ok = migrate(repo, 2, FreshInstall)
      assert :ok = migrate(repo, 3, FreshDirectDown)
      insert_nodes(repo, "v3fresh_", [{"r1", "fresh-1"}])

      assert_raise Ecto.MigrationError, ~r/v3fresh_/, fn -> rollback(repo, 2, FreshInstall) end
      assert_raise Ecto.MigrationError, ~r/v3fresh_/, fn -> rollback(repo, 3, FreshDirectDown) end
      assert Migrations.migrated_version(repo, "v3fresh_") == 3
      assert backfill(repo, "v3fresh_") == []
    end
  end

  describe "v3 constraints" do
    setup %{repo: repo} do
      assert :ok = migrate(repo, 1, FreshInstall)
      :ok
    end

    test "edges are byte-order canonical, typed, unique, scoped and cascade", %{repo: repo} do
      insert_nodes(repo, "v3fresh_", [
        {"r1", "B"},
        {"r1", "a"},
        {"r1", "ab"},
        {"r1", "a-c"},
        {"r2", "x"}
      ])

      edges = "v3fresh_edges"

      assert insert(repo, edges, edge("r1", "B", "a", "membership")) == :ok
      assert insert(repo, edges, edge("r1", "B", "a", "provenance")) == :ok
      assert insert(repo, edges, edge("r1", "a-c", "ab", "hierarchical")) == :ok
      assert insert(repo, edges, edge("r1", "a", "ab", "sibling")) == :ok

      assert insert(repo, edges, edge("r1", "B", "a", "membership")) == :unique_violation
      assert insert(repo, edges, edge("r1", "a", "B", "membership")) == :check_violation
      assert insert(repo, edges, edge("r1", "a", "a", "sibling")) == :check_violation
      assert insert(repo, edges, edge("r1", "B", "a", "friend")) == :check_violation
      assert insert(repo, edges, edge("r1", "a", "x", "sibling")) == :foreign_key_violation
      assert insert(repo, edges, edge("r2", "a", "x", "sibling")) == :foreign_key_violation
      assert insert(repo, edges, edge("r1", "a", "missing", "sibling")) == :foreign_key_violation

      repo.delete_all(from n in "v3fresh_nodes", where: n.id == "a")

      assert repo.all(from e in edges, select: {e.node_a, e.node_b, e.type}) == [
               {"a-c", "ab", "hierarchical"}
             ]
    end

    test "tag keys allow one exact owner per scoped non-null audience and value", %{repo: repo} do
      insert_nodes(repo, "v3fresh_", [{"r1", "tag-a"}, {"r1", "tag-b"}, {"r2", "tag-c"}])
      keys = "v3fresh_tag_keys"

      assert insert(repo, keys, key("r1", "tag-a", "repo", "owner")) == :ok
      assert insert(repo, keys, key("r1", "tag-b", "repo", "owner")) == :unique_violation
      assert insert(repo, keys, key("r1", "tag-b", "private", "owner")) == :ok
      assert insert(repo, keys, key("r2", "tag-c", "repo", "owner")) == :ok
      assert insert(repo, keys, key("r1", "tag-a", "repo", "label")) == :ok
      assert insert(repo, keys, key("r1", "tag-b", "repo", "label")) == :ok
      assert insert(repo, keys, key("r1", "tag-b", "repo", "label")) == :unique_violation
      assert insert(repo, keys, key("r1", "tag-b", nil, "token")) == :not_null_violation
      assert insert(repo, keys, key("r1", "tag-c", "repo", "token")) == :foreign_key_violation

      repo.delete_all(from n in "v3fresh_nodes", where: n.id == "tag-a")

      assert insert(repo, keys, key("r1", "tag-b", "repo", "owner")) == :ok
    end

    test "pending work is unique per operation and subject, scoped and cascades", %{repo: repo} do
      insert_nodes(repo, "v3fresh_", [{"r1", "fact"}])
      revisions = "v3fresh_node_maintenance"
      row = %{tenant_id: "t1", repo_id: "r1", node_id: "fact"}
      assert insert(repo, revisions, row) == :ok
      assert insert(repo, revisions, row) == :unique_violation
      assert insert(repo, revisions, %{row | repo_id: "r2"}) == :foreign_key_violation
      assert repo.one(from r in revisions, select: {r.revision, r.negative_digest}) == {0, nil}
      work = {"v3fresh_maintenance_work", Work}

      for operation <- ~w(tags intents semantics) do
        assert insert(repo, work, work_item("r1", operation)) == :ok
      end

      assert insert(repo, work, work_item("r1", "tags")) == :unique_violation
      assert insert(repo, work, work_item("r1", "merges")) == :check_violation
      assert insert(repo, work, work_item("r2", "tags")) == :foreign_key_violation

      repo.delete_all(from n in "v3fresh_nodes", where: n.id == "fact")

      assert repo.aggregate("v3fresh_maintenance_work", :count) == 0
      assert repo.aggregate(revisions, :count) == 0
    end

    test "indexes cover scoped identity, both edge directions, owners and claim order", %{
      repo: repo
    } do
      expected = %{
        "nodes" => [{"tenant_id,repo_id,id", true, false}],
        "edges" => [
          {"tenant_id,repo_id,node_a,type,node_b", true, false},
          {"tenant_id,repo_id,node_b,type,node_a", false, false}
        ],
        "tag_keys" => [
          {"tenant_id,repo_id,audience_key,value", true, true},
          {"tenant_id,repo_id,node_id", false, false}
        ],
        "node_maintenance" => [{"tenant_id,repo_id,node_id", true, false}],
        "maintenance_work" => [
          {"tenant_id,repo_id,node_id,operation", true, false},
          {"tenant_id,repo_id,operation,available_at,node_id", false, false}
        ]
      }

      for {table, wanted} <- expected do
        assert wanted -- indexes(repo, "v3fresh_#{table}") == [], table
      end
    end
  end

  defp populate_legacy(repo, prefix) do
    repo.insert_all({"#{prefix}nodes", LegacyNode}, [
      node_row("r1", "tag-1"),
      node_row("r1", "fact-1", type: "semantic", links: %{"membership" => ["tag-1"]}),
      node_row("r2", "fact-2", type: "semantic")
    ])

    audience = :erlang.term_to_binary([{"org", "private"}], [:deterministic])

    repo.insert_all({"#{prefix}node_metadata", LegacyMetadata}, [
      %{
        tenant_id: "t1",
        node_id: "fact-1",
        access_count: 2,
        created_at: @at,
        cumulative_reward: 0.5,
        reward_count: 1,
        audience: audience,
        custom: %{"k" => "v"}
      }
    ])

    repo.insert_all({"#{prefix}ingestions", LegacyIngestion}, [
      %{
        tenant_id: "t1",
        repo_id: "r1",
        source_id: "source-1",
        payload_digest: <<1, 2, 3>>,
        fingerprint_version: 1,
        node_ids: ["tag-1", "fact-1"],
        stored_at: @at,
        audience: audience
      }
    ])
  end

  defp snapshot(repo, prefix) do
    for {key, table, schema} <- [
          {:nodes, "nodes", LegacyNode},
          {:metadata, "node_metadata", LegacyMetadata},
          {:ingestions, "ingestions", LegacyIngestion}
        ],
        into: %{} do
      rows =
        repo.all({"#{prefix}#{table}", schema})
        |> Enum.map(&(&1 |> Map.from_struct() |> Map.delete(:__meta__)))
        |> Enum.sort()

      {key, rows}
    end
  end

  defp insert_nodes(repo, prefix, scoped_ids) do
    rows = for {repo_id, id} <- scoped_ids, do: node_row(repo_id, id)
    repo.insert_all({"#{prefix}nodes", LegacyNode}, rows)
  end

  defp node_row(repo_id, id, overrides \\ []) do
    Enum.into(overrides, %{
      id: id,
      tenant_id: "t1",
      repo_id: repo_id,
      type: "tag",
      data: %{"label" => id},
      links: %{},
      created_at: @at
    })
  end

  defp edge(repo_id, node_a, node_b, type),
    do: %{tenant_id: "t1", repo_id: repo_id, node_a: node_a, node_b: node_b, type: type}

  defp key(repo_id, node_id, audience_key, kind) do
    %{
      tenant_id: "t1",
      repo_id: repo_id,
      node_id: node_id,
      audience_key: audience_key,
      kind: kind,
      value: "elixir"
    }
  end

  defp work_item(repo_id, operation) do
    %{
      tenant_id: "t1",
      repo_id: repo_id,
      node_id: "fact",
      operation: operation,
      revision: 1,
      available_at: @at
    }
  end

  defp insert(repo, source, row) do
    repo.transaction(fn -> repo.insert_all(source, [row]) end)
    :ok
  rescue
    error in Postgrex.Error -> error.postgres.code
    error in Exqlite.Error -> sqlite_violation(error.message)
  end

  defp sqlite_violation("CHECK constraint failed" <> _), do: :check_violation
  defp sqlite_violation("FOREIGN KEY constraint failed" <> _), do: :foreign_key_violation
  defp sqlite_violation("UNIQUE constraint failed" <> _), do: :unique_violation
  defp sqlite_violation("NOT NULL constraint failed" <> _), do: :not_null_violation

  defp indexes(TestRepo.Postgres = repo, table) do
    Enum.map(
      repo.query!("""
      SELECT array_to_string(array_agg(a.attname ORDER BY k.n), ','), i.indisunique,
             i.indpred IS NOT NULL
      FROM pg_index i
      CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
      JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
      WHERE i.indrelid = '#{table}'::regclass
      GROUP BY i.indexrelid, i.indisunique, i.indpred IS NOT NULL
      """).rows,
      &List.to_tuple/1
    )
  end

  defp indexes(TestRepo.SQLite = repo, table) do
    Enum.map(
      repo.query!("""
      SELECT (SELECT group_concat(name, ',')
              FROM (SELECT name FROM pragma_index_info(il.name) ORDER BY seqno)),
             il."unique", il.partial
      FROM pragma_index_list('#{table}') AS il
      """).rows,
      fn [columns, unique, partial] -> {columns, unique == 1, partial == 1} end
    )
  end

  defp migrate(repo, step, module) do
    Ecto.Migrator.up(repo, 30_000_000_000_000 + step, module, log: false, migration_lock: false)
  end

  defp rollback(repo, step, module) do
    Ecto.Migrator.down(repo, 30_000_000_000_000 + step, module, log: false, migration_lock: false)
  end

  defp backfill(repo, prefix) do
    repo.all(
      from b in "#{prefix}maintenance_backfill",
        order_by: [b.tenant_id, b.repo_id],
        select: {b.tenant_id, b.repo_id, b.phase, b.cursor, type(b.ready, :boolean)}
    )
  end
end
