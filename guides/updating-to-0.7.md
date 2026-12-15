# Updating to 0.7

MnemosyneEcto 0.7 uses the V3 schema. Use this guide to upgrade an existing V2 store on PostgreSQL or SQLite. For a new database, follow the [setup instructions](../README.md#setup) instead.

V3 stores graph links as typed edges. **`mix ecto.migrate` creates the tables but does not copy the links.** Keep traffic and workers stopped until you have backfilled and verified every scope. A scope is one `(tenant_id, repo_id)` pair within a database and table prefix.

## 1. Prepare the upgrade

Use a V3-capable release of `mnemosyne_ecto` with a compatible `mnemosyne` that provides `Mnemosyne.MaintenanceBackend`. Core 0.11.0 does not provide it.

For each database and prefix, check the installed schema version with the Ecto repo running:

```elixir
MnemosyneEcto.Migrations.migrated_version(MyApp.Repo, "mnemosyne_")
# => 2
```

If you are on V1, follow the V1 upgrade instructions in `MnemosyneEcto.Migrations` first. If a development database already ran an earlier V3 draft with revisions on `nodes`, use a fresh test database or explicitly convert it. Reapplying V3 does nothing.

Stop **all writers**, including old application instances, recall access accounting, background jobs, maintenance and imports. Take a consistent backup and test restoring it.

Save the node and metadata counts and the full ingestion receipts for each scope. List the scopes using the query below and include any others known to your application. Replace `mnemosyne_` throughout this guide if you use a custom prefix.

```sql
SELECT tenant_id, repo_id FROM mnemosyne_nodes
UNION
SELECT tenant_id, repo_id FROM mnemosyne_ingestions;
```

## 2. Migrate the schema

Leave the original migration intact. Generate a new application migration for each prefix:

```bash
mix ecto.gen.migration upgrade_mnemosyne_to_v3
```

Replace the generated `change/0` with `up/0` and `down/0`:

```elixir
defmodule MyApp.Repo.Migrations.UpgradeMnemosyneToV3 do
  use Ecto.Migration

  def up, do: MnemosyneEcto.Migrations.up(version: 3, prefix: "mnemosyne_")
  def down, do: MnemosyneEcto.Migrations.down(version: 3, prefix: "mnemosyne_")
end
```

Keep workers stopped and run `mix ecto.migrate` using the V3 code. Check the initial backfill state:

```sql
SELECT tenant_id, repo_id, phase, ready FROM mnemosyne_maintenance_backfill;
```

Every scope with nodes should have one row in the `edges` phase with `ready` false. Stop and investigate any missing rows for populated scopes. Scopes without nodes, including those with only receipts, need no checkpoint.

## 3. Backfill each scope

**Once the first populated scope is ready, you cannot roll back that prefix with a schema migration**, even if application traffic is still stopped.

Run the following outside the migration in a maintenance process with `MyApp.Repo` running. Do not wrap the loop in a transaction. Each call to `MnemosyneEcto.Backfill.step/1` commits one page and its checkpoint. If interrupted, rerun with the same scope to resume.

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
```

Repeat for every scope in your inventory. Use `"default"` for `tenant_id` if your application uses the default tenant.

```elixir
opts = [
  repo: MyApp.Repo,
  prefix: "mnemosyne_",
  tenant_id: "org-123",
  repo_id: "my-project"
]

:ok = MyApp.MemoryCutover.run(opts)
{:ok, state} = MnemosyneEcto.Backend.init(opts)
true = MnemosyneEcto.Backfill.ready?(state)
```

The backfill copies V2 links, indexes tag labels and aliases, and queues maintenance work. It retains duplicate tags with one exact owner. It then verifies links in both directions and checks the source inventory before marking the scope ready.

## 4. Verify and restart

Run the backfill state query again. Every populated scope should now show `phase = 'done'` and `ready` true. Compare node and metadata counts with your saved counts and check that the ingestion receipts match exactly, including those in scopes without nodes.

After all checks pass, start **only V3 instances** and resume traffic and workers. V3 no longer updates the legacy JSON links.

## Troubleshooting and rollback

On error, keep writers stopped. Correct the cause using trusted records before retrying the affected scope. Never edit the cursor, force readiness or delete duplicates to pass verification.

| Error | What to check |
|-------|---------------|
| `:invalid_edge` | Inspect both endpoints, the edge type, reciprocal links, scope and audience. |
| `:edge_mismatch` | Compare the reported missing or unexpected edge with the backup. |
| `:source_changed` | Check for writes to nodes, metadata or receipts and restore the original inventory. |
| `:missing_checkpoint` or `:invalid_checkpoint` | Verify the database, prefix and migration state against your inventory. Restore a known-good backup if needed. |

Before any scope under a prefix activates or accepts V3 graph writes, the upgrade migration's `down/0` can return that prefix to V2. After that point, restore the backup and replay subsequent writes or use a verified reverse export. A schema-only downgrade cannot reconstruct the graph.
