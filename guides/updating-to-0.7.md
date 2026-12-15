# Updating to 0.7

MnemosyneEcto 0.7 uses the V3 schema. Use this guide to upgrade an existing V2 store on PostgreSQL or SQLite. For a new database, follow the [setup instructions](../README.md#setup) instead.

V3 stores graph links as typed edges. **`mix ecto.migrate` creates the tables but does not copy the links.** Keep traffic and workers stopped until you have backfilled and verified every scope. A scope is one `(tenant_id, repo_id)` pair within a database and table prefix.

## 1. Prepare the upgrade

MnemosyneEcto 0.7 depends on `{:mnemosyne, "~> 0.12.0-rc.1"}` from Hex. If your application declares `:mnemosyne` directly, update its version requirement to match.

### Existing V3 installations

Check for the `mnemosyne_decay` table (substitute your prefix). If you already installed the typed-edge V3 schema **without** this table, stop traffic and back up first. In a new application migration, call `MnemosyneEcto.Migrations.V3.add_decay_index(prefix: "mnemosyne_")` in `up/0` for that prefix only. Repeating `Migrations.up(version: 3)` does not reapply V3. Do not call this helper for new installs or V2 upgrades, which already include it.

The migration seeds one narrow deadline row per node without loading embeddings. Budget for this one-time table copy and index build. Existing rows get their deadlines on the first decay batches for their types. Each call checks up to 500 candidates under the graph write lock. `Mnemosyne.decay_nodes/2` now waits for completion. When it returns `{:ok, %{cursor: token}}` with a non-nil token, schedule another call with `cursor: token` and the same repo and scoring options. Stop at `cursor: nil`. Writes use the default policy; a different policy is reconciled in subsequent batches. No application scheduler is installed.

For each database and prefix, check the installed schema version with the Ecto repo running:

```elixir
MnemosyneEcto.Migrations.migrated_version(MyApp.Repo, "mnemosyne_")
# => 2
```

If you are on V1, follow the V1 upgrade instructions in `MnemosyneEcto.Migrations` first.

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

Keep traffic stopped and run `mix ecto.migrate` using the V3 code. The backend does not check backfill progress. Starting it early can expose an incomplete graph.

## 3. Backfill each scope

**V3 cannot roll back a prefix with nodes using a schema migration.** Keep your V2 backup until you have verified the upgrade.

Run outside the migration with `MyApp.Repo` running. Do not wrap the loop in a transaction. Use one of the following approaches for each scope:

```elixir
opts = [
  repo: MyApp.Repo,
  prefix: "mnemosyne_",
  tenant_id: "org-123",
  repo_id: "my-project"
]

:ok = MnemosyneEcto.Backfill.run(opts)

```

`run/1` returns after processing all pages. To schedule pages yourself, for example in Oban, use `step/1` instead:

```elixir
case MnemosyneEcto.Backfill.step(opts ++ [batch_size: 500, cursor: cursor]) do
  {:ok, {:more, next}} -> enqueue_next_page(next)
  {:ok, :done} -> :ok
  {:error, reason} -> {:error, reason}
end
```

Start with `cursor: nil`. Keep the unsigned JSON cursor in your own trusted job storage and pass it unchanged to the next page of the same scope. Run one chain per scope. Retrying a committed page is safe while writers are stopped. The backfill copies V2 links, indexes tag labels and aliases, verifies links in both directions and checks the source inventory. It retains duplicate tags with one exact owner.

## 4. Verify and restart

Record completion in your application or job runner. Confirm that every scope with nodes returned `:ok` from `run/1` or `{:ok, :done}` from `step/1`. Compare node and metadata counts with your saved counts and check that ingestion receipts match exactly, including those in scopes without nodes.

Drain or cancel outstanding backfill jobs before starting V3 instances and resuming traffic. **Do not run backfill after V3 writes begin.** Legacy JSON links are no longer updated and replaying them could restore deleted edges.

## Troubleshooting and rollback

On error, keep traffic stopped. Restore the original inventory from trusted records before retrying. After any repair, discard old cursors and restart that scope from the beginning so both endpoints are checked.

| Error | What to check |
|-------|---------------|
| `:invalid_edge` | Inspect both endpoints, the edge type, reciprocal links, scope and audience. |
| `:edge_mismatch` | Compare the reported missing or unexpected edge with the backup. |
| `:source_changed` | Check for writes to nodes, metadata or receipts and restore the original inventory. |
| `:invalid_cursor` | Check the scope and start again without a cursor. |

For a populated database, restore the backup and replay subsequent writes or use a verified reverse export. A schema-only downgrade cannot reconstruct the graph.
