# Hub merge maintenance benchmark

A one-item tag batch returned 60 rows and no embeddings at all three graph sizes. It made 56 SQL calls on PostgreSQL and 89 on SQLite. The caller does not load the hub's adjacency. Database work still grows with the number of affected nodes.

## Reproduce

Use disposable PostgreSQL and SQLite test stores with a compatible core checkout (see README). Run from the Ecto project root. Use one process per case to isolate the database sandbox and capture the slowest query plans for every size.

```sh
export POSTGRES_DB=mnemosyne_maintenance_bench_test
mix test test/mnemosyne_ecto/maintenance_bounds_test.exs
for adapter in postgres sqlite; do
  for n in 1000 10000 100000; do
    MIX_ENV=test BENCH_ADAPTERS=$adapter BENCH_SIZES=$n BENCH_DIMS=384 mix run --no-start benchmark/maintenance.exs > "$adapter-$n.log" || exit 1
  done
done
```

Each run installs the normal V3 schema under a fresh table prefix in a rolled-back SQL sandbox. Allow time for fixture loading, especially building HNSW (about ten minutes at 100k in this run). Only setup bulk inserts and `ANALYZE` use unlimited query time. Measured phases use the normal 15-second query timeout. No live model services are involved.

## Method

- 384 dimensions, deterministic random filler vectors. The graph starts with two tags (Feature Flag and Feature Flags), two semantic facts and two intents queued via `Backend.apply_changeset`. Bulk inserts add 10% hub facts, 5% facts on the losing tag, 5% other tags, 20% other intents, and the balance facts on those other tags. Filler is not initially queued.
- Public maintenance calls merge one semantic pair, one intent pair, then the hub tags. The next batch checks 25 affected facts. Three `Backend.commit_ingestion` calls each submit a new fact, intent and exact tag that reuses the hub. These measure storage latency, not extraction, networking or durability at outer transaction commit.
- `SQL ms` sums repository telemetry times. Rows and KiB count results returned to the driver and their Erlang external size, not affected rows or wire bytes. Embeddings count non-null returned embedding column values. Peak is an estimate from the calling process's GC events and final process memory, not VM-wide RSS. Model calls include deterministic embedding calls. Pending is tags/intents/semantics after each phase.
- Single observations on Apple silicon, OTP 29 / Elixir 1.20.4, 12 schedulers. Some fixture loads ran concurrently. These are not timing thresholds or throughput guarantees.

## Findings

Before `f38f344`, a 10k PostgreSQL hub merge took 2,420.6 ms and a 100k run exceeded the 15 s query timeout **during the first semantic batch**, before the tag merge. In a separate 100k probe, invalidating two facts sharing a tag updated 10,002 vector rows. None of those revisions used heap-only updates. Replaying the same selection against a narrow revision table produced the same queued IDs and revisions. The fixed run retains HNSW and stores revisions and negative digests in `node_maintenance`.

At 100k, the tag merge leaves 15,001 fact items and the intent merge leaves 20,001 intent items. Affected neighborhoods and same-audience intent sets still cost database time. A smaller batch limits the number of decisions, not the cost of each invalidation.

These runs predate narrowing intent invalidation to the changed intents. The pending intent counts and the intent share of merge and ingestion time below are stale until the benchmark is rerun.

### Query plans at 100k

The script prints the three slowest statements per phase and their estimated plans after measurement. PostgreSQL uses `INSERT ... ON CONFLICT` on `node_maintenance` and `maintenance_work`, not a bulk `UPDATE` on vector rows. Semantic invalidation includes a sequential node scan and index-only probes of both edge directions. The hub's two invalidation statements took 390.2 and 374.7 ms; edge transfer took 69.8 ms. Neighbor ranking sorts by scoped raw cosine rather than using an approximate shortlist. SQLite uses both covering edge indexes and the scoped node index. Its queue insert plan scans `node_maintenance` and probes the temporary ID set. SQLite plans use the recreated empty temporary table shape because the writer removes it before `EXPLAIN`.

## Results

### PostgreSQL 18.4, pgvector 0.8.2 (HNSW)

| Nodes | Phase | Result | Wall ms | SQL calls | SQL ms | Rows | Row KiB | Embeddings | Peak KiB | Model calls | Pending |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | semantics B=1 (pair) | checked 1, merged 1 | 28.9 | 43 | 16.3 | 29 | 2.6 | 0 | 476.5 | 2 | 2/2/101 |
| 1000 | intents B=1 (pair) | checked 1, merged 1 | 21.8 | 43 | 18.5 | 29 | 2.1 | 0 | 178.3 | 0 | 2/201/101 |
| 1000 | tags B=1 (hub merge) | checked 1, merged 1 | 26.0 | 56 | 19.3 | 60 | 3.7 | 0 | 325.4 | 1 | 1/201/151 |
| 1000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 87.6 | 527 | 78.1 | 302 | 27.2 | 0 | 336.2 | 0 | 1/201/126 |
| 1000 | ingestion 1 (3 nodes) | 2 receipt ids | 22.8 | 24 | 19.1 | 9 | 0.6 | 0 | 780.9 | 0 | 1/202/152 |
| 1000 | ingestion 2 (3 nodes) | 2 receipt ids | 21.2 | 24 | 19.6 | 9 | 0.6 | 0 | 203.7 | 0 | 1/203/153 |
| 1000 | ingestion 3 (3 nodes) | 2 receipt ids | 22.1 | 24 | 20.5 | 9 | 0.6 | 0 | 369.8 | 0 | 1/204/154 |
| 10000 | semantics B=1 (pair) | checked 1, merged 1 | 76.6 | 43 | 60.7 | 29 | 2.7 | 0 | 950.7 | 2 | 2/2/1001 |
| 10000 | intents B=1 (pair) | checked 1, merged 1 | 111.3 | 43 | 107.2 | 29 | 2.1 | 0 | 158.4 | 0 | 2/2001/1001 |
| 10000 | tags B=1 (hub merge) | checked 1, merged 1 | 104.2 | 56 | 94.8 | 60 | 3.7 | 0 | 344.7 | 1 | 1/2001/1501 |
| 10000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 250.3 | 527 | 231.2 | 302 | 27.6 | 0 | 147.6 | 0 | 1/2001/1476 |
| 10000 | ingestion 1 (3 nodes) | 2 receipt ids | 102.0 | 24 | 94.1 | 9 | 0.6 | 0 | 780.8 | 0 | 1/2002/1502 |
| 10000 | ingestion 2 (3 nodes) | 2 receipt ids | 117.3 | 24 | 113.6 | 9 | 0.6 | 0 | 203.6 | 0 | 1/2003/1503 |
| 10000 | ingestion 3 (3 nodes) | 2 receipt ids | 113.2 | 24 | 109.6 | 9 | 0.6 | 0 | 203.6 | 0 | 1/2004/1504 |
| 100000 | semantics B=1 (pair) | checked 1, merged 1 | 536.9 | 43 | 515.3 | 29 | 2.7 | 0 | 950.7 | 2 | 2/2/10001 |
| 100000 | intents B=1 (pair) | checked 1, merged 1 | 1068.5 | 43 | 1057.4 | 29 | 2.1 | 0 | 178.3 | 0 | 2/20001/10001 |
| 100000 | tags B=1 (hub merge) | checked 1, merged 1 | 977.2 | 56 | 958.5 | 60 | 3.8 | 0 | 397.3 | 1 | 1/20001/15001 |
| 100000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 2062.4 | 527 | 2021.1 | 302 | 27.9 | 0 | 336.2 | 0 | 1/20001/14976 |
| 100000 | ingestion 1 (3 nodes) | 2 receipt ids | 981.4 | 24 | 972.9 | 9 | 0.6 | 0 | 780.9 | 0 | 1/20002/15002 |
| 100000 | ingestion 2 (3 nodes) | 2 receipt ids | 989.9 | 24 | 985.5 | 9 | 0.6 | 0 | 236.2 | 0 | 1/20003/15003 |
| 100000 | ingestion 3 (3 nodes) | 2 receipt ids | 1023.6 | 24 | 1019.0 | 9 | 0.6 | 0 | 236.2 | 0 | 1/20004/15004 |

### SQLite 3.55.0, sqlite-vec v0.1.5

| Nodes | Phase | Result | Wall ms | SQL calls | SQL ms | Rows | Row KiB | Embeddings | Peak KiB | Model calls | Pending |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | semantics B=1 (pair) | checked 1, merged 1 | 17.2 | 76 | 6.5 | 29 | 1.3 | 0 | 317.9 | 2 | 2/2/101 |
| 1000 | intents B=1 (pair) | checked 1, merged 1 | 9.3 | 76 | 6.7 | 29 | 1.1 | 0 | 179.6 | 0 | 2/201/101 |
| 1000 | tags B=1 (hub merge) | checked 1, merged 1 | 14.2 | 89 | 8.5 | 60 | 2.7 | 0 | 321.3 | 1 | 1/201/151 |
| 1000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 33.6 | 552 | 24.5 | 302 | 12.4 | 0 | 243.4 | 0 | 1/201/126 |
| 1000 | ingestion 1 (3 nodes) | 2 receipt ids | 6.5 | 39 | 4.3 | 9 | 0.4 | 0 | 205.1 | 0 | 1/202/152 |
| 1000 | ingestion 2 (3 nodes) | 2 receipt ids | 4.8 | 39 | 3.9 | 9 | 0.4 | 0 | 371.1 | 0 | 1/203/153 |
| 1000 | ingestion 3 (3 nodes) | 2 receipt ids | 4.9 | 39 | 4.0 | 9 | 0.4 | 0 | 371.1 | 0 | 1/204/154 |
| 10000 | semantics B=1 (pair) | checked 1, merged 1 | 25.9 | 76 | 15.3 | 29 | 1.3 | 0 | 317.8 | 2 | 2/2/1001 |
| 10000 | intents B=1 (pair) | checked 1, merged 1 | 26.1 | 76 | 23.5 | 29 | 1.1 | 0 | 179.5 | 0 | 2/2001/1001 |
| 10000 | tags B=1 (hub merge) | checked 1, merged 1 | 40.3 | 89 | 34.3 | 60 | 2.7 | 0 | 321.3 | 1 | 1/2001/1501 |
| 10000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 60.1 | 552 | 51.2 | 302 | 12.8 | 0 | 243.3 | 0 | 1/2001/1476 |
| 10000 | ingestion 1 (3 nodes) | 2 receipt ids | 22.7 | 39 | 20.3 | 9 | 0.5 | 0 | 205.1 | 0 | 1/2002/1502 |
| 10000 | ingestion 2 (3 nodes) | 2 receipt ids | 20.9 | 39 | 20.0 | 9 | 0.5 | 0 | 371.1 | 0 | 1/2003/1503 |
| 10000 | ingestion 3 (3 nodes) | 2 receipt ids | 20.3 | 39 | 19.4 | 9 | 0.5 | 0 | 371.1 | 0 | 1/2004/1504 |
| 100000 | semantics B=1 (pair) | checked 1, merged 1 | 156.8 | 76 | 145.3 | 29 | 1.3 | 0 | 317.9 | 2 | 2/2/10001 |
| 100000 | intents B=1 (pair) | checked 1, merged 1 | 249.6 | 76 | 246.4 | 29 | 1.1 | 0 | 179.6 | 0 | 2/20001/10001 |
| 100000 | tags B=1 (hub merge) | checked 1, merged 1 | 411.6 | 89 | 403.8 | 60 | 2.8 | 0 | 321.3 | 1 | 1/20001/15001 |
| 100000 | semantics B=25 (hub fallout) | checked 25, merged 0 | 532.8 | 552 | 518.3 | 302 | 13.1 | 0 | 182.0 | 0 | 1/20001/14976 |
| 100000 | ingestion 1 (3 nodes) | 2 receipt ids | 233.8 | 39 | 231.0 | 9 | 0.5 | 0 | 279.0 | 0 | 1/20002/15002 |
| 100000 | ingestion 2 (3 nodes) | 2 receipt ids | 241.5 | 39 | 240.0 | 9 | 0.5 | 0 | 371.1 | 0 | 1/20003/15003 |
| 100000 | ingestion 3 (3 nodes) | 2 receipt ids | 232.8 | 39 | 231.0 | 9 | 0.5 | 0 | 371.1 | 0 | 1/20004/15004 |
