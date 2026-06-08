# Setup B: Iceberg REST Catalog Pipeline

Full incremental pipeline against a local Apache Iceberg REST catalog backed by MinIO. Covers initial load, MERGE INTO upsert, snapshot inspection, and time travel — all from a single Python process with no Spark cluster.

**DuckDB version:** 1.5.3  
**Python:** 3.13.2  
**Iceberg catalog:** apache/iceberg-rest-fixture:1.10.1 (local Docker)  
**Object storage:** MinIO (local Docker)

> **Requires Docker.** Start the stack before running any script:
> ```
> docker compose -f /path/to/duckdb-iceberg/scripts/docker-compose.yml up -d
> ```
> Tear down after:
> ```
> docker compose -f /path/to/duckdb-iceberg/scripts/docker-compose.yml down -v
> ```

All scripts run from the `duckdb-pipeline/` directory using `uv`.

---

## Script 1 — generate_incremental.py

Generates 200,000 synthetic sales rows covering the last 60 days and writes them to `data/raw/sales_incremental.parquet`. Used as the incremental batch for the MERGE INTO step.

```
uv run setup_b/generate_incremental.py
```

**Output:**
```
Incremental file written
```

**File written:** `data/raw/sales_incremental.parquet` — 1.7 MB (200,000 rows, zstd compressed)

---

## Script 2 — pipeline_iceberg.py

Installs and loads the DuckDB Iceberg extension, configures MinIO credentials, attaches the local Iceberg REST catalog, creates the `analytics` schema and `sales_summary` table, then runs an initial INSERT from the full 2M-row Parquet file.

```
uv run setup_b/pipeline_iceberg.py
```

**Output:**
```
Initial load complete
(260,)
```

**260 rows** in `lakehouse.analytics.sales_summary` — 20 category/country combinations × 13 months of aggregated data from 2,000,000 source rows.

---

## Script 3 — merge_iceberg.py

Stages the incremental Parquet file into a temp table, then runs a `MERGE INTO` against the Iceberg table: matching rows are updated (total_orders and net_revenue incremented), new category/country/month combinations are inserted.

```
uv run setup_b/merge_iceberg.py
```

**Output:**
```
Row count before MERGE: 260
Upsert complete
Row count after MERGE:  260
Net new rows inserted:  0
```

Row count stays at 260 — all incremental rows matched existing category/country/month combinations (last 60 days are fully covered by the initial load), so every source row triggered an UPDATE rather than an INSERT. The MERGE ON clause worked correctly: no duplicates created.

---

## Script 4 — timetravel_iceberg.py

Inspects the full Iceberg snapshot history and queries the table as it existed at the initial load snapshot, before the MERGE was applied. Demonstrates that both snapshots are intact and that time travel returns the correct pre-upsert state.

```
uv run setup_b/timetravel_iceberg.py
```

**Output:**
```
   sequence_number          snapshot_id            timestamp_ms
0                2  7442345195661446375 2026-06-08 14:35:18.514
1                1  2336204567455289213 2026-06-08 14:35:10.924

State before upsert (initial load snapshot):
      category       revenue
0         food  1.085894e+08
1  electronics  1.085121e+08
2     clothing  1.082237e+08
3        books  1.081055e+08

Current state (after MERGE):
      category       revenue
0         food  1.194467e+08
1  electronics  1.193928e+08
2     clothing  1.190609e+08
3        books  1.189062e+08
```

**Two snapshots confirmed** — sequence 1 (initial INSERT) and sequence 2 (MERGE).  
**Time travel works:** pre-upsert revenue (~108M per category) is lower than post-MERGE revenue (~119M), showing the incremental batch was correctly applied and the historical state is preserved.
