# DuckDB Iceberg Pipeline

Companion code for the article **[DuckDB: The Death Of Small-Scale Spark](https://medium.com/towards-data-engineering/duckdb-the-death-of-small-scale-spark-e86ac6aedf23)**.

Two fully working pipelines that show what DuckDB can do on a single machine — no cluster, no JVM, no executor negotiation:

- **Setup A** — local Parquet pipeline: generate synthetic data, run a windowed aggregation, inspect the query plan. Zero infrastructure required.
- **Setup B** — Iceberg REST catalog pipeline: initial load, MERGE INTO upsert, snapshot inspection, and time travel against a local Iceberg catalog backed by MinIO. Requires Docker.

Both pipelines were tested against DuckDB 1.5.3.

---

## Prerequisites

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) — `curl -LsSf https://astral.sh/uv/install.sh | sh`
- Docker Desktop (Setup B only)

---

## Setup

```bash
git clone https://github.com/nevenkalukic/duckdb-iceberg-pipeline.git
cd duckdb-iceberg-pipeline/duckdb-pipeline
uv sync
```

---

## Project Structure

```
duckdb-pipeline/
├── setup_a/                        # Local Parquet pipeline — no infrastructure
│   ├── generate_data.py            # Generates 2M synthetic sales rows
│   ├── pipeline_local.py           # Transform, aggregate, write output Parquet
│   └── inspect_plan.py             # EXPLAIN ANALYZE with predicate pushdown check
├── setup_b/                        # Iceberg REST catalog pipeline — requires Docker
│   ├── generate_incremental.py     # Generates 200k incremental rows
│   ├── pipeline_iceberg.py         # Initial load into Iceberg table via REST catalog
│   ├── merge_iceberg.py            # MERGE INTO upsert
│   └── timetravel_iceberg.py       # Snapshot inspection and time travel
├── pyproject.toml
└── uv.lock
```

---

## Setup A: Local Parquet Pipeline

No infrastructure needed. Run from the `duckdb-pipeline/` directory.

**1. Generate sample data** — writes 2M rows to `data/raw/sales.parquet`:

```bash
uv run setup_a/generate_data.py
```

**2. Transform and aggregate** — groups by category / country / month, applies a RANK window function, filters to the last 90 days, writes output to `data/processed/sales_summary.parquet`:

```bash
uv run setup_a/pipeline_local.py
```

**3. Inspect the query plan** — runs EXPLAIN ANALYZE and confirms predicate pushdown into the Parquet scan:

```bash
uv run setup_a/inspect_plan.py
```

See [`setup_a/README.md`](duckdb-pipeline/setup_a/README.md) for captured output from each script.

---

## Setup B: Iceberg REST Catalog Pipeline

Requires Docker Desktop running.

**1. Start the local catalog stack** — Iceberg REST catalog on port 8181, MinIO on port 9000:

```bash
git clone https://github.com/duckdb/duckdb-iceberg.git
docker compose -f duckdb-iceberg/scripts/docker-compose.yml up -d
```

**2. Generate incremental data:**

```bash
uv run setup_b/generate_incremental.py
```

**3. Initial load** — attaches the REST catalog and inserts 2M rows aggregated by category / country / month:

```bash
uv run setup_b/pipeline_iceberg.py
```

**4. MERGE INTO upsert** — stages the incremental batch and merges it into the Iceberg table:

```bash
uv run setup_b/merge_iceberg.py
```

**5. Time travel** — lists snapshot history and queries the table as it existed before the MERGE:

```bash
uv run setup_b/timetravel_iceberg.py
```

**6. Tear down:**

```bash
docker compose -f duckdb-iceberg/scripts/docker-compose.yml down -v
```

See [`setup_b/README.md`](duckdb-pipeline/setup_b/README.md) for captured output from each script.

---

## Read The Full Article

For the benchmark evidence, the architecture explanation, and the decision framework for when to use DuckDB vs Spark:

**[DuckDB: The Death Of Small-Scale Spark](https://medium.com/towards-data-engineering/duckdb-the-death-of-small-scale-spark-e86ac6aedf23)**
