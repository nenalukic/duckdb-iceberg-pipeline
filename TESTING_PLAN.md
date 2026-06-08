# Code Testing Plan

Two independent setups from the article. Execute Setup A first — it has no dependencies and validates the core DuckDB patterns. Setup B requires Docker and builds on the same data files.

Check each box only after you have confirmed the step works. Do not proceed to the next step until the current one is verified.

---

## Prerequisite: Fix Markdown Escape Artifacts

- [ ] Every code block in the article has Markdown escape characters (`\#`, `\[`, `\*`, `\=`, `\-`) that must be stripped before any script will run. Confirm you are aware of this before extracting any script — the cleanup happens as each script is created.

---

## Setup A: Local Parquet Pipeline

**Goal:** Confirm the generate → transform → verify pipeline runs end-to-end with no infrastructure.

### Step A1 — Create the project

- [x] Run the following commands:

  ```
  mkdir -p duckdb-pipeline/data/raw duckdb-pipeline/data/processed duckdb-pipeline/sql
  cd duckdb-pipeline
  uv init --no-readme
  uv add duckdb pandas pyarrow
  ```

  **Verify before checking:** `uv add` completes without errors and `pyproject.toml` lists all three packages. Run `uv run python -c "import duckdb; print(duckdb.__version__)"` — it should print a version string, not an import error.

---

### Step A2 — Extract and fix `generate_data.py`

- [x] Create `duckdb-pipeline/setup_a/generate_data.py` from the article's "Generate Sample Data" block. Strip all backslash escapes from comments and SQL.

  **Verify before checking:**
  - `uv run setup_a/generate_data.py` completes without error
  - `data/raw/sales.parquet` exists and is 60–80 MB
  - Spot-check with `uv run python -c "import duckdb; print(duckdb.connect().execute(\"SELECT COUNT(*) FROM read_parquet('data/raw/sales.parquet')\").fetchone())"` — should return `(2000000,)`

---

### Step A3 — Extract and fix `pipeline_local.py`

- [x] Create `duckdb-pipeline/setup_a/pipeline_local.py` from the article's "Transform, Aggregate, And Write" block. Strip escapes. Set `memory_limit` and `threads` to values appropriate for your machine.

  **Verify before checking:**
  - Script prints an elapsed time (should be well under 5 seconds for 2M rows)
  - `data/processed/sales_summary.parquet` exists after the run
  - The printed DataFrame shows four category rows (`electronics`, `clothing`, `food`, `books`) with non-zero `total_net_revenue`

  > If the DataFrame is empty: the WHERE clause filters for `order_date >= CURRENT_DATE - INTERVAL 90 DAY`, which passes roughly 25% of rows. If no rows appear, widen the interval to 365 days or remove the filter temporarily, then re-run before checking this box.

---

### Step A4 — Extract and fix `inspect_plan.py`

- [x] Create `duckdb-pipeline/setup_a/inspect_plan.py` from the article's "Inspect The Query Plan" block. Strip escapes.

  **Verify before checking:**
  - `uv run setup_a/inspect_plan.py` prints multi-line query plan output
  - The output contains `PARQUET_SCAN` with a `Filters` annotation — this confirms the `country = 'US'` filter is pushed into the scan, not applied after reading every row
  - If `Filters` is absent, the predicate pushdown claim in the article does not hold for your DuckDB version — note this before checking the box

### Step A5 — Commit Setup A

- [x] Commit all Setup A scripts once all four steps above are verified.

  ```
  git add duckdb-pipeline/
  git commit -m "Add Setup A scripts: local Parquet pipeline (verified working)"
  ```

  **Verify before checking:** `git log --oneline -1` shows the commit.

---

## Setup B: Iceberg REST Catalog Pipeline

**Goal:** Confirm DuckDB can write to, upsert against, and time-travel on a local Iceberg REST catalog.

**Prerequisites:** Docker Desktop running, `git` available.

### Step B1 — Clone duckdb-iceberg and start the stack

- [x] Run:

  ```
  git clone https://github.com/duckdb/duckdb-iceberg.git
  cd duckdb-iceberg
  docker compose -f scripts/docker-compose.yml up -d
  ```

  **Verify before checking:**
  - `docker compose ps` shows both services with status `healthy` (not `starting` or `exited`)
  - Iceberg REST catalog responding: `curl -s http://localhost:8181/v1/config` returns valid JSON
  - MinIO responding: `curl -s http://localhost:9000/minio/health/live` returns HTTP 200

  > Do not proceed to B2 until both health checks pass. If a service is stuck in `starting`, wait 15 seconds and check again. If `exited`, run `docker compose logs` to diagnose.

---

### Step B2 — Generate the incremental data file

- [x] Create `duckdb-pipeline/setup_b/generate_incremental.py` with the following content (already escape-clean, no fixes needed):

  ```python
  import duckdb

  con = duckdb.connect()

  con.execute("""
      COPY (
          SELECT
              (random() * 1000000)::INTEGER          AS order_id,
              ['electronics','clothing','food','books'][
                  floor(random() * 4 + 1)::INTEGER]  AS category,
              ['US','DE','FR','BR','JP'][
                  floor(random() * 5 + 1)::INTEGER]  AS country,
              (random() * 500 + 5)::DECIMAL(10,2)    AS amount,
              (random() * 0.3)::DECIMAL(5,4)          AS discount_rate,
              NOW() - INTERVAL (random() * 60) DAY   AS order_date
          FROM range(200000)
      )
      TO 'data/raw/sales_incremental.parquet'
      (FORMAT parquet, COMPRESSION zstd)
  """)

  con.close()
  print("Incremental file written")
  ```

  **Verify before checking:**
  - `uv run setup_b/generate_incremental.py` prints `Incremental file written`
  - `data/raw/sales_incremental.parquet` exists and is non-empty

---

### Step B3 — Extract and fix `pipeline_iceberg.py` (initial load)

- [x] Create `duckdb-pipeline/setup_b/pipeline_iceberg.py` from the article's "Connect, Create, And Load" block. Strip all escapes. Confirm these values match the Docker Compose defaults:
  - `KEY_ID`: `admin`
  - `SECRET`: `password`
  - MinIO `ENDPOINT`: `127.0.0.1:9000`
  - REST catalog `ENDPOINT`: `http://127.0.0.1:8181`

  **Verify before checking:**
  - Script prints `Initial load complete` with no errors
  - Confirm rows landed: add `print(con.execute("SELECT COUNT(*) FROM lakehouse.analytics.sales_summary").fetchone())` and run — should be a non-zero count matching the aggregated row count from Setup A

  > If ATTACH fails with a warehouse/catalog error: run `curl http://localhost:8181/v1/namespaces` to see what namespaces exist, and `curl http://localhost:8181/v1/config` to check `default-base-location`. The warehouse name in ATTACH (`'warehouse_name'`) may need to be `''` or `'demo'` depending on the catalog version.

---

### Step B4 — Extract and fix the MERGE INTO script

- [x] Extract the "Upsert With MERGE INTO" block from the article and run it (either appended to `pipeline_iceberg.py` or as a separate script). Strip escapes.

  **Verify before checking:**
  - Script prints `Upsert complete`
  - Record the row count before running the MERGE, then check it after: `con.execute("SELECT COUNT(*) FROM lakehouse.analytics.sales_summary").fetchone()`
  - Count should be the same or slightly higher (new category/country/month combos inserted), not doubled — a doubled count means the ON clause did not match any existing rows and every source row was inserted as new

---

### Step B5 — Extract and fix the time travel script

- [ ] Extract the "Time Travel And Snapshot Inspection" block. Strip escapes.

  **Verify before checking:**
  - `snapshots` DataFrame prints with at least two rows — one for the initial INSERT, one for the MERGE
  - Each row has a non-null `snapshot_id` and `timestamp_ms`
  - The historical query (using `AT (VERSION => <first_snapshot_id>)`) returns revenue totals that differ from a current query on the same table — this confirms the pre-upsert state is intact and time travel is working

---

### Step B6 — Tear down

- [ ] Run from inside the `duckdb-iceberg` directory:

  ```
  docker compose -f scripts/docker-compose.yml down -v
  ```

  **Verify before checking:**
  - `docker compose ps` shows no running containers
  - The `-v` flag removed volumes — MinIO state is gone. If you want to re-run Setup B from scratch, the stack is clean.

### Step B7 — Commit Setup B

- [ ] Commit all Setup B scripts once all steps above are verified.

  ```
  git add duckdb-pipeline/
  git commit -m "Add Setup B scripts: Iceberg REST catalog pipeline (verified working)"
  ```

  **Verify before checking:** `git log --oneline -1` shows the commit.

---

## Known Risks

| Risk | Mitigation |
|---|---|
| `MERGE INTO` against REST catalog requires DuckDB ≥ v1.5.3 | Pin `uv add "duckdb>=1.5.3"`; verify with `python -c "import duckdb; print(duckdb.__version__)"` |
| Iceberg extension not auto-installed | `INSTALL iceberg; LOAD iceberg` must run before ATTACH; confirm no proxy/firewall blocking extension downloads |
| MinIO bucket not pre-created | The compose file should handle this; if not, open MinIO console at `localhost:9001` (admin/password) and create a `warehouse` bucket manually |
| 90-day filter returns empty results | Widen the `INTERVAL 90 DAY` to `365 DAY` in `pipeline_local.py` for testing |
| `warehouse_name` in ATTACH is wrong | Cross-check with `curl http://localhost:8181/v1/namespaces` before running the script |
