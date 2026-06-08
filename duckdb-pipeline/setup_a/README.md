# Setup A: Local Parquet Pipeline

End-to-end local pipeline with no infrastructure. Generates synthetic sales data, transforms and aggregates it, and verifies predicate pushdown in the query plan. All three scripts run from the `duckdb-pipeline/` directory using `uv`.

**DuckDB version:** 1.5.3  
**Python:** 3.13.2  
**Input:** 2,000,000 rows generated in-process  
**Output:** Aggregated Parquet file, query plan

---

## Script 1 — generate_data.py

Generates 2 million synthetic sales rows and writes them to `data/raw/sales.parquet` using Zstandard compression.

```
uv run setup_a/generate_data.py
```

**Output:**
```
Done: data/raw/sales.parquet written
```

**File written:** `data/raw/sales.parquet` — 17 MB (2,000,000 rows, zstd compressed)

---

## Script 2 — pipeline_local.py

Reads the Parquet file directly, runs a windowed aggregation (GROUP BY category / country / month with a RANK window function), filters to the last 90 days, and writes the result to `data/processed/sales_summary.parquet`.

```
uv run setup_a/pipeline_local.py
```

**Output:**
```
Transform complete in 0.140s

      category  markets  total_net_revenue
0         food        5       2.711456e+07
1        books        5       2.705722e+07
2     clothing        5       2.705445e+07
3  electronics        5       2.702285e+07
```

**File written:** `data/processed/sales_summary.parquet` — 3.4 KB  
**All 4 categories present, all 5 markets each, non-zero revenue.**  
**Transform time: 0.140s for 2,000,000 rows.**

---

## Script 3 — inspect_plan.py

Runs `EXPLAIN ANALYZE` on a filtered aggregation query and prints the query plan. The key thing to verify is that the `country = 'US'` filter appears as `Filters: country='US'` on the `TABLE_SCAN` node, confirming predicate pushdown into the Parquet scan.

```
uv run setup_a/inspect_plan.py
```

**Output:**
```
┌─────────────────────────────────────┐
│┌───────────────────────────────────┐│
││    Query Profiling Information    ││
│└───────────────────────────────────┘│
└─────────────────────────────────────┘

Total Time: 0.0437s

┌───────────────────────────┐
│           QUERY           │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│      EXPLAIN_ANALYZE      │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       HASH_GROUP_BY       │
│    Groups: #0             │
│    Aggregates: sum(#1)    │
│    4 rows  /  0.01s       │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│         PROJECTION        │
│    category, amount       │
│    399,417 rows  /  0.00s │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│         TABLE_SCAN        │
│    Function: READ_PARQUET │
│                           │
│   Filters: country='US'   │  <-- predicate pushed into scan
│   Total Files Read: 1     │
│   399,417 rows  /  0.23s  │
└───────────────────────────┘
```

**Predicate pushdown confirmed:** `Filters: country='US'` is on the `TABLE_SCAN` node, not applied after reading all rows.
