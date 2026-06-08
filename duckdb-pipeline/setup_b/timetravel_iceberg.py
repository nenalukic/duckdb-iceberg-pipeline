import duckdb

con = duckdb.connect()

con.execute("INSTALL iceberg; LOAD iceberg")
con.execute("INSTALL httpfs; LOAD httpfs")

con.execute("""
    CREATE OR REPLACE SECRET minio_secret (
        TYPE s3,
        KEY_ID    'admin',
        SECRET    'password',
        ENDPOINT  '127.0.0.1:9000',
        URL_STYLE 'path',
        USE_SSL   false
    )
""")

con.execute("""
    ATTACH '' AS lakehouse (
        TYPE          iceberg,
        CLIENT_ID     'admin',
        CLIENT_SECRET 'password',
        ENDPOINT      'http://127.0.0.1:8181'
    )
""")

snapshots = con.execute("""
    SELECT * FROM iceberg_snapshots('lakehouse.default.sales_summary')
""").fetchdf()

print(snapshots[["sequence_number", "snapshot_id", "timestamp_ms"]])

# Snapshots come back newest-first; iloc[-1] is the oldest (initial load, before the MERGE)
initial_snapshot = snapshots.sort_values("sequence_number").iloc[0]["snapshot_id"]

historical = con.execute(f"""
    SELECT category, SUM(net_revenue) AS revenue
    FROM lakehouse.default.sales_summary
        AT (VERSION => {initial_snapshot})
    GROUP BY category
    ORDER BY revenue DESC
""").fetchdf()

print("State before upsert (initial load snapshot):")
print(historical)

current = con.execute("""
    SELECT category, SUM(net_revenue) AS revenue
    FROM lakehouse.default.sales_summary
    GROUP BY category
    ORDER BY revenue DESC
""").fetchdf()

print("Current state (after MERGE):")
print(current)

con.close()
