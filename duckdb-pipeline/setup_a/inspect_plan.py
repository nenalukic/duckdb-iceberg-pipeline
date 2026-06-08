import duckdb

con = duckdb.connect()
con.execute("PRAGMA enable_profiling")

plan = con.execute("""
    EXPLAIN ANALYZE
    SELECT category, SUM(amount)
    FROM read_parquet('data/raw/sales.parquet')
    WHERE country = 'US'
    GROUP BY category
""").fetchall()

for row in plan:
    print(row[1])

con.close()
