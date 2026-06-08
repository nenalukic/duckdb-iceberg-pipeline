import duckdb
import time

con = duckdb.connect("analytics.duckdb")
con.execute("SET memory_limit = '8GB'")
con.execute("SET threads = 4")

start = time.perf_counter()

con.execute("""
    CREATE OR REPLACE TABLE sales_summary AS
    SELECT
        category,
        country,
        DATE_TRUNC('month', order_date)              AS month,
        COUNT(*)                                      AS total_orders,
        SUM(amount)                                   AS gross_revenue,
        SUM(amount * (1 - discount_rate))             AS net_revenue,
        AVG(discount_rate)                            AS avg_discount,
        RANK() OVER (
            PARTITION BY category
            ORDER BY SUM(amount) DESC
        )                                             AS revenue_rank
    FROM read_parquet('data/raw/sales.parquet')
    WHERE order_date >= CURRENT_DATE - INTERVAL 90 DAY
    GROUP BY 1, 2, 3
""")

elapsed = time.perf_counter() - start
print(f"Transform complete in {elapsed:.3f}s")

con.execute("""
    COPY sales_summary
    TO 'data/processed/sales_summary.parquet'
    (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000)
""")

result = con.execute("""
    SELECT category, COUNT(DISTINCT country) AS markets,
           SUM(net_revenue) AS total_net_revenue
    FROM sales_summary
    GROUP BY category
    ORDER BY total_net_revenue DESC
""").fetchdf()

print(result)
con.close()
