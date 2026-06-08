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

count_before = con.execute("SELECT COUNT(*) FROM lakehouse.default.sales_summary").fetchone()[0]
print(f"Row count before MERGE: {count_before}")

con.execute("""
    CREATE OR REPLACE TEMP TABLE incremental AS
    SELECT
        category,
        country,
        DATE_TRUNC('month', order_date)   AS month,
        COUNT(*)                           AS total_orders,
        SUM(amount * (1 - discount_rate))  AS net_revenue
    FROM read_parquet('data/raw/sales_incremental.parquet')
    GROUP BY 1, 2, 3
""")

con.execute("""
    MERGE INTO lakehouse.default.sales_summary AS target
    USING incremental AS source
        ON  target.category = source.category
        AND target.country  = source.country
        AND target.month    = source.month
    WHEN MATCHED THEN
        UPDATE SET
            total_orders = target.total_orders + source.total_orders,
            net_revenue  = target.net_revenue  + source.net_revenue
    WHEN NOT MATCHED THEN
        INSERT (category, country, month, total_orders, net_revenue)
        VALUES (source.category, source.country, source.month,
                source.total_orders, source.net_revenue)
""")

print("Upsert complete")

count_after = con.execute("SELECT COUNT(*) FROM lakehouse.default.sales_summary").fetchone()[0]
print(f"Row count after MERGE:  {count_after}")
print(f"Net new rows inserted:  {count_after - count_before}")

con.close()
