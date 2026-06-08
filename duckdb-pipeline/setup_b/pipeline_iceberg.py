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

# Warehouse name is '' for this local catalog — article shows 'warehouse_name' but that is wrong
con.execute("""
    ATTACH '' AS lakehouse (
        TYPE          iceberg,
        CLIENT_ID     'admin',
        CLIENT_SECRET 'password',
        ENDPOINT      'http://127.0.0.1:8181'
    )
""")

con.execute("CREATE SCHEMA IF NOT EXISTS lakehouse.default")

con.execute("""
    CREATE TABLE IF NOT EXISTS lakehouse.default.sales_summary (
        category     VARCHAR,
        country      VARCHAR,
        month        TIMESTAMP,
        total_orders BIGINT,
        net_revenue  DECIMAL(18,2)
    )
""")

con.execute("""
    INSERT INTO lakehouse.default.sales_summary
    SELECT
        category,
        country,
        DATE_TRUNC('month', order_date)  AS month,
        COUNT(*)                          AS total_orders,
        SUM(amount * (1 - discount_rate)) AS net_revenue
    FROM read_parquet('data/raw/sales.parquet')
    GROUP BY 1, 2, 3
""")

print("Initial load complete")
print(con.execute("SELECT COUNT(*) FROM lakehouse.default.sales_summary").fetchone())

con.close()
