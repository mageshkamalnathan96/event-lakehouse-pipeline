"""Warehouse: load the gold star schema into DuckDB and run the analytics queries analysts would use.

Dimensions and marts are loaded as tables; the large facts stay as external Parquet (lakehouse style),
read with partition pruning on date_key.
"""
from __future__ import annotations

import time
from pathlib import Path

import duckdb

from .config import SETTINGS

QUERIES = {
    "Revenue by category (star join)": """
        SELECT p.category, COUNT(*) AS orders, SUM(f.revenue) AS revenue, ROUND(AVG(f.revenue), 2) AS avg_order_value
        FROM fact_orders f JOIN dim_product p USING (product_key)
        WHERE f.revenue > 0 GROUP BY p.category ORDER BY revenue DESC""",
    "Conversion funnel by device": """
        SELECT d.device_type,
               COUNT(*) FILTER (WHERE event_type = 'page_view')   AS page_views,
               COUNT(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_cart,
               COUNT(*) FILTER (WHERE event_type = 'checkout')    AS checkouts,
               ROUND(COUNT(*) FILTER (WHERE event_type = 'checkout') * 100.0 / COUNT(*) FILTER (WHERE event_type = 'page_view'), 2) AS checkout_pct
        FROM fact_web_events f JOIN dim_device d USING (device_key) GROUP BY d.device_type ORDER BY page_views DESC""",
    "Revenue by customer segment and weekday/weekend": """
        SELECT c.segment, CASE WHEN dt.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type, SUM(f.revenue) AS revenue
        FROM fact_orders f JOIN dim_customer c USING (customer_key) JOIN dim_date dt USING (date_key)
        GROUP BY ALL ORDER BY c.segment, day_type""",
    "Payment health": """
        SELECT payment_status, payment_method, COUNT(*) AS orders,
               ROUND(quantile_cont(payment_latency_ms, 0.95)) AS p95_latency_ms
        FROM fact_orders GROUP BY ALL ORDER BY orders DESC""",
    "Top 5 products by revenue (last 7 days)": """
        SELECT p.product_id, p.category, SUM(f.revenue) AS revenue
        FROM fact_orders f JOIN dim_product p USING (product_key)
        WHERE f.date_key >= (SELECT MAX(date_key) FROM dim_date) - 6
        GROUP BY ALL ORDER BY revenue DESC LIMIT 5""",
}


def load_warehouse(lake=None, db_path=None) -> duckdb.DuckDBPyConnection:
    lake = Path(lake or SETTINGS.lake)
    db_path = Path(db_path or SETTINGS.warehouse_db)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()
    con = duckdb.connect(str(db_path))
    gold = (lake / "gold").resolve()
    for t in ["dim_date", "dim_customer", "dim_product", "dim_device", "agg_daily_category_sales", "agg_daily_funnel"]:
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{gold / t}/*.parquet')")
    for t in ["fact_web_events", "fact_orders"]:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{gold / t}/*/*.parquet', hive_partitioning = true)")
    return con


def run_queries(con: duckdb.DuckDBPyConnection) -> list[dict]:
    results = []
    for title, sql in QUERIES.items():
        start = time.perf_counter()
        df = con.execute(sql).fetchdf()
        results.append({"title": title, "ms": round((time.perf_counter() - start) * 1000, 1), "rows": df, "sql": " ".join(sql.split())})
    return results


def to_markdown(results: list[dict]) -> str:
    out = ["# Warehouse queries (DuckDB over the gold star schema)", ""]
    for r in results:
        out += [f"## {r['title']}  ({r['ms']} ms)", "", "```sql", r["sql"], "```", "", r["rows"].to_markdown(index=False, floatfmt=",.2f", intfmt=","), ""]
    return "\n".join(out)
