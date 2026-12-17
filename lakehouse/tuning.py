"""Query tuning benchmarks: each optimization is measured before and after on the same data.

1. File format       raw JSON (bronze) vs columnar Parquet (silver), same aggregation in Spark
2. Partition pruning one-day query on date-partitioned vs unpartitioned facts (DuckDB)
3. Pre-aggregation   star join + GROUP BY on the fact vs reading the daily sales mart (DuckDB)
4. Join strategy     sort-merge join vs broadcast hash join for fact ⨝ small dimension (Spark)
5. Query rewrite     exact COUNT(DISTINCT) vs approx_count_distinct, with the accuracy cost (Spark)

Every timing is the median of several runs.
"""
from __future__ import annotations

import statistics
import time
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import SETTINGS
from .silver import WEB_SCHEMA


def _median_ms(fn, runs: int = 3) -> float:
    fn()  # warm-up (JIT, file cache) so the comparison is fair
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t) * 1000)
    return round(statistics.median(times), 1)


def _size_mb(path: Path, pattern: str) -> float:
    return round(sum(f.stat().st_size for f in path.rglob(pattern)) / 1e6, 1)


def run(spark: SparkSession, lake=None, runs: int = 3) -> list[dict]:
    lake = Path(lake or SETTINGS.lake)
    gold, results = (lake / "gold").resolve(), []

    def add(name, before_label, before_ms, after_label, after_ms, note):
        results.append({"name": name, "before": before_label, "before_ms": before_ms, "after": after_label, "after_ms": after_ms,
                        "speedup": round(before_ms / after_ms, 1) if after_ms else None, "note": note})

    # 1. JSON vs Parquet
    json_q = lambda: spark.read.schema(WEB_SCHEMA).json(str(lake / "bronze" / "web")).groupBy("event_type").count().collect()
    pq_q = lambda: spark.read.parquet(str(lake / "silver" / "web_events")).groupBy("event_type").count().collect()
    add("File format (Spark)", "raw JSON lines", _median_ms(json_q, runs), "Parquet (columnar, compressed)", _median_ms(pq_q, runs),
        f"Same data: {_size_mb(lake / 'bronze' / 'web', '*.txt') or _size_mb(lake / 'bronze' / 'web', 'part-*')} MB as JSON vs "
        f"{_size_mb(lake / 'silver' / 'web_events', '*.parquet')} MB as Parquet; Parquet reads only the event_type column.")

    # 2. Partition pruning (DuckDB)
    con = duckdb.connect()
    flat = lake / "tuning" / "fact_web_events_unpartitioned.parquet"
    flat.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM read_parquet('{gold}/fact_web_events/*/*.parquet', hive_partitioning=true) ORDER BY random()) "
                f"TO '{flat}' (FORMAT parquet)")
    day = con.execute(f"SELECT max(date_key) FROM read_parquet('{gold}/fact_web_events/*/*.parquet', hive_partitioning=true)").fetchone()[0]
    q_flat = f"SELECT event_type, count(*) FROM read_parquet('{flat}') WHERE date_key = {day} GROUP BY 1"
    q_part = f"SELECT event_type, count(*) FROM read_parquet('{gold}/fact_web_events/*/*.parquet', hive_partitioning=true) WHERE date_key = {day} GROUP BY 1"
    files_total = len(list((gold / "fact_web_events").rglob("*.parquet")))
    files_read = len(list((gold / "fact_web_events" / f"date_key={day}").rglob("*.parquet")))
    add("Partition pruning (DuckDB)", "unpartitioned file, filter on date", _median_ms(lambda: con.execute(q_flat).fetchall(), runs),
        "partitioned by date_key", _median_ms(lambda: con.execute(q_part).fetchall(), runs),
        f"The partitioned query opens {files_read} of {files_total} files (one day); the flat file must be scanned in full.")

    # 3. Pre-aggregation (DuckDB)
    q_star = (f"SELECT f.date_key, p.category, sum(f.revenue) FROM read_parquet('{gold}/fact_orders/*/*.parquet', hive_partitioning=true) f "
              f"JOIN read_parquet('{gold}/dim_product/*.parquet') p USING (product_key) GROUP BY 1, 2")
    q_mart = f"SELECT date_key, category, revenue FROM read_parquet('{gold}/agg_daily_category_sales/*.parquet')"
    add("Pre-aggregation (DuckDB)", "fact ⨝ dimension + GROUP BY", _median_ms(lambda: con.execute(q_star).fetchall(), runs),
        "daily sales mart", _median_ms(lambda: con.execute(q_mart).fetchall(), runs),
        "Totals match exactly (checked in the data quality step); the mart trades storage for dashboard speed.")

    # 4. Join strategy (Spark)
    fw = spark.read.parquet(str(gold / "fact_web_events"))
    dp = spark.read.parquet(str(gold / "dim_product"))
    smj = lambda: fw.join(dp.hint("merge"), "product_key").groupBy("category").count().collect()
    bhj = lambda: fw.join(F.broadcast(dp), "product_key").groupBy("category").count().collect()
    plan_smj = "SortMergeJoin" if "SortMergeJoin" in fw.join(dp.hint("merge"), "product_key")._jdf.queryExecution().executedPlan().toString() else "?"
    plan_bhj = "BroadcastHashJoin" if "BroadcastHashJoin" in fw.join(F.broadcast(dp), "product_key")._jdf.queryExecution().executedPlan().toString() else "?"
    add("Join strategy (Spark)", f"{plan_smj} (shuffles both sides)", _median_ms(smj, runs),
        f"{plan_bhj} (small dim sent to every executor)", _median_ms(bhj, runs),
        f"dim_product has {dp.count():,} rows, so broadcasting it avoids shuffling {fw.count():,} fact rows.")

    # 5. Approximate distinct count (Spark)
    exact = lambda: fw.agg(F.countDistinct("session_id")).first()[0]
    approx = lambda: fw.agg(F.approx_count_distinct("session_id", 0.02)).first()[0]
    e, a = exact(), approx()
    add("Query rewrite (Spark)", "COUNT(DISTINCT session_id)", _median_ms(exact, runs), "approx_count_distinct (HyperLogLog, 2% error)",
        _median_ms(approx, runs), f"Exact {e:,} vs approximate {a:,} sessions ({abs(a - e) / e:.2%} off): fine for dashboards, not for billing.")
    con.close()
    return results


def to_markdown(results: list[dict], rows_note: str = "") -> str:
    out = ["# Query tuning results", "", rows_note, "", "| Optimization | Before | ms | After | ms | Speed-up |", "|---|---|---|---|---|---|"]
    for r in results:
        out.append(f"| {r['name']} | {r['before']} | {r['before_ms']:,} | {r['after']} | {r['after_ms']:,} | **{r['speedup']}×** |")
    out += ["", "## Notes", ""] + [f"- **{r['name']}:** {r['note']}" for r in results]
    return "\n".join(out) + "\n"
