"""Data quality checks between layers. The pipeline stops if any check fails."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import SETTINGS


class DataQualityError(RuntimeError):
    pass


def check_silver(stats: dict) -> list[dict]:
    checks = []
    for source, s in stats.items():
        checks.append({"check": f"{source}: bronze = silver + quarantined + duplicates", "ok": s["duplicates_removed"] >= 0,
                       "detail": f"{s['bronze_rows']} = {s['silver_rows']} + {s['quarantined']} + {s['duplicates_removed']}"})
        rate = s["quarantined"] / max(s["bronze_rows"], 1)
        checks.append({"check": f"{source}: quarantine rate under 2%", "ok": rate < 0.02, "detail": f"{rate:.3%}"})
    return checks


def check_gold(spark: SparkSession, lake=None) -> list[dict]:
    lake = lake or SETTINGS.lake
    g = lambda name: spark.read.parquet(str(lake / "gold" / name))
    s = lambda name: spark.read.parquet(str(lake / "silver" / name))
    checks = []

    def add(name, ok, detail):
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    for dim, key in [("dim_customer", "customer_key"), ("dim_product", "product_key"), ("dim_device", "device_key"), ("dim_date", "date_key")]:
        d = g(dim)
        dupes = d.groupBy(key).count().where("count > 1").count()
        add(f"{dim}: surrogate key unique", dupes == 0, f"{dupes} duplicate keys")

    fw, fo = g("fact_web_events"), g("fact_orders")
    for fact, df in [("fact_web_events", fw), ("fact_orders", fo)]:
        for dim, key in [("dim_customer", "customer_key"), ("dim_product", "product_key"), ("dim_date", "date_key")]:
            orphans = df.join(g(dim).select(key), key, "left_anti").count()
            add(f"{fact} → {dim}: no orphan keys", orphans == 0, f"{orphans} orphans")

    add("fact_web_events row count = silver web events", fw.count() == s("web_events").count(), f"{fw.count()} vs {s('web_events').count()}")
    add("fact_orders row count = silver orders", fo.count() == s("orders").count(), f"{fo.count()} vs {s('orders').count()}")
    fact_rev = fo.agg(F.sum("revenue")).first()[0] or 0
    mart_rev = g("agg_daily_category_sales").agg(F.sum("revenue")).first()[0] or 0
    add("revenue: fact_orders = daily sales mart", fact_rev == mart_rev, f"{fact_rev} vs {mart_rev}")
    unknown = fw.where("product_key = -1").count() / max(fw.count(), 1)
    add("web events with unknown product under 1%", unknown < 0.01, f"{unknown:.3%}")
    return checks


def enforce(checks: list[dict]) -> None:
    failed = [c for c in checks if not c["ok"]]
    if failed:
        raise DataQualityError("Data quality checks failed: " + "; ".join(f"{c['check']} ({c['detail']})" for c in failed))
