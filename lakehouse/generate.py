"""Generate synthetic log events from three sources straight into the bronze (raw) layer, using Spark.

Generating with Spark keeps millions of rows fast and spreads the work across partitions.
The data is deliberately messy, like real logs: ~0.5% duplicates, ~0.2% invalid values,
~0.1% broken JSON lines and ~1% late events (landed the day after they happened).

Sources (as different teams would emit them):
  web      clickstream, JSON lines, nested device/geo objects
  orders   order service, CSV with a header
  payments payment service, nested JSON
plus reference data: customers.csv and products.csv
"""
from __future__ import annotations

import shutil
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import SETTINGS

CATEGORIES = ["Electronics", "Home", "Kitchen", "Books", "Toys", "Sports", "Beauty", "Grocery", "Fashion", "Garden"]
COUNTRIES = ["CA", "US", "UK", "IN", "DE"]
SEGMENTS = ["New", "Regular", "Loyal", "VIP"]
DEVICES = [("mobile", "iOS"), ("mobile", "Android"), ("desktop", "Windows"), ("desktop", "macOS"), ("tablet", "iPadOS")]


def _pick(values: list, seed_col) -> F.Column:
    """Pick from a list using a deterministic hash-based index."""
    arr = F.array(*[F.lit(v) for v in values])
    return F.element_at(arr, (F.abs(F.hash(seed_col)) % len(values) + 1).cast("int"))


def _sizes(total: int) -> dict:
    web = int(total * 0.90)
    orders = max(int(total * 0.05), 10)
    return {"web": web, "orders": orders, "customers": max(total // 30, 100), "products": max(min(total // 1000, 5000), 50)}


def generate(spark: SparkSession, total_events: int, out=None, days: int | None = None, start_date: str | None = None, seed: int | None = None) -> dict:
    out = out or SETTINGS.layer("bronze")
    days = days or SETTINGS.days
    seed = SETTINGS.seed if seed is None else seed
    start = int(datetime.fromisoformat(start_date or SETTINGS.start_date).replace(tzinfo=timezone.utc).timestamp())
    shutil.rmtree(out, ignore_errors=True)
    n = _sizes(total_events)
    parts = max(spark.sparkContext.defaultParallelism * 2, 4)

    # ---------- reference data ----------
    customers = (spark.range(n["customers"], numPartitions=parts)
                 .select(F.format_string("C%07d", "id").alias("customer_id"),
                         _pick(SEGMENTS, F.col("id") * 7).alias("segment"),
                         _pick(COUNTRIES, F.col("id") * 13).alias("signup_country"),
                         F.date_add(F.lit("2023-01-01"), (F.abs(F.hash("id")) % 1300).cast("int")).alias("signup_date")))
    products = (spark.range(n["products"], numPartitions=2)
                .select(F.format_string("P%05d", "id").alias("product_id"),
                        _pick(CATEGORIES, F.col("id") * 3).alias("category"),
                        F.round(F.lit(5) + (F.abs(F.hash(F.col("id") * 11)) % 49500) / 100, 2).alias("list_price")))
    customers.coalesce(1).write.option("header", True).csv(str(out / "reference" / "customers"))
    products.coalesce(1).write.option("header", True).csv(str(out / "reference" / "products"))

    # ---------- web clickstream (JSON lines) ----------
    ts = (F.lit(start) + (F.rand(seed) * days * 86400).cast("long"))
    web = (spark.range(n["web"], numPartitions=parts)
           .withColumn("ts", ts)
           .withColumn("r", F.rand(seed + 1))
           .withColumn("event_type", F.when(F.col("r") < 0.80, "page_view").when(F.col("r") < 0.95, "add_to_cart").otherwise("checkout"))
           .withColumn("customer_id", F.when(F.rand(seed + 2) < 0.15, F.lit(None)).otherwise(F.format_string("C%07d", (F.rand(seed + 3) * n["customers"]).cast("long"))))
           .withColumn("product_id", F.format_string("P%05d", (F.pow(F.rand(seed + 4), 2) * n["products"]).cast("long")))  # skewed: some products are popular
           .withColumn("dev", (F.rand(seed + 5) * len(DEVICES)).cast("int")))
    dev_type = F.element_at(F.array(*[F.lit(d[0]) for d in DEVICES]), F.col("dev") + 1)
    dev_os = F.element_at(F.array(*[F.lit(d[1]) for d in DEVICES]), F.col("dev") + 1)
    web = web.select(
        F.concat(F.lit("W"), F.col("id").cast("string")).alias("event_id"),
        F.from_unixtime("ts").alias("ts"),
        F.concat(F.lit("S"), (F.col("id") / 9).cast("long").cast("string")).alias("session_id"),
        "customer_id", "event_type",
        F.concat(F.lit("/product/"), F.col("product_id")).alias("page"), "product_id",
        F.struct(dev_type.alias("type"), dev_os.alias("os")).alias("device"),
        F.struct(_pick(COUNTRIES, F.col("id") % 977).alias("country")).alias("geo"),
    )
    _write_json_lines(_dirty(web, "event_id", seed, invalid=lambda d: d.withColumn("ts", F.lit("not-a-timestamp"))), out / "web", seed)

    # ---------- order service (CSV) ----------
    prod_prices = products.select("product_id", "list_price")
    orders = (spark.range(n["orders"], numPartitions=parts)
              .withColumn("ts", ts)
              .select(F.format_string("O%09d", "id").alias("order_id"),
                      F.concat(F.lit("OE"), F.col("id").cast("string")).alias("event_id"),
                      F.from_unixtime("ts").alias("ts"),
                      F.format_string("C%07d", (F.rand(seed + 6) * n["customers"]).cast("long")).alias("customer_id"),
                      F.format_string("P%05d", (F.pow(F.rand(seed + 7), 2) * n["products"]).cast("long")).alias("product_id"),
                      (F.lit(1) + (F.rand(seed + 8) * 4).cast("int")).alias("qty"),
                      F.when(F.rand(seed + 9) < 0.05, "CANCELLED").otherwise("PLACED").alias("status"),
                      F.rand(seed + 10).alias("pr"))
              .join(F.broadcast(prod_prices), "product_id")
              .withColumn("unit_price", F.round(F.col("list_price") * (F.lit(0.9) + F.col("pr") * 0.2), 2))
              .drop("list_price", "pr"))
    orders_dirty = _dirty(orders, "event_id", seed + 20, invalid=lambda d: d.withColumn("qty", -F.col("qty")))
    (orders_dirty.withColumn("ingest_date", _ingest_date(seed + 21))
     .select("order_id", "event_id", "ts", "customer_id", "product_id", "qty", "unit_price", "status", "ingest_date")
     .write.partitionBy("ingest_date").option("header", True).csv(str(out / "orders")))

    # ---------- payment service (nested JSON) ----------
    clean_orders = orders.select("order_id", "ts", "qty", "unit_price")
    payments = (clean_orders.where(F.rand(seed + 11) < 0.98)  # ~2% of orders never get a payment event
                .select(F.concat(F.lit("PE"), F.col("order_id")).alias("event_id"),
                        F.from_unixtime(F.unix_timestamp("ts") + 5 + (F.rand(seed + 12) * 120).cast("int")).alias("ts"),
                        "order_id",
                        F.struct(_pick(["card", "card", "card", "paypal", "gift_card"], F.col("order_id")).alias("method"),
                                 F.round(F.col("qty") * F.col("unit_price"), 2).alias("amount"),
                                 F.lit("CAD").alias("currency")).alias("payment"),
                        F.when(F.rand(seed + 13) < 0.07, "DECLINED").otherwise("APPROVED").alias("result"),
                        (F.lit(80) + F.pow(F.rand(seed + 14), 3) * 2500).cast("int").alias("latency_ms")))
    pay_dirty = _dirty(payments, "event_id", seed + 30,
                       invalid=lambda d: d.withColumn("payment", F.struct(F.col("payment.method"), F.lit(-1.0).alias("amount"), F.col("payment.currency"))))
    _write_json_lines(pay_dirty, out / "payments", seed + 31)

    return {"web_events": n["web"], "orders": n["orders"], "customers": n["customers"], "products": n["products"]}


def _dirty(df: DataFrame, id_col: str, seed: int, invalid) -> DataFrame:
    """Add duplicates (same id, landed again) and invalid rows, like real event logs."""
    dupes = df.sample(fraction=0.005, seed=seed)
    bad = invalid(df.sample(fraction=0.002, seed=seed + 1))
    good = df.join(bad.select(id_col), id_col, "left_anti")
    return good.unionByName(bad).unionByName(dupes)


def _ingest_date(seed: int) -> F.Column:
    """The day the file landed: usually the event day, ~1% one day late."""
    late = F.when(F.rand(seed) < 0.01, 1).otherwise(0)
    return F.date_format(F.date_add(F.to_date("ts"), late), "yyyy-MM-dd")


def _write_json_lines(df: DataFrame, path, seed: int) -> None:
    """Write JSON lines partitioned by ingest_date; ~0.1% of lines are cut off (broken JSON)."""
    lines = df.withColumn("ingest_date", _ingest_date(seed)).withColumn("value", F.to_json(F.struct(*[c for c in df.columns])))
    lines = lines.withColumn("value", F.when(F.rand(seed + 99) < 0.001, F.expr("substring(value, 1, 25)")).otherwise(F.col("value")))
    lines.select("value", "ingest_date").write.partitionBy("ingest_date").text(str(path))
