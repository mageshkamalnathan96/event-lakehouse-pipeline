"""Silver layer: enforce schemas, quarantine bad records, remove duplicates, store as partitioned Parquet.

For every source:  bronze rows = silver rows + quarantined rows + duplicates removed  (checked in quality.py)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import SETTINGS

WEB_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("ts", T.StringType()), T.StructField("session_id", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("event_type", T.StringType()), T.StructField("page", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("device", T.StructType([T.StructField("type", T.StringType()), T.StructField("os", T.StringType())])),
    T.StructField("geo", T.StructType([T.StructField("country", T.StringType())])),
    T.StructField("_corrupt_record", T.StringType()),
])
ORDER_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()), T.StructField("event_id", T.StringType()), T.StructField("ts", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("product_id", T.StringType()), T.StructField("qty", T.IntegerType()),
    T.StructField("unit_price", T.DecimalType(10, 2)), T.StructField("status", T.StringType()), T.StructField("_corrupt_record", T.StringType()),
])
PAYMENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("ts", T.StringType()), T.StructField("order_id", T.StringType()),
    T.StructField("payment", T.StructType([T.StructField("method", T.StringType()), T.StructField("amount", T.DecimalType(12, 2)),
                                           T.StructField("currency", T.StringType())])),
    T.StructField("result", T.StringType()), T.StructField("latency_ms", T.IntegerType()), T.StructField("_corrupt_record", T.StringType()),
])

EVENT_TYPES = ["page_view", "add_to_cart", "checkout"]


def _first_failure(rules: list[tuple[str, F.Column]]) -> F.Column:
    """Return the name of the first rule a row breaks, or null if it passes them all."""
    expr = F.lit(None).cast("string")
    for name, broken in reversed(rules):
        expr = F.when(broken, F.lit(name)).otherwise(expr)
    return expr


def _dedupe(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per key: the most recently landed copy (late re-sends win)."""
    w = Window.partitionBy(key).orderBy(F.col("ingest_date").desc(), F.col("ts_parsed").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _split(df: DataFrame, rules, key: str):
    checked = df.withColumn("dq_failure", _first_failure(rules))
    bad = checked.where(F.col("dq_failure").isNotNull())
    good = _dedupe(checked.where(F.col("dq_failure").isNull()).drop("dq_failure", "_corrupt_record"), key)
    return good, bad


def build_silver(spark: SparkSession, lake=None) -> dict:
    lake = lake or SETTINGS.lake
    bronze, silver, quarantine = lake / "bronze", lake / "silver", lake / "quarantine"
    stats = {}

    # ---- web clickstream ----
    web = (spark.read.schema(WEB_SCHEMA).option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(str(bronze / "web")).withColumn("ts_parsed", F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss")).cache())
    web_rules = [("malformed_json", F.col("_corrupt_record").isNotNull()),
                 ("missing_event_id", F.col("event_id").isNull()),
                 ("bad_timestamp", F.col("ts_parsed").isNull()),
                 ("bad_event_type", ~F.col("event_type").isin(EVENT_TYPES))]
    good, bad = _split(web, web_rules, "event_id")
    good = good.select("event_id", F.col("ts_parsed").alias("event_ts"), "session_id", "customer_id", "event_type", "product_id",
                       F.col("device.type").alias("device_type"), F.col("device.os").alias("device_os"), F.col("geo.country").alias("country"),
                       F.to_date("ts_parsed").alias("event_date"), "ingest_date")
    stats["web"] = _write(good, bad, silver / "web_events", quarantine / "web", web.count())
    web.unpersist()

    # ---- orders ----
    orders = (spark.read.schema(ORDER_SCHEMA).option("header", True).option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", "_corrupt_record").csv(str(bronze / "orders"))
              .withColumn("ts_parsed", F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss")).cache())
    order_rules = [("malformed_row", F.col("_corrupt_record").isNotNull()),
                   ("missing_ids", F.col("order_id").isNull() | F.col("customer_id").isNull() | F.col("product_id").isNull()),
                   ("bad_timestamp", F.col("ts_parsed").isNull()),
                   ("non_positive_qty", F.col("qty").isNull() | (F.col("qty") < 1)),
                   ("non_positive_price", F.col("unit_price").isNull() | (F.col("unit_price") <= 0)),
                   ("bad_status", ~F.col("status").isin("PLACED", "CANCELLED"))]
    good, bad = _split(orders, order_rules, "order_id")
    good = good.select("order_id", F.col("ts_parsed").alias("order_ts"), "customer_id", "product_id", "qty", "unit_price", "status",
                       F.to_date("ts_parsed").alias("event_date"), "ingest_date")
    stats["orders"] = _write(good, bad, silver / "orders", quarantine / "orders", orders.count())
    orders.unpersist()

    # ---- payments ----
    pays = (spark.read.schema(PAYMENT_SCHEMA).option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
            .json(str(bronze / "payments")).withColumn("ts_parsed", F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss")).cache())
    pay_rules = [("malformed_json", F.col("_corrupt_record").isNotNull()),
                 ("missing_ids", F.col("event_id").isNull() | F.col("order_id").isNull()),
                 ("bad_timestamp", F.col("ts_parsed").isNull()),
                 ("non_positive_amount", F.col("payment.amount").isNull() | (F.col("payment.amount") <= 0)),
                 ("bad_result", ~F.col("result").isin("APPROVED", "DECLINED"))]
    good, bad = _split(pays, pay_rules, "event_id")
    good = good.select("event_id", F.col("ts_parsed").alias("payment_ts"), "order_id", F.col("payment.method").alias("method"),
                       F.col("payment.amount").alias("amount"), F.col("payment.currency").alias("currency"),
                       "result", "latency_ms", F.to_date("ts_parsed").alias("event_date"), "ingest_date")
    stats["payments"] = _write(good, bad, silver / "payments", quarantine / "payments", pays.count())
    pays.unpersist()
    return stats


def _write(good: DataFrame, bad: DataFrame, good_path, bad_path, bronze_rows: int) -> dict:
    good.write.mode("overwrite").partitionBy("event_date").parquet(str(good_path))
    bad.withColumn("quarantined_at", F.current_timestamp()).write.mode("overwrite").json(str(bad_path))
    spark = good.sparkSession
    silver_rows = spark.read.parquet(str(good_path)).count()
    q = spark.read.json(str(bad_path))
    quarantined = q.count()
    reasons = {r["dq_failure"]: r["count"] for r in q.groupBy("dq_failure").count().collect()} if quarantined else {}
    return {"bronze_rows": bronze_rows, "silver_rows": silver_rows, "quarantined": quarantined,
            "duplicates_removed": bronze_rows - silver_rows - quarantined, "quarantine_reasons": reasons}
