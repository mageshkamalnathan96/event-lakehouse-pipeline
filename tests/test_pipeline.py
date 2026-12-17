"""Tests for each layer of the pipeline: bronze generation, silver cleaning, gold star schema and data quality."""
import pytest
from pyspark.sql import functions as F

from lakehouse import quality, silver


def read(spark, lake, *parts):
    return spark.read.parquet(str(lake["root"].joinpath(*parts)))


# ---------- bronze ----------
def test_bronze_has_three_sources_and_reference_data(lake):
    b = lake["root"] / "bronze"
    for p in ["web", "orders", "payments", "reference/customers", "reference/products"]:
        assert any((b / p).rglob("part-*")), p


def test_bronze_is_messy_like_real_logs(spark, lake):
    raw = spark.read.text(str(lake["root"] / "bronze" / "web"))
    broken = raw.where(~F.col("value").endswith("}")).count()
    assert broken > 0, "some JSON lines should be cut off"
    ids = spark.read.json(str(lake["root"] / "bronze" / "web")).groupBy("event_id").count().where("count > 1").count()
    assert ids > 0, "some events should be sent twice"
    assert len({p.name for p in (lake["root"] / "bronze" / "web").iterdir() if p.is_dir()}) >= 4, "files land in daily ingest partitions"


# ---------- silver ----------
@pytest.mark.parametrize("source", ["web", "orders", "payments"])
def test_every_bronze_row_is_accounted_for(lake, source):
    s = lake["silver"][source]
    assert s["bronze_rows"] == s["silver_rows"] + s["quarantined"] + s["duplicates_removed"]
    assert s["duplicates_removed"] > 0 and s["quarantined"] > 0


def test_quarantine_records_the_reason(lake):
    assert {"malformed_json", "bad_timestamp"} <= set(lake["silver"]["web"]["quarantine_reasons"])
    assert "non_positive_qty" in lake["silver"]["orders"]["quarantine_reasons"]
    assert "non_positive_amount" in lake["silver"]["payments"]["quarantine_reasons"]


@pytest.mark.parametrize("table,key", [("web_events", "event_id"), ("orders", "order_id"), ("payments", "event_id")])
def test_silver_has_no_duplicate_keys(spark, lake, table, key):
    df = read(spark, lake, "silver", table)
    assert df.count() == df.select(key).distinct().count()


def test_silver_web_schema_is_flat_typed_and_partitioned(spark, lake):
    df = read(spark, lake, "silver", "web_events")
    types = dict(df.dtypes)
    assert types["event_ts"] == "timestamp" and types["event_date"] == "date"
    assert {"device_type", "device_os", "country"} <= set(df.columns)
    assert df.where("event_ts IS NULL OR event_type NOT IN ('page_view','add_to_cart','checkout')").count() == 0


def test_dedupe_keeps_the_latest_landed_copy(spark):
    df = spark.createDataFrame([("E1", "2026-11-01", 1), ("E1", "2026-11-02", 2), ("E2", "2026-11-01", 3)], ["event_id", "ingest_date", "v"])
    out = silver._dedupe(df.withColumn("ts_parsed", F.current_timestamp()), "event_id").orderBy("event_id").collect()
    assert [(r.event_id, r.v) for r in out] == [("E1", 2), ("E2", 3)]


def test_first_failed_rule_wins(spark):
    df = spark.createDataFrame([(None, -1), ("ok", -1), ("ok", 5)], ["id", "qty"])
    rule = silver._first_failure([("missing_id", F.col("id").isNull()), ("bad_qty", F.col("qty") < 1)])
    assert [r.f for r in df.select(rule.alias("f")).collect()] == ["missing_id", "bad_qty", None]


# ---------- gold ----------
def test_all_data_quality_checks_pass(spark, lake):
    checks = quality.check_silver(lake["silver"]) + quality.check_gold(spark, lake["root"])
    failed = [c for c in checks if not c["ok"]]
    assert failed == [], failed


@pytest.mark.parametrize("dim,key", [("dim_customer", "customer_key"), ("dim_product", "product_key"), ("dim_device", "device_key")])
def test_every_dimension_has_an_unknown_member(spark, lake, dim, key):
    assert read(spark, lake, "gold", dim).where(f"{key} = -1").count() == 1


def test_guest_web_events_point_to_unknown_customer(spark, lake):
    web = read(spark, lake, "silver", "web_events")
    guests = web.where("customer_id IS NULL").count()
    assert guests > 0
    assert read(spark, lake, "gold", "fact_web_events").where("customer_key = -1").count() == guests


def test_revenue_counts_only_placed_and_approved_orders(spark, lake):
    fo = read(spark, lake, "gold", "fact_orders")
    assert fo.where("revenue > 0 AND (status <> 'PLACED' OR payment_status <> 'APPROVED')").count() == 0
    assert fo.where("status = 'PLACED' AND payment_status = 'APPROVED' AND revenue <> qty * unit_price").count() == 0
    assert fo.where("payment_status = 'MISSING'").count() > 0, "about 2% of orders never get a payment event"


def test_dim_date_covers_every_fact_date(spark, lake):
    fact_dates = read(spark, lake, "gold", "fact_web_events").select("date_key").distinct()
    assert fact_dates.join(read(spark, lake, "gold", "dim_date"), "date_key", "left_anti").count() == 0


def test_enforce_raises_on_a_failed_check():
    with pytest.raises(quality.DataQualityError, match="revenue"):
        quality.enforce([{"check": "revenue matches", "ok": False, "detail": "1 vs 2"}, {"check": "x", "ok": True, "detail": ""}])
