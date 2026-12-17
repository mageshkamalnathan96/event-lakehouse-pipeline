"""Tests for the serving side: DuckDB warehouse, AWS (S3 + DynamoDB via a local moto server) and query tuning."""
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakehouse import aws, tuning, warehouse


def test_warehouse_star_queries_agree_with_the_facts(spark, lake, tmp_path):
    con = warehouse.load_warehouse(lake["root"], tmp_path / "wh.duckdb")
    results = {r["title"]: r["rows"] for r in warehouse.run_queries(con)}
    assert len(results) == len(warehouse.QUERIES)
    by_cat = results["Revenue by category (star join)"]["revenue"].sum()
    fact_total = spark.read.parquet(str(lake["root"] / "gold" / "fact_orders")).agg(F.sum("revenue")).first()[0]
    assert round(float(by_cat), 2) == float(fact_total)  # pandas returns floats; compare to the cent
    funnel = results["Conversion funnel by device"]
    assert (funnel["page_views"] > funnel["add_to_cart"]).all() and (funnel["add_to_cart"] > funnel["checkouts"]).all()


@pytest.fixture(scope="module")
def endpoint():
    with aws.aws_endpoint("mock") as ep:
        yield ep


def test_s3_upload_keeps_partition_layout(lake, endpoint):
    out = aws.upload_lake(lake["root"], endpoint, bucket="test-lake")
    keys = [o["Key"] for o in aws.client("s3", endpoint).list_objects_v2(Bucket="test-lake", MaxKeys=1000)["Contents"]]
    assert out["files"] > 0
    assert any(k.startswith("gold/fact_orders/date_key=") for k in keys)
    assert any(k.startswith("silver/web_events/event_date=") for k in keys)


def test_dynamodb_profiles_are_written_in_parallel_and_readable_by_key(spark, lake, endpoint):
    g = lambda n: spark.read.parquet(str(lake["root"] / "gold" / n))
    profiles = aws.customer_profiles(g("fact_orders"), g("fact_web_events"), g("dim_customer"), g("dim_product"))
    n = aws.write_profiles(profiles.repartition(3), endpoint, table="test-profiles")
    assert n > 0
    sample = profiles.where(F.size("recent_products") > 0).first()
    item = aws.get_profile(sample["customer_id"], endpoint, table="test-profiles")
    assert item["favourite_category"] == sample["favourite_category"]
    assert isinstance(item["lifetime_value"], Decimal) and item["lifetime_value"] > 0
    assert 1 <= len(item["recent_products"]) <= 5
    assert aws.get_profile("C9999999", endpoint, table="test-profiles") is None


def test_athena_ddl_points_at_partitioned_gold_tables():
    ddl = aws.athena_ddl(bucket="my-bucket")
    assert "PARTITIONED BY (date_key int)" in ddl and "s3://my-bucket/gold/fact_orders/" in ddl
    assert ddl.count("CREATE EXTERNAL TABLE") == 4 and "MSCK REPAIR TABLE" in ddl


def test_tuning_benchmarks_compare_the_right_plans(spark, lake):
    results = {r["name"]: r for r in tuning.run(spark, lake["root"], runs=1)}
    assert len(results) == 5
    assert results["Join strategy (Spark)"]["before"].startswith("SortMergeJoin")
    assert results["Join strategy (Spark)"]["after"].startswith("BroadcastHashJoin")
    assert all(r["before_ms"] > 0 and r["after_ms"] > 0 for r in results.values())
    assert "| Optimization |" in tuning.to_markdown(list(results.values()))
