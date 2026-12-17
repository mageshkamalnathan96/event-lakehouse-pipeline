"""Shared fixtures: one small Spark session and one small lake built once for the whole test run."""
import os

import pytest

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")


@pytest.fixture(scope="session")
def spark():
    from lakehouse.spark import get_spark
    s = get_spark("lakehouse-tests", master="local[2]", shuffle_partitions=4)
    yield s
    s.stop()


@pytest.fixture(scope="session")
def lake(spark, tmp_path_factory):
    from lakehouse import gold, silver
    from lakehouse.generate import generate
    root = tmp_path_factory.mktemp("lake")
    generated = generate(spark, 40_000, out=root / "bronze", days=4, start_date="2026-11-01", seed=7)
    stats = silver.build_silver(spark, root)
    counts = gold.build_gold(spark, root)
    return {"root": root, "generated": generated, "silver": stats, "gold": counts}
