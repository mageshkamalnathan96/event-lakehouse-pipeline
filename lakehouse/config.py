"""Settings for the pipeline. Everything can be overridden with environment variables."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    lake: Path = field(default_factory=lambda: Path(os.getenv("LAKE_DIR", "lake")))
    reports: Path = field(default_factory=lambda: Path(os.getenv("REPORTS_DIR", "reports")))
    warehouse_db: Path = field(default_factory=lambda: Path(os.getenv("WAREHOUSE_DB", "warehouse/shopstream.duckdb")))
    start_date: str = os.getenv("START_DATE", "2026-11-01")
    days: int = int(os.getenv("DAYS", "30"))
    seed: int = int(os.getenv("SEED", "42"))
    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")
    shuffle_partitions: int = int(os.getenv("SHUFFLE_PARTITIONS", "8"))
    # AWS: "mock" runs a local moto server (no account needed); "aws" uses real AWS credentials.
    aws_mode: str = os.getenv("AWS_MODE", "mock")
    aws_region: str = os.getenv("AWS_REGION", "ca-central-1")
    s3_bucket: str = os.getenv("S3_BUCKET", "shopstream-lakehouse-demo")
    dynamodb_table: str = os.getenv("DYNAMODB_TABLE", "shopstream-customer-profiles")

    def layer(self, name: str) -> Path:
        return self.lake / name


SETTINGS = Settings()
