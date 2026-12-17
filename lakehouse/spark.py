"""Spark session factory and a tiny timing/logging helper."""
from __future__ import annotations

import json
import logging
import sys
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession

from .config import SETTINGS


def get_spark(app: str = "shopstream-lakehouse", master: str | None = None, shuffle_partitions: int | None = None) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app)
        .master(master or SETTINGS.spark_master)
        .config("spark.sql.shuffle.partitions", shuffle_partitions or SETTINGS.shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "level": record.levelname, "step": record.name, "msg": record.getMessage()}
        payload.update(getattr(record, "extra_fields", {}))
        return json.dumps(payload)


def get_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    if not log.handlers:
        h = logging.StreamHandler(sys.stderr)
        h.setFormatter(JsonFormatter())
        log.addHandler(h)
        log.setLevel(logging.INFO)
        log.propagate = False
    return log


def log_event(log: logging.Logger, msg: str, **fields) -> None:
    log.info(msg, extra={"extra_fields": fields})


@contextmanager
def timed(log: logging.Logger, step: str, results: dict | None = None):
    start = time.perf_counter()
    yield
    seconds = round(time.perf_counter() - start, 2)
    log_event(log, f"{step} finished", seconds=seconds)
    if results is not None:
        results[step] = seconds
