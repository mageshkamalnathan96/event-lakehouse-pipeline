"""Run the whole pipeline:  generate → bronze → silver → DQ → gold (star schema) → DQ → warehouse → AWS (S3, DynamoDB) → tuning

  python -m lakehouse.run --rows 5000000          full run (millions of events)
  python -m lakehouse.run --rows 50000 --days 7   quick run
  python -m lakehouse.run --aws off               skip the S3/DynamoDB step
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from . import aws, gold, quality, silver, tuning, warehouse
from .config import SETTINGS
from .generate import generate
from .spark import get_logger, get_spark, log_event, timed

log = get_logger("pipeline")


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description="ShopStream event lakehouse pipeline")
    ap.add_argument("--rows", type=int, default=5_000_000, help="total raw events to generate (all sources)")
    ap.add_argument("--days", type=int, default=SETTINGS.days)
    ap.add_argument("--skip-generate", action="store_true", help="reuse the existing bronze layer")
    ap.add_argument("--aws", choices=["mock", "aws", "off"], default=SETTINGS.aws_mode)
    ap.add_argument("--skip-tuning", action="store_true")
    ap.add_argument("--lake", default=str(SETTINGS.lake))
    args = ap.parse_args(argv)

    lake, reports = Path(args.lake), SETTINGS.reports
    reports.mkdir(parents=True, exist_ok=True)
    timings, summary = {}, {"rows_requested": args.rows, "days": args.days}
    spark = get_spark()
    log_event(log, "pipeline started", rows=args.rows, days=args.days, cores=spark.sparkContext.defaultParallelism)
    started = time.perf_counter()
    try:
        if not args.skip_generate:
            with timed(log, "generate_bronze", timings):
                summary["generated"] = generate(spark, args.rows, out=lake / "bronze", days=args.days)

        with timed(log, "build_silver", timings):
            summary["silver"] = silver.build_silver(spark, lake)
        checks = quality.check_silver(summary["silver"])
        quality.enforce(checks)

        with timed(log, "build_gold", timings):
            summary["gold"] = gold.build_gold(spark, lake)
        with timed(log, "quality_checks", timings):
            checks += quality.check_gold(spark, lake)
        (reports / "dq_report.json").write_text(json.dumps(checks, indent=2))
        quality.enforce(checks)
        summary["dq_checks_passed"] = f"{sum(c['ok'] for c in checks)}/{len(checks)}"

        with timed(log, "warehouse", timings):
            con = warehouse.load_warehouse(lake)
            (reports / "warehouse_queries.md").write_text(warehouse.to_markdown(warehouse.run_queries(con)))
            con.close()

        if args.aws != "off":
            with timed(log, "aws_s3_and_dynamodb", timings), aws.aws_endpoint(args.aws) as endpoint:
                summary["s3"] = aws.upload_lake(lake, endpoint)
                g = lambda n: spark.read.parquet(str(lake / "gold" / n))
                profiles = aws.customer_profiles(g("fact_orders"), g("fact_web_events"), g("dim_customer"), g("dim_product"))
                summary["dynamodb_profiles"] = aws.write_profiles(profiles, endpoint)
                sample = profiles.first()["customer_id"]
                t = time.perf_counter()
                summary["dynamodb_sample"] = {k: str(v) for k, v in (aws.get_profile(sample, endpoint) or {}).items()}
                summary["dynamodb_lookup_ms"] = round((time.perf_counter() - t) * 1000, 1)
            (reports / "athena_ddl.sql").write_text(aws.athena_ddl())

        if not args.skip_tuning:
            with timed(log, "query_tuning", timings):
                results = tuning.run(spark, lake)
                web_rows = summary["gold"]["fact_web_events"]
                (reports / "query_tuning.md").write_text(tuning.to_markdown(results, f"Measured on {web_rows:,} web events, {spark.sparkContext.defaultParallelism} CPU cores."))
                summary["tuning"] = results
    finally:
        summary["timings_seconds"] = timings
        summary["total_seconds"] = round(time.perf_counter() - started, 1)
        (reports / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str))
        spark.stop()
    log_event(log, "pipeline finished", seconds=summary["total_seconds"])
    return summary


if __name__ == "__main__":
    main()
