# Query tuning results

Measured on 4,486,590 web events, 2 CPU cores.

| Optimization | Before | ms | After | ms | Speed-up |
|---|---|---|---|---|---|
| File format (Spark) | raw JSON lines | 4,033.6 | Parquet (columnar, compressed) | 411.3 | **9.8×** |
| Partition pruning (DuckDB) | unpartitioned file, filter on date | 12.2 | partitioned by date_key | 7.2 | **1.7×** |
| Pre-aggregation (DuckDB) | fact ⨝ dimension + GROUP BY | 22.3 | daily sales mart | 1.5 | **14.9×** |
| Join strategy (Spark) | SortMergeJoin (shuffles both sides) | 1,864.5 | BroadcastHashJoin (small dim sent to every executor) | 458.4 | **4.1×** |
| Query rewrite (Spark) | COUNT(DISTINCT session_id) | 2,007.8 | approx_count_distinct (HyperLogLog, 2% error) | 689.7 | **2.9×** |

## Notes

- **File format (Spark):** Same data: 1043.9 MB as JSON vs 118.3 MB as Parquet; Parquet reads only the event_type column.
- **Partition pruning (DuckDB):** The partitioned query opens 3 of 93 files (one day); the flat file must be scanned in full.
- **Pre-aggregation (DuckDB):** Totals match exactly (checked in the data quality step); the mart trades storage for dashboard speed.
- **Join strategy (Spark):** dim_product has 5,001 rows, so broadcasting it avoids shuffling 4,486,590 fact rows.
- **Query rewrite (Spark):** Exact 500,000 vs approximate 502,111 sessions (0.42% off): fine for dashboards, not for billing.
