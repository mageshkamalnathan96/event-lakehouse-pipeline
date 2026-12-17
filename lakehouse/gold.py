"""Gold layer: a dimensional model (star schema) plus pre-aggregated marts.

  dim_date, dim_customer, dim_product, dim_device   (surrogate keys; key -1 = "Unknown" member)
  fact_web_events   grain: one row per web event
  fact_orders       grain: one row per order (order + its latest payment)
  agg_daily_category_sales, agg_daily_funnel        (pre-aggregated for fast dashboards)

Facts never point at a missing dimension row: anything that doesn't match gets the Unknown member (-1),
so joins never drop facts and totals stay correct.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import SETTINGS


def _with_surrogate(df: DataFrame, natural_key: str, key_name: str, unknown: dict) -> DataFrame:
    keyed = df.withColumn(key_name, F.row_number().over(Window.orderBy(natural_key)).cast("int"))
    values = {key_name: -1, **unknown}
    unknown_row = df.sparkSession.createDataFrame([tuple(values.get(c) for c in keyed.columns)], schema=keyed.schema)
    return keyed.unionByName(unknown_row)


def build_gold(spark: SparkSession, lake=None) -> dict:
    lake = lake or SETTINGS.lake
    bronze, silver, gold = lake / "bronze", lake / "silver", lake / "gold"
    web = spark.read.parquet(str(silver / "web_events"))
    orders = spark.read.parquet(str(silver / "orders"))
    pays = spark.read.parquet(str(silver / "payments"))

    # ---------- dimensions ----------
    customers = spark.read.option("header", True).csv(str(bronze / "reference" / "customers"))
    dim_customer = _with_surrogate(customers, "customer_id", "customer_key",
                                   {"customer_id": "UNKNOWN", "segment": "Guest/Unknown", "signup_country": None, "signup_date": None})
    products = spark.read.option("header", True).option("inferSchema", True).csv(str(bronze / "reference" / "products"))
    dim_product = _with_surrogate(products, "product_id", "product_key", {"product_id": "UNKNOWN", "category": "Unknown", "list_price": None})
    devices = web.select("device_type", "device_os").dropna().distinct().withColumn("device_id", F.concat_ws("/", "device_type", "device_os"))
    dim_device = _with_surrogate(devices, "device_id", "device_key", {"device_type": "unknown", "device_os": "unknown", "device_id": "UNKNOWN"})
    bounds = web.select(F.min("event_date").alias("lo"), F.max("event_date").alias("hi")).first()
    dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{bounds.lo}'), to_date('{bounds.hi}'), interval 1 day)) AS date")
                .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                        F.date_format("date", "EEEE").alias("day_name"), F.weekofyear("date").alias("week"),
                        F.month("date").alias("month"), F.year("date").alias("year"),
                        F.dayofweek("date").isin(1, 7).alias("is_weekend")))

    cust_k = F.broadcast(dim_customer.select("customer_id", "customer_key"))
    prod_k = F.broadcast(dim_product.select("product_id", "product_key", "category"))
    dev_k = F.broadcast(dim_device.select("device_type", "device_os", "device_key"))
    date_key = F.date_format("event_date", "yyyyMMdd").cast("int")

    # ---------- fact_web_events ----------
    fact_web = (web.join(cust_k, "customer_id", "left").join(prod_k.drop("category"), "product_id", "left")
                .join(dev_k, ["device_type", "device_os"], "left")
                .select("event_id", date_key.alias("date_key"),
                        F.coalesce("customer_key", F.lit(-1)).alias("customer_key"),
                        F.coalesce("product_key", F.lit(-1)).alias("product_key"),
                        F.coalesce("device_key", F.lit(-1)).alias("device_key"),
                        "event_type", "session_id", "event_ts", "country"))

    # ---------- fact_orders (order + latest payment) ----------
    latest_pay = (pays.withColumn("_rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("payment_ts").desc())))
                  .where("_rn = 1").select("order_id", "result", "method", "amount", "latency_ms"))
    fact_orders = (orders.join(latest_pay, "order_id", "left").join(cust_k, "customer_id", "left").join(prod_k, "product_id", "left")
                   .select("order_id", date_key.alias("date_key"),
                           F.coalesce("customer_key", F.lit(-1)).alias("customer_key"),
                           F.coalesce("product_key", F.lit(-1)).alias("product_key"),
                           "order_ts", "qty", "unit_price", "status",
                           F.coalesce("result", F.lit("MISSING")).alias("payment_status"),
                           F.col("method").alias("payment_method"), F.col("latency_ms").alias("payment_latency_ms"),
                           F.when((F.col("status") == "PLACED") & (F.col("result") == "APPROVED"), F.col("qty") * F.col("unit_price"))
                            .otherwise(F.lit(0)).cast("decimal(14,2)").alias("revenue")))

    # ---------- marts ----------
    fo = fact_orders.join(F.broadcast(dim_product.select("product_key", "category")), "product_key")
    agg_sales = (fo.groupBy("date_key", "category")
                 .agg(F.count("*").alias("orders"), F.sum(F.when(F.col("revenue") > 0, F.col("qty")).otherwise(0)).alias("units"),
                      F.sum("revenue").alias("revenue")))
    funnel_web = fact_web.groupBy("date_key").pivot("event_type", ["page_view", "add_to_cart", "checkout"]).count()
    funnel_orders = fact_orders.groupBy("date_key").agg(F.sum(F.when(F.col("revenue") > 0, 1).otherwise(0)).alias("paid_orders"))
    agg_funnel = (funnel_web.join(funnel_orders, "date_key", "left").fillna(0)
                  .withColumn("cart_rate", F.round(F.col("add_to_cart") / F.col("page_view"), 4))
                  .withColumn("checkout_rate", F.round(F.col("checkout") / F.col("add_to_cart"), 4)))

    out = {"dim_date": dim_date, "dim_customer": dim_customer, "dim_product": dim_product, "dim_device": dim_device,
           "agg_daily_category_sales": agg_sales, "agg_daily_funnel": agg_funnel}
    for name, df in out.items():
        df.write.mode("overwrite").parquet(str(gold / name))
    # Facts are partitioned by date_key so date filters read only the partitions they need.
    fact_web.write.mode("overwrite").partitionBy("date_key").parquet(str(gold / "fact_web_events"))
    fact_orders.write.mode("overwrite").partitionBy("date_key").parquet(str(gold / "fact_orders"))
    return {name: spark.read.parquet(str(gold / name)).count()
            for name in [*out.keys(), "fact_web_events", "fact_orders"]}
