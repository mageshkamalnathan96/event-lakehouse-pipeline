# Warehouse queries (DuckDB over the gold star schema)

## Revenue by category (star join)  (307.5 ms)

```sql
SELECT p.category, COUNT(*) AS orders, SUM(f.revenue) AS revenue, ROUND(AVG(f.revenue), 2) AS avg_order_value FROM fact_orders f JOIN dim_product p USING (product_key) WHERE f.revenue > 0 GROUP BY p.category ORDER BY revenue DESC
```

| category    |   orders |       revenue |   avg_order_value |
|:------------|---------:|--------------:|------------------:|
| Sports      |   25,461 | 15,332,954.01 |            602.21 |
| Beauty      |   21,688 | 14,709,857.84 |            678.25 |
| Garden      |   23,274 | 14,667,619.45 |            630.21 |
| Books       |   21,442 | 14,134,886.36 |            659.21 |
| Grocery     |   22,322 | 13,437,586.44 |            601.99 |
| Electronics |   21,010 | 13,171,433.37 |            626.91 |
| Fashion     |   20,039 | 13,076,685.48 |            652.56 |
| Kitchen     |   19,633 | 12,958,199.83 |            660.02 |
| Toys        |   20,020 | 12,817,825.34 |            640.25 |
| Home        |   20,019 | 12,655,973.71 |            632.20 |

## Conversion funnel by device  (76.0 ms)

```sql
SELECT d.device_type, COUNT(*) FILTER (WHERE event_type = 'page_view') AS page_views, COUNT(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_cart, COUNT(*) FILTER (WHERE event_type = 'checkout') AS checkouts, ROUND(COUNT(*) FILTER (WHERE event_type = 'checkout') * 100.0 / COUNT(*) FILTER (WHERE event_type = 'page_view'), 2) AS checkout_pct FROM fact_web_events f JOIN dim_device d USING (device_key) GROUP BY d.device_type ORDER BY page_views DESC
```

| device_type   |   page_views |   add_to_cart |   checkouts |   checkout_pct |
|:--------------|-------------:|--------------:|------------:|---------------:|
| mobile        |    1,436,388 |       270,400 |      90,173 |           6.28 |
| desktop       |    1,433,637 |       269,803 |      89,969 |           6.28 |
| tablet        |      716,122 |       134,476 |      45,622 |           6.37 |

## Revenue by customer segment and weekday/weekend  (39.0 ms)

```sql
SELECT c.segment, CASE WHEN dt.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type, SUM(f.revenue) AS revenue FROM fact_orders f JOIN dim_customer c USING (customer_key) JOIN dim_date dt USING (date_key) GROUP BY ALL ORDER BY c.segment, day_type
```

| segment   | day_type   |       revenue |
|:----------|:-----------|--------------:|
| Loyal     | Weekday    | 23,999,272.25 |
| Loyal     | Weekend    | 10,239,004.25 |
| New       | Weekday    | 23,946,974.03 |
| New       | Weekend    | 10,325,574.40 |
| Regular   | Weekday    | 23,807,216.16 |
| Regular   | Weekend    | 10,242,501.96 |
| VIP       | Weekday    | 24,119,962.41 |
| VIP       | Weekend    | 10,282,516.37 |

## Payment health  (23.2 ms)

```sql
SELECT payment_status, payment_method, COUNT(*) AS orders, ROUND(quantile_cont(payment_latency_ms, 0.95)) AS p95_latency_ms FROM fact_orders GROUP BY ALL ORDER BY orders DESC
```

| payment_status   | payment_method   |   orders |   p95_latency_ms |
|:-----------------|:-----------------|---------:|-----------------:|
| APPROVED         | card             |  135,819 |         2,216.00 |
| APPROVED         | paypal           |   45,356 |         2,230.00 |
| APPROVED         | gift_card        |   45,172 |         2,225.00 |
| DECLINED         | card             |   10,398 |         2,223.00 |
| MISSING          | nan              |    5,800 |           nan    |
| DECLINED         | gift_card        |    3,556 |         2,215.00 |
| DECLINED         | paypal           |    3,402 |         2,247.00 |

## Top 5 products by revenue (last 7 days)  (15.8 ms)

```sql
SELECT p.product_id, p.category, SUM(f.revenue) AS revenue FROM fact_orders f JOIN dim_product p USING (product_key) WHERE f.date_key >= (SELECT MAX(date_key) FROM dim_date) - 6 GROUP BY ALL ORDER BY revenue DESC LIMIT 5
```

| product_id   | category    |    revenue |
|:-------------|:------------|-----------:|
| P00002       | Sports      | 276,792.80 |
| P00004       | Kitchen     | 167,379.93 |
| P00005       | Beauty      | 161,393.75 |
| P00006       | Electronics | 150,679.66 |
| P00008       | Fashion     | 127,316.71 |
