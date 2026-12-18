# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S05 Lab: joins, aggregations and windows
# MAGIC Tables from S1 and S2 must exist in `workspace.default`. Upload `delivery_events.jsonl` to the `raw` volume first.

# COMMAND ----------

from pyspark.sql import functions as F, Window

orders = spark.table("workspace.default.orders_bronze")
customers = spark.table("workspace.default.customers_bronze")
stores = spark.table("workspace.default.stores_bronze")
products = spark.table("workspace.default.products_bronze")
items = spark.table("workspace.default.order_items_bronze")
delivered = orders.filter("order_status = 'DELIVERED'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Joins (expected 12849, 2950, 50, 12899)

# COMMAND ----------

print(orders.join(customers, "customer_id", "inner").count())
print(customers.join(orders, "customer_id", "left_semi").count())
print(customers.join(orders, "customer_id", "left_anti").count())
print(customers.join(orders, "customer_id", "left").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Broadcast join

# COMMAND ----------

os = orders.join(F.broadcast(stores.select("store_id", "city")), "store_id")
os.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Aggregate, pivot, unpivot, union

# COMMAND ----------

by_city = (delivered.join(stores.select("store_id", "city"), "store_id")
  .groupBy("city")
  .agg(F.count("*").alias("orders"), F.round(F.sum("order_amount"), 2).alias("revenue"),
       F.round(F.avg("order_amount"), 2).alias("aov"))
  .orderBy(F.desc("revenue")))
display(by_city)

# COMMAND ----------

by_pay = (orders.join(stores.select("store_id", "city"), "store_id")
  .groupBy("city")
  .pivot("payment_method", ["UPI", "Card", "Cash on Delivery", "Wallet"])
  .count().orderBy("city"))
display(by_pay)

long = by_pay.unpivot("city", ["UPI", "Card", "Cash on Delivery", "Wallet"], "payment_method", "orders")
print(long.count())   # 28

# COMMAND ----------

day1 = orders.filter("order_ts < '2026-10-02'").select("order_id", "customer_id", "order_amount")
day2 = orders.filter("order_ts >= '2026-10-02' AND order_ts < '2026-10-03'").select("order_amount", "order_id", "customer_id")
both = day1.unionByName(day2)
print(day1.count(), day2.count(), both.count())   # 429 422 851

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Windows

# COMMAND ----------

store_rev = (delivered.join(stores, "store_id").groupBy("city", "store_id", "area")
  .agg(F.round(F.sum("order_amount"), 2).alias("revenue")))
w = Window.partitionBy("city").orderBy(F.desc("revenue"))
display(store_rev.withColumn("rnk", F.rank().over(w)).filter("rnk = 1").orderBy("city"))

# COMMAND ----------

daily = (delivered.join(stores.select("store_id", "city"), "store_id")
  .withColumn("order_date", F.to_date("order_ts"))
  .groupBy("city", "order_date").agg(F.round(F.sum("order_amount"), 2).alias("revenue")))
wd = Window.partitionBy("city").orderBy("order_date")
daily = (daily.withColumn("prev", F.lag("revenue").over(wd))
              .withColumn("change", F.round(F.col("revenue") - F.col("prev"), 2))
              .withColumn("mtd", F.round(F.sum("revenue").over(wd.rowsBetween(Window.unboundedPreceding, 0)), 2)))
display(daily.filter("city = 'Bengaluru'").orderBy("order_date"))

# COMMAND ----------

events = spark.read.json("/Volumes/workspace/default/raw/delivery_events.jsonl")
events.printSchema()
display(events.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part F. Latest status per order

# COMMAND ----------

events = spark.read.json("/Volumes/workspace/default/raw/delivery_events.jsonl")
we = Window.partitionBy("order_id").orderBy(F.desc("event_ts"))
latest = events.withColumn("rn", F.row_number().over(we)).filter("rn = 1").drop("rn")
print(events.count(), latest.count())
display(latest.groupBy("status").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part G. customer_metrics

# COMMAND ----------

m = (delivered.groupBy("customer_id").agg(
    F.count("*").alias("delivered_orders"),
    F.round(F.sum("order_amount"), 2).alias("revenue"),
    F.to_date(F.min("order_ts")).alias("first_order_date"),
    F.to_date(F.max("order_ts")).alias("last_order_date")))

cm = (customers.select("customer_id", "full_name", "city", "loyalty_tier")
      .join(m, "customer_id", "left")
      .fillna({"delivered_orders": 0, "revenue": 0.0})
      .withColumn("avg_order_value", F.when(F.col("delivered_orders") > 0,
                  F.round(F.col("revenue") / F.col("delivered_orders"), 2)))
      .withColumn("days_since_last_order", F.datediff(F.lit("2026-10-31").cast("date"), "last_order_date")))
w_city = Window.partitionBy("city").orderBy(F.desc("revenue"), "customer_id")
cm = cm.withColumn("city_rank", F.row_number().over(w_city))
cm.write.mode("overwrite").saveAsTable("workspace.default.customer_metrics")
print(cm.count())   # 3000

# COMMAND ----------

display(spark.table("workspace.default.customer_metrics").orderBy(F.desc("revenue")).limit(1))
