# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S06 Lab: Spark SQL and semi-structured data
# MAGIC Upload `order_events_nested.json` to the `raw` volume first. `order_items_bronze` and `products_bronze` from S2 must exist in `workspace.default`.

# COMMAND ----------

from pyspark.sql import functions as F

path = "/Volumes/workspace/default/raw/order_events_nested.json"
ev = spark.read.json(path)
print(ev.count())   # 2000
ev.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Header table (expected 2,000 rows; 1,891 DELIVERED, 109 CANCELLED)

# COMMAND ----------

header = ev.select("order_id", F.to_timestamp("order_ts").alias("order_ts"), "store_id",
    F.col("customer.customer_id").alias("customer_id"), F.col("customer.city").alias("city"),
    F.col("customer.tier").alias("tier"), F.col("payment.method").alias("payment_method"),
    F.col("payment.amount").alias("amount"), F.col("payment.discount").alias("discount"),
    F.col("payment.delivery_fee").alias("delivery_fee"), "status", F.size("items").alias("item_count"))
display(header)
display(header.groupBy("status").count())
header.write.mode("overwrite").saveAsTable("workspace.default.order_events_header")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Lines table (expected 7,818 rows, 12,543 units, 998556.65)

# COMMAND ----------

lines = (ev.select("order_id", F.posexplode("items").alias("pos", "item"))
    .select("order_id", (F.col("pos") + 1).alias("line_no"), "item.product_id", "item.qty", "item.unit_price")
    .withColumn("line_value", F.round(F.col("qty") * F.col("unit_price"), 2)))
print(lines.count())
display(lines.agg(F.sum("qty"), F.round(F.sum("line_value"), 2)))
lines.write.mode("overwrite").saveAsTable("workspace.default.order_events_lines")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Reconcile (expected 7818 7818 0 0, then 0)

# COMMAND ----------

oi = (spark.table("workspace.default.order_items_bronze")
        .join(ev.select("order_id"), "order_id", "left_semi"))
a = lines.select("order_id", "line_no", "product_id", "qty")
b = oi.select("order_id", "line_no", "product_id", F.col("quantity").alias("qty"))
print(a.count(), b.count(), a.exceptAll(b).count(), b.exceptAll(a).count())

per_order = lines.groupBy("order_id").agg(F.round(F.sum("line_value"), 2).alias("line_total"))
diff = header.join(per_order, "order_id").filter(F.abs(F.col("amount") - F.col("line_total")) > 0.001)
print(diff.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part F. Spark SQL

# COMMAND ----------

ev.createOrReplaceTempView("order_events")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer.city AS city, count(*) AS orders, round(sum(payment.amount), 2) AS revenue
# MAGIC FROM order_events
# MAGIC WHERE status = 'DELIVERED'
# MAGIC GROUP BY customer.city
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

lines_sql = spark.sql("""
  SELECT order_id, pos + 1 AS line_no, item.product_id, item.qty, item.unit_price,
         round(item.qty * item.unit_price, 2) AS line_value
  FROM order_events
  LATERAL VIEW posexplode(items) t AS pos, item""")
print(lines_sql.count(), lines_sql.exceptAll(lines).count(), lines.exceptAll(lines_sql).count())   # 7818 0 0

# COMMAND ----------

a = spark.sql("SELECT customer.city AS city, count(*) AS orders FROM order_events "
              "WHERE status = 'DELIVERED' GROUP BY customer.city")
b = (ev.filter("status = 'DELIVERED'")
       .groupBy(F.col("customer.city").alias("city")).agg(F.count("*").alias("orders")))
a.explain(); b.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part G. VARIANT

# COMMAND ----------

path = "/Volumes/workspace/default/raw/order_events_nested.json"
raw = spark.read.text(path)
raw.selectExpr("parse_json(value) AS v").createOrReplaceTempView("order_events_v")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT v:order_id::BIGINT AS order_id,
# MAGIC        v:customer.city::STRING AS city,
# MAGIC        v:items[0].product_id::STRING AS first_product,
# MAGIC        v:payment.amount::DECIMAL(10,2) AS amount
# MAGIC FROM order_events_v LIMIT 3

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT schema_of_variant_agg(v) FROM order_events_v

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT v:payment.method::STRING AS payment_method, count(*) AS orders
# MAGIC FROM order_events_v
# MAGIC GROUP BY 1
# MAGIC ORDER BY orders DESC
