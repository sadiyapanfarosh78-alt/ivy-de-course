# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S07 Lab: functions, UDFs and bad records
# MAGIC Needs `orders_bronze` and `products_bronze` (S1, S2), `delivery_events.jsonl` (S5) and `order_events_nested.json` (S6) in the raw volume.

# COMMAND ----------

from pyspark.sql import functions as F
import time

VOL = "/Volumes/workspace/default/raw"
orders = spark.table("workspace.default.orders_bronze")
products = spark.table("workspace.default.products_bronze")
SCHEMA = "order_id BIGINT, customer_id STRING, store_id STRING, order_ts TIMESTAMP, payment_method STRING, order_amount DOUBLE"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A. Built-in functions (expected: Evening 4626, Morning 4206, Afternoon 2659, Night 1358)

# COMMAND ----------

size = (F.when(F.col("order_amount") < 200, "Small")
         .when(F.col("order_amount") < 600, "Medium")
         .otherwise("Large"))
slot = (F.when(F.hour("order_ts") < 6, "Night").when(F.hour("order_ts") < 12, "Morning")
         .when(F.hour("order_ts") < 17, "Afternoon").when(F.hour("order_ts") < 22, "Evening")
         .otherwise("Night"))
o2 = (orders.withColumn("size", size).withColumn("slot", slot)
            .withColumn("weekday", F.date_format("order_ts", "EEEE")))
display(o2.groupBy("slot").count().orderBy(F.desc("count")))
display(o2.groupBy("size").count())
display(o2.groupBy("weekday").count().orderBy(F.desc("count")))

# COMMAND ----------

events = spark.read.json(f"{VOL}/delivery_events.jsonl")
ev = events.withColumn("rider", F.coalesce("rider_id", F.lit("UNASSIGNED")))
print(events.filter("rider_id IS NULL").count(), ev.filter("rider = 'UNASSIGNED'").count())   # 25698 25698

# COMMAND ----------

p2 = (products.withColumn("pack_qty", F.regexp_extract("pack_size", r"^(\d+)", 1).cast("int"))
              .withColumn("pack_unit", F.regexp_extract("pack_size", r"([a-z]+)$", 1)))
display(p2.groupBy("pack_unit").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Higher-order functions (expected: 2000 2000 881)

# COMMAND ----------

nested = spark.read.json(f"{VOL}/order_events_nested.json")
h = (nested
  .withColumn("line_vals", F.transform("items", lambda x: x["qty"] * x["unit_price"]))
  .withColumn("items_total", F.round(F.aggregate("line_vals", F.lit(0.0), lambda a, v: a + v), 2))
  .withColumn("bulk_items", F.filter("items", lambda x: x["qty"] >= 3))
  .withColumn("has_bulk", F.exists("items", lambda x: x["qty"] >= 3)))
display(h.select("order_id", F.size("items").alias("n_items"), "items_total", "payment.amount", "has_bulk").limit(2))
print(h.count(), h.filter(F.col("items_total") == F.col("payment.amount")).count(), h.filter("has_bulk").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. A slow Python UDF and its rewrite

# COMMAND ----------

@F.udf(returnType="string")
def py_slot(ts):
    if ts is None:
        return None
    h = ts.hour
    # finish the rules: Night before 6, Morning before 12, Afternoon before 17, Evening before 22, else Night
    if h < 6:
        return "Night"
    if h < 12:
        return "Morning"
    if h < 17:
        return "Afternoon"
    if h < 22:
        return "Evening"
    return "Night"

# COMMAND ----------

big = orders.crossJoin(spark.range(40).withColumnRenamed("id", "copy"))
print(big.count())   # 513960
big.withColumn("slot", py_slot("order_ts")).groupBy("slot").count().explain()
big.withColumn("slot", slot).groupBy("slot").count().explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Timing. Compare your own two numbers; they vary from run to run.

# COMMAND ----------

def timed(df, runs=2):
    for _ in range(runs):
        t0 = time.time()
        rows = df.groupBy("slot").count().collect()
    return round(time.time() - t0, 2), sorted(rows)

print("Python UDF:", timed(big.withColumn("slot", py_slot("order_ts"))))
print("Built-in  :", timed(big.withColumn("slot", slot)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Bad records. Read the two files below first: which lines are bad?

# COMMAND ----------

BAD_JSON = """{"order_id": 900001, "customer_id": "C00011", "store_id": "ST001", "order_ts": "2026-11-01 09:15:00", "payment_method": "UPI", "order_amount": 412.5}
{"order_id": 900002, "customer_id": "C00012", "store_id": "ST002", "order_ts": "2026-11-01 09:20:00", "payment_method": "Card", "order_amount": 230.0}
{"order_id": 900003, "customer_id": "C00013", "store_id": "ST003", "order_ts": "2026-11-01 09:31:00", "payment_method": "UPI", "order_amount": "four hundred"}
{"order_id": 900004, "customer_id": "C00014", "store_id": "ST004", "order_ts": "2026-11-01 09:40:00", "payment_method": "Wallet", "order_amount": 189.0, "coupon_code": "FRESH50"}
{"order_id": 900005, "customer_id": "C00015", "store_id": "ST005", "order_ts": "2026-11-01 09:52:00", "payment_method": "UPI", "order_amount": 655.0
{"order_id": 900006, "customer_id": "C00016", "store_id": "ST006", "order_ts": "2026-11-01 10:05:00", "payment_method": "Card", "order_amount": 98.0}
{"order_id": 900007, "customer_id": "C00017", "store_id":
{"order_id": 900008, "customer_id": "C00018", "store_id": "ST008", "order_ts": "2026-11-01 10:22:00", "payment_method": "UPI", "order_amount": 720.0}"""

BAD_CSV = """order_id,customer_id,store_id,order_ts,payment_method,order_amount
910001,C00021,ST001,2026-11-02 08:10:00,UPI,350.0
910002,C00022,ST002,2026-11-02 08:25:00,Card,abc
910003,C00023,ST003,2026-11-02 08:40:00,UPI
910004,C00024,ST004,2026-11-02 08:55:00,Wallet,120.0,EXTRA
910005,C00025,ST005,2026-11-02 09:05:00,UPI,410.0
910006,C00026,ST006,2026-11-02 09:20:00,Cash on Delivery,275.5"""

# COMMAND ----------

dbutils.fs.mkdirs(f"{VOL}/bad")
dbutils.fs.put(f"{VOL}/bad/orders_bad.json", BAD_JSON, True)
dbutils.fs.put(f"{VOL}/bad/orders_bad.csv", BAD_CSV, True)

# COMMAND ----------

path = f"{VOL}/bad/orders_bad.json"
raw = spark.read.schema(SCHEMA + ", _corrupt_record STRING").option("mode", "PERMISSIVE").json(path)
display(raw.select("order_id", "order_amount", "_corrupt_record"))
drop = spark.read.schema(SCHEMA).option("mode", "DROPMALFORMED").json(path)
print(len(raw.collect()), len(drop.collect()))   # 8 5

# COMMAND ----------

try:
    spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(path).collect()
except Exception as e:
    msg = str(e)
    print(msg[msg.find("MALFORMED"):][:200] if "MALFORMED" in msg else msg[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part F. Rescued data and quarantine (expected 2 rescued, 2 corrupt; tables 3 and 5 rows)

# COMMAND ----------

rescued = (spark.read.schema(SCHEMA + ", _corrupt_record STRING")
              .option("rescuedDataColumn", "_rescued_data").json(path))
display(rescued.select("order_id", "order_amount", "_rescued_data", "_corrupt_record"))

# COMMAND ----------

raw.filter("_corrupt_record IS NOT NULL").write.mode("overwrite").saveAsTable("workspace.default.orders_bad_records")
raw.filter("_corrupt_record IS NULL").drop("_corrupt_record") \
   .write.mode("overwrite").saveAsTable("workspace.default.orders_landing_test")
print(spark.table("workspace.default.orders_bad_records").count(),
      spark.table("workspace.default.orders_landing_test").count())   # 3 5
