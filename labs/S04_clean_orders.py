# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S04 Lab: clean the messy orders file
# MAGIC Fill in every `____`. Expected numbers are in the comments.
# MAGIC Before you start: `orders_messy.csv` is uploaded to `/Volumes/workspace/default/raw`.

# COMMAND ----------

from pyspark.sql.functions import *
path = "/Volumes/workspace/default/raw/orders_messy.csv"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Read with inferSchema

# COMMAND ----------

raw_inf = spark.read.csv(path, header=True, inferSchema=True)
raw_inf.printSchema()   # which columns are string?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Read with an explicit schema

# COMMAND ----------

schema = """order_id INT, customer_id STRING, store_id STRING, order_ts STRING,
  payment_method STRING, order_status STRING, items_count INT,
  order_amount STRING, delivery_fee DOUBLE, discount DOUBLE"""
raw = spark.read.csv(path, header=True, schema=schema)
print(raw.count())   # 5226

# COMMAND ----------

display(raw.filter("order_amount LIKE 'Rs.%' OR order_ts LIKE '%/%'").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Clean (rules 1 to 4)

# COMMAND ----------

pm = upper(trim(col("payment_method")))

clean = (raw.dropDuplicates()                            # rule 1: exact duplicates
  .withColumn("payment_method",                          # rule 2
      when(pm == "UPI", "UPI").when(pm == "CARD", "Card")
      .when(pm.isin("COD", "CASH ON DELIVERY"), "Cash on Delivery")
      .when(pm == "WALLET", "Wallet").otherwise("Unknown"))
  .withColumn("order_amount",                            # rule 3
      regexp_replace("order_amount", r"Rs\.|,|\s", "").cast("decimal(10,2)"))
  .withColumn("order_ts", coalesce(                      # rule 4
      try_to_timestamp("order_ts", lit("yyyy-MM-dd HH:mm:ss")),
      try_to_timestamp("order_ts", lit("dd/MM/yyyy HH:mm")))))

print(clean.count())   # 5000

# COMMAND ----------

display(clean.groupBy("payment_method").count().orderBy(desc("count")))
# UPI 3003, Card 837, Cash on Delivery 642, Wallet 518

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Quality rules, silver and quarantine

# COMMAND ----------

reason = concat_ws(", ",
    when(col("customer_id").isNull(), lit("missing customer_id")),
    when(col("items_count") < 0, lit("negative items_count")),
    when(col("order_ts").isNull(), lit("missing order_ts")),
    when(col("order_amount").isNull(), lit("missing order_amount")))

tagged = (clean.withColumn("order_date", to_date("order_ts"))
               .withColumn("order_month", date_format("order_ts", "yyyy-MM"))
               .withColumn("dq_reason", reason))

silver = tagged.filter(col("dq_reason") == "").drop("dq_reason")
quarantine = tagged.filter(col("dq_reason") != "")
silver.write.mode("overwrite").saveAsTable("workspace.default.orders_silver")
quarantine.write.mode("overwrite").saveAsTable("workspace.default.orders_quarantine")
print(silver.count(), quarantine.count())   # 4497 503

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT dq_reason, COUNT(*) AS n
# MAGIC FROM workspace.default.orders_quarantine
# MAGIC GROUP BY 1 ORDER BY 2 DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count,
# MAGIC        SUM(order_amount) AS total_amount,
# MAGIC        MIN(order_date) AS first_date,
# MAGIC        MAX(order_date) AS last_date
# MAGIC FROM workspace.default.orders_silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done?
# MAGIC Commit with the message `S04: clean messy orders to silver`.

# COMMAND ----------

# Exercise 1: Inferred versus declared
path = "/Volumes/workspace/default/raw/orders_messy.csv"
raw_inf = spark.read.csv(path, header=True, inferSchema=True)
raw_inf.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exercise 1: Inferred versus declared
# MAGIC
# MAGIC **Columns not typed the way I want in silver**
# MAGIC
# MAGIC 1. order_ts: inferred string, should be timestamp. It has two date formats, so Spark kept it as text.
# MAGIC 2. order_amount: inferred string, should be decimal(10,2). Some values have "Rs." or commas, so Spark kept it as text.
# MAGIC 3. delivery_fee: inferred integer, should be decimal(10,2). It has only whole numbers, but it is money.
# MAGIC 4. discount: inferred double, should be decimal(10,2). It has decimal points, but double is not exact for money.
# MAGIC
# MAGIC **DDL schema for a clean file**
# MAGIC
# MAGIC order_id INT, customer_id STRING, store_id STRING, order_ts TIMESTAMP,
# MAGIC payment_method STRING, order_status STRING, items_count INT,
# MAGIC order_amount DECIMAL(10,2), delivery_fee DECIMAL(10,2), discount DECIMAL(10,2)

# COMMAND ----------

# Exercise 2: Measure the dirt (raw file, 5226 rows)
a = raw.filter(col("order_ts").rlike(r"^\d{2}/\d{2}/\d{4}")).count()
b = raw.filter(col("order_amount").startswith("Rs.")).count()
c = raw.filter(col("order_amount").contains(",")).count()
d = raw.filter(col("items_count") < 0).count()

print("(a) dd/MM/yyyy dates:", a)
print("(b) amounts starting with Rs.:", b)
print("(c) amounts with a comma:", c)
print("(d) negative items_count:", d)

# COMMAND ----------

# Exercise 3: keep rows that only miss order_amount
reason3 = concat_ws(", ",
    when(col("customer_id").isNull(), lit("missing customer_id")),
    when(col("items_count") < 0, lit("negative items_count")),
    when(col("order_ts").isNull(), lit("missing order_ts")))

tagged3 = (clean
    .withColumn("amount_missing", col("order_amount").isNull())
    .withColumn("order_amount", coalesce(col("order_amount"), lit(0).cast("decimal(10,2)")))
    .withColumn("order_date", to_date("order_ts"))
    .withColumn("order_month", date_format("order_ts", "yyyy-MM"))
    .withColumn("dq_reason", reason3))

silver3 = tagged3.filter(col("dq_reason") == "").drop("dq_reason")

print("silver rows:", silver3.count())
print("flagged rows:", silver3.filter("amount_missing").count())

# COMMAND ----------

# Exercise 4: two ways to remove duplicates
print("dropDuplicates():", raw.dropDuplicates().count())
print('dropDuplicates(["order_id"]):', raw.dropDuplicates(["order_id"]).count())

# COMMAND ----------

# Exercise 5: write silver in three formats and compare sizes
import builtins

silver_df = spark.table("workspace.default.orders_silver")
base = "/Volumes/workspace/default/raw/out"

silver_df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/silver_csv")
silver_df.coalesce(1).write.mode("overwrite").json(f"{base}/silver_json")
silver_df.coalesce(1).write.mode("overwrite").parquet(f"{base}/silver_parquet")

for name in ["silver_csv", "silver_json", "silver_parquet"]:
    files = dbutils.fs.ls(f"{base}/{name}")
    size = builtins.sum(f.size for f in files if f.name.startswith("part-"))
    print(name, size, "bytes")

print("delta", spark.sql("DESCRIBE DETAIL workspace.default.orders_silver").first()["sizeInBytes"], "bytes")

# COMMAND ----------

import builtins

for name in ["silver_csv", "silver_json", "silver_parquet"]:
    files = dbutils.fs.ls(f"{base}/{name}")
    size = builtins.sum(f.size for f in files if f.name.startswith("part-"))
    print(name, size, "bytes")

print("delta", spark.sql("DESCRIBE DETAIL workspace.default.orders_silver").first()["sizeInBytes"], "bytes")

# COMMAND ----------

dated = (spark.table("workspace.default.orders_silver")
    .withColumn("order_hour", hour("order_ts"))                  # hour, 0 to 23
    .withColumn("day_name", date_format("order_ts", "EEEE")))    # Monday, Tuesday...

display(dated.groupBy("order_hour").count().orderBy(desc("count")))

weekend = dated.filter(col("day_name").isin("Saturday", "Sunday")).count()
print("weekend orders:", weekend)

# COMMAND ----------

# Exercise 4: two ways to remove duplicates
print("all columns:", raw.dropDuplicates().count())
print("order_id only:", raw.dropDuplicates(["order_id"]).count())

# COMMAND ----------

from pyspark.sql.functions import col

s = spark.table("workspace.default.orders_silver")

print("rows:", s.count())
print("duplicate order_ids:", s.count() - s.select("order_id").distinct().count())
print("missing values:", s.filter("customer_id IS NULL OR order_ts IS NULL OR order_amount IS NULL").count())
print("negative items:", s.filter(col("items_count") < 0).count())
s.select("payment_method").distinct().show()
s.printSchema()
