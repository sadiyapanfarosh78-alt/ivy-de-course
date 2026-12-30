# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S08 Lab: Delta Lake in practice
# MAGIC Needs `orders_bronze` (S1), `customers_bronze` and `customers_changes.csv` in the raw volume (S2). Run cells in order. Counts are exact; version numbers may differ, so the notebook saves them in variables.

# COMMAND ----------

from pyspark.sql import functions as F

T = "workspace.default.orders_silver_full"
COLS = ["order_id", "customer_id", "store_id", "order_ts", "payment_method",
        "order_status", "items_count", "order_amount", "delivery_fee", "discount"]
o = spark.table("workspace.default.orders_bronze").select(*COLS)

def latest_version(table):
    """Newest version number in the table's history."""
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A. Create orders_silver_full (expect 12849)

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {T} AS
SELECT order_id, customer_id, store_id, order_ts, payment_method, order_status,
       items_count, order_amount, delivery_fee, discount
FROM workspace.default.orders_bronze""")
v_a = latest_version(T)
print(v_a, spark.table(T).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Late batch (249 rows), MERGE twice

# COMMAND ----------

# 199 delivered orders that were cancelled later
corrections = (o.filter("order_status = 'DELIVERED' AND order_id % 60 = 0")
                .withColumn("order_status", F.lit("CANCELLED")))
# 50 orders from 31 Oct that missed the first load (IDs 132800 to 132849)
late_orders = (o.filter("order_id > 112799")
                .withColumn("order_id", F.col("order_id") + 20000)
                .withColumn("order_ts", F.expr("order_ts + INTERVAL 1 DAY")))
late_batch = corrections.unionByName(late_orders)
late_batch.createOrReplaceTempView("late_batch")
print(late_batch.count())     # 249

# COMMAND ----------

MERGE_LATE = """MERGE INTO workspace.default.orders_silver_full AS t
USING late_batch AS s
ON t.order_id = s.order_id
WHEN MATCHED AND t.order_status <> s.order_status THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *"""
display(spark.sql(MERGE_LATE))     # expect 249, 199, 0, 50
print(spark.table(T).count())      # 12899

# COMMAND ----------

display(spark.sql(MERGE_LATE))     # run again: expect all 0
print(spark.table(T).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Bad load and RESTORE

# COMMAND ----------

v_good = latest_version(T)
spark.sql(f"INSERT INTO {T} SELECT * FROM workspace.default.orders_bronze")   # the mistake
display(spark.sql(f"SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS ids FROM {T}"))   # 25748, 12899

# COMMAND ----------

print(spark.sql(f"SELECT COUNT(*) FROM {T} VERSION AS OF {v_good}").first()[0])   # 12899
display(spark.sql(f"RESTORE TABLE {T} TO VERSION AS OF {v_good}"))
print(spark.table(T).count())   # 12899
display(spark.sql(f"DESCRIBE HISTORY {T}").select("version", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Change Data Feed, OPTIMIZE, VACUUM

# COMMAND ----------

spark.sql(f"ALTER TABLE {T} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

# COMMAND ----------

# U: 21 more cancellations
cancels = (o.filter("order_status = 'DELIVERED' AND order_id % 600 = 1")
             .withColumn("order_status", F.lit("CANCELLED"))
             .withColumn("op", F.lit("U")))
# D: 5 test orders from yesterday's late batch (132845 to 132849)
tests = (o.filter("order_id BETWEEN 112845 AND 112849")
           .withColumn("order_id", F.col("order_id") + 20000)
           .withColumn("op", F.lit("D")))
# I: 10 new orders (132790 to 132799)
more = (o.filter("order_id BETWEEN 112790 AND 112799")
          .withColumn("order_id", F.col("order_id") + 20000)
          .withColumn("order_ts", F.expr("order_ts + INTERVAL 1 DAY"))
          .withColumn("op", F.lit("I")))
batch_1nov = cancels.unionByName(tests).unionByName(more)
batch_1nov.createOrReplaceTempView("batch_1nov")
print(batch_1nov.groupBy("op").count().collect())

# COMMAND ----------

MERGE_1NOV = """MERGE INTO workspace.default.orders_silver_full AS t
USING batch_1nov AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED AND s.op = 'U' AND t.order_status <> s.order_status
  THEN UPDATE SET t.order_status = s.order_status
WHEN NOT MATCHED AND s.op = 'I' THEN INSERT
  (order_id, customer_id, store_id, order_ts, payment_method, order_status,
   items_count, order_amount, delivery_fee, discount)
  VALUES (s.order_id, s.customer_id, s.store_id, s.order_ts, s.payment_method, s.order_status,
          s.items_count, s.order_amount, s.delivery_fee, s.discount)"""
display(spark.sql(MERGE_1NOV))     # expect 36, 21, 5, 10
v_m = latest_version(T)
print(spark.table(T).count())      # 12904

# COMMAND ----------

display(spark.sql(f"""SELECT _change_type, COUNT(*) AS n
  FROM table_changes('{T}', {v_m}, {v_m}) GROUP BY 1"""))   # 21, 21, 10, 5

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles", "sizeInBytes"))
display(spark.sql(f"OPTIMIZE {T}"))
display(spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles", "sizeInBytes"))
display(spark.sql(f"VACUUM {T} DRY RUN"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. SCD Type 2 for dim_customer
# MAGIC Reset to the S2 state first.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.dim_customer (
# MAGIC   customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   customer_id STRING, full_name STRING, city STRING, loyalty_tier STRING,
# MAGIC   signup_date DATE, valid_from DATE, valid_to DATE, is_current BOOLEAN);
# MAGIC
# MAGIC INSERT INTO workspace.default.dim_customer
# MAGIC   (customer_id, full_name, city, loyalty_tier, signup_date, valid_from, valid_to, is_current)
# MAGIC SELECT customer_id, full_name, city, loyalty_tier, CAST(signup_date AS DATE),
# MAGIC        CAST(signup_date AS DATE), CAST(NULL AS DATE), TRUE
# MAGIC FROM workspace.default.customers_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.customers_changes_bronze AS
# MAGIC SELECT * FROM read_files('/Volumes/workspace/default/raw/customers_changes.csv',
# MAGIC                          format => 'csv', header => true);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS n FROM workspace.default.customers_changes_bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC Complete the MERGE: the ON condition and the two actions. Expect 360 affected, 180 updated, 180 inserted.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.default.dim_customer AS t
# MAGIC USING (
# MAGIC   SELECT c.customer_id AS merge_key, c.customer_id, c.full_name, c.city,
# MAGIC          c.loyalty_tier, CAST(c.signup_date AS DATE) AS signup_date,
# MAGIC          CAST(c.change_date AS DATE) AS change_date
# MAGIC   FROM workspace.default.customers_changes_bronze c
# MAGIC   UNION ALL
# MAGIC   SELECT NULL AS merge_key, c.customer_id, c.full_name, c.city,
# MAGIC          c.loyalty_tier, CAST(c.signup_date AS DATE),
# MAGIC          CAST(c.change_date AS DATE)
# MAGIC   FROM workspace.default.customers_changes_bronze c
# MAGIC   JOIN workspace.default.dim_customer d
# MAGIC     ON c.customer_id = d.customer_id AND d.is_current
# MAGIC   WHERE c.city <> d.city OR c.loyalty_tier <> d.loyalty_tier
# MAGIC ) AS s
# MAGIC ON t.customer_id = s.merge_key AND t.is_current
# MAGIC WHEN MATCHED AND (t.city <> s.city OR t.loyalty_tier <> s.loyalty_tier) THEN
# MAGIC   UPDATE SET t.is_current = false, t.valid_to = date_sub(s.change_date, 1)
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (customer_id, full_name, city, loyalty_tier, signup_date,
# MAGIC           valid_from, valid_to, is_current)
# MAGIC   VALUES (s.customer_id, s.full_name, s.city, s.loyalty_tier, s.signup_date,
# MAGIC           s.change_date, NULL, true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS n, COUNT_IF(is_current) AS current_rows FROM workspace.default.dim_customer;   -- 3180, 3000
# MAGIC SELECT customer_id, loyalty_tier, valid_from, valid_to, is_current
# MAGIC FROM workspace.default.dim_customer WHERE customer_id = 'C01980' ORDER BY valid_from;
