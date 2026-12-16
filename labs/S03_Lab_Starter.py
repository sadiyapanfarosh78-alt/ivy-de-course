# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S03 Lab: how Spark works
# MAGIC Fill in every `____`. Run cells one by one with Shift + Enter and watch for the **See performance** link under each cell.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import spark_partition_id
RAW = "/Volumes/workspace/default/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A. Lazy evaluation
# MAGIC This cell only builds a plan. Note how long it takes.

# COMMAND ----------

orders = spark.read.csv(f"{RAW}/orders.csv", header=True, inferSchema=True)
stores = spark.read.csv(f"{RAW}/stores.csv", header=True, inferSchema=True)
delivered = orders.filter("order_status = 'DELIVERED'")
by_city = (delivered.join(stores, "store_id")
             .groupBy("city").agg(F.sum("order_amount").alias("revenue")))

# COMMAND ----------

# The action: expected 7
by_city.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Read the plan (bottom up). Find: Exchange, the join type, the Filter.

# COMMAND ----------

by_city.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Run it, then click See performance > the statement > See query profile

# COMMAND ----------

display(by_city)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Partitions

# COMMAND ----------

display(orders.groupBy(spark_partition_id().alias("partition")).count())

# COMMAND ----------

by4 = orders.repartition(4)
display(by4.groupBy(spark_partition_id().alias("partition")).count())

# COMMAND ----------

by_store = orders.repartition(4, "store_id")
display(by_store.groupBy(spark_partition_id().alias("partition")).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Your explanation
# MAGIC Replace this text with 5 to 8 sentences explaining the `display(by_city)` job stage by stage: action, stage 1, shuffle, stage 2, rows crossing the shuffle.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. My explanation
# MAGIC 1. `display(by_city)` is the action that makes Spark run the plan.
# MAGIC 2. In stage 1, Spark reads the orders and keeps only DELIVERED ones.
# MAGIC 3. It joins them to the small stores table on store_id, using a broadcast join.
# MAGIC 4. It then adds up order_amount by city within each partition.
# MAGIC 5. A shuffle moves these partial totals so rows for the same city end up together.
# MAGIC 6. In stage 2, Spark combines them into the final revenue for each city.
# MAGIC 7. Only partial totals cross the shuffle, not every order, and the result has 7 rows.
