# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Module 2 test (S3 to S7)
# MAGIC 30 minutes, 50 marks, pass mark 60%.
# MAGIC
# MAGIC Allowed: your own notebooks and the Databricks docs. Not allowed: AI assistants, messaging, sharing code.
# MAGIC
# MAGIC Submit by committing this notebook: `S07: Module 2 test`. Run every cell before you commit.

# COMMAND ----------

from pyspark.sql import functions as F, Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A. 15 questions, 2 marks each
# MAGIC
# MAGIC **Q1.** (S3) Which of these is an action?
# MAGIC - (a) filter
# MAGIC - (b) select
# MAGIC - (c) count
# MAGIC - (d) withColumn
# MAGIC
# MAGIC **Q2.** (S3) Which operation causes a shuffle?
# MAGIC - (a) filter
# MAGIC - (b) withColumn
# MAGIC - (c) groupBy(...).count()
# MAGIC - (d) select
# MAGIC
# MAGIC **Q3.** (S3) What does lazy evaluation mean in Spark?
# MAGIC - (a) Spark runs each line as soon as you write it
# MAGIC - (b) Spark builds a plan and runs it only when an action is called
# MAGIC - (c) Spark skips rows it does not need
# MAGIC - (d) Spark caches every DataFrame
# MAGIC
# MAGIC **Q4.** (S3) On Databricks Free Edition (serverless), where do you see how a query ran?
# MAGIC - (a) Spark UI
# MAGIC - (b) Query profile
# MAGIC - (c) Ganglia
# MAGIC - (d) Driver logs
# MAGIC
# MAGIC **Q5.** (S4) orders_messy.csv has order_amount values like 'Rs. 640.45'. With inferSchema, the column type is:
# MAGIC - (a) double
# MAGIC - (b) decimal
# MAGIC - (c) string
# MAGIC - (d) integer
# MAGIC
# MAGIC **Q6.** (S4) With ANSI mode on, CAST('abc' AS INT) does what?
# MAGIC - (a) Returns null
# MAGIC - (b) Raises an error
# MAGIC - (c) Returns 0
# MAGIC - (d) Returns -1
# MAGIC
# MAGIC **Q7.** (S4) dropDuplicates(['order_id']) keeps which row for each order_id?
# MAGIC - (a) The latest by order_ts
# MAGIC - (b) The first in the file
# MAGIC - (c) One row, and you cannot control which
# MAGIC - (d) All of them
# MAGIC
# MAGIC **Q8.** (S5) Which join returns customers who never placed an order?
# MAGIC - (a) inner
# MAGIC - (b) left_semi
# MAGIC - (c) left_anti
# MAGIC - (d) full
# MAGIC
# MAGIC **Q9.** (S5) Values 10, 9, 9, 8 ranked descending with dense_rank give:
# MAGIC - (a) 1, 2, 3, 4
# MAGIC - (b) 1, 2, 2, 3
# MAGIC - (c) 1, 2, 2, 4
# MAGIC - (d) 1, 1, 2, 3
# MAGIC
# MAGIC **Q10.** (S5) When is a broadcast join a good idea?
# MAGIC - (a) Both tables are large
# MAGIC - (b) One table is small enough to copy to every executor
# MAGIC - (c) Keys have nulls
# MAGIC - (d) For a full outer join
# MAGIC
# MAGIC **Q11.** (S6) How long does a view created with createOrReplaceTempView last?
# MAGIC - (a) Until the cluster is deleted
# MAGIC - (b) For the current Spark session
# MAGIC - (c) Forever, in Unity Catalog
# MAGIC - (d) One query
# MAGIC
# MAGIC **Q12.** (S6) explode() on an array column holding 3 elements turns that row into:
# MAGIC - (a) 1 row
# MAGIC - (b) 3 rows
# MAGIC - (c) 3 columns
# MAGIC - (d) An error
# MAGIC
# MAGIC **Q13.** (S6) How do you select the amount field inside the payment struct?
# MAGIC - (a) F.col("payment[amount]")
# MAGIC - (b) F.col("payment.amount")
# MAGIC - (c) F.col("payment_amount")
# MAGIC - (d) F.explode("payment")
# MAGIC
# MAGIC **Q14.** (S7) Why is a Python UDF usually slower than a built-in function?
# MAGIC - (a) Python is not allowed on serverless
# MAGIC - (b) Rows are serialised to a Python worker and the optimiser cannot see inside
# MAGIC - (c) UDFs always run on the driver
# MAGIC - (d) UDFs disable partitions
# MAGIC
# MAGIC **Q15.** (S7) Which read mode stops the read at the first malformed record?
# MAGIC - (a) PERMISSIVE
# MAGIC - (b) DROPMALFORMED
# MAGIC - (c) FAILFAST
# MAGIC - (d) RESCUE

# COMMAND ----------

# Write a, b, c or d for each question
answers = {1: "C", 2: "C", 3: "b", 4: "b", 5: "c", 6: "b", 7: "c", 8: "c", 9: "b", 10: "b", 11: "b", 12: "b", 13: "b", 14: "b", 15: "c"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Task 1 (10 marks)
# MAGIC Using `orders_bronze` and `stores_bronze`, list the top 2 stores in each city by delivered revenue (sum of order_amount where order_status is DELIVERED). Show city, store_id, area, revenue rounded to 2 decimals, and the rank. Use a window function.

# COMMAND ----------

# Task 1
from pyspark.sql import functions as f
from pyspark.sql.window import Window

orders=spark.table("orders_bronze")
stores=spark.table("stores_bronze")

# COMMAND ----------

order_filter=orders.filter(f.col("order_status")=="Delivered")

# COMMAND ----------

join_table=order_filter.join(stores,'store_id','inner')
revenu_result=join_table.groupBy("city","store_id","area").agg(f.sum("order_amount").alias("revenue"))

window_spec=Window.partitionBy("city").orderBy(f.col("revenue").desc())

ranked_df=revenu_result.withColumn("rank",f.dense_rank().over(window_spec))


result=ranked_df.filter(f.col("rank")<=2).select("city","store_id","area",f.round("revenue",2).alias("revenue"),"rank")


display(result)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Task 2 (10 marks)
# MAGIC Read `order_events_nested.json` from the raw volume. Explode the items, join to `products_bronze`, and show the total quantity sold per category, highest first. Then show the top 3 products by quantity.

# COMMAND ----------

# Task 2

from pyspark.sql import functions as f
from pyspark.sql.window import Window


# COMMAND ----------

df=spark.read.json(path=valume/workspace/defaoult/raw/"order_events_nested.json")

exploaded_df=df.selected(f.explode("items").alias("items"))

items_df=exploaded_df.select(f.col("item.product_id").alias("product+id"),
                             f.col("item.quantity").alias("qantity"))

 product=spark.table("products_bronze")

 joined_df=items_df.join(products,"product_id","inner")

category_sales=joined_df.groupBy("category").agg(f.sum("quantity").alias("total_quantity"))



