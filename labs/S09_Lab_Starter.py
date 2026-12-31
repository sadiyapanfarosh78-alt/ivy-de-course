# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S09 Lab: Unity Catalog and governance
# MAGIC Needs `orders_bronze` (S1), `customers_bronze` and `stores_bronze` (S2), and `stores.csv` in the raw volume. Run cells in order.
# MAGIC
# MAGIC If you cannot create a catalog, use Edit > Find and replace to change `ivyfresh` to `workspace` in this notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A. Explore

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema(), current_user();

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM workspace.default.orders_bronze;   -- 12849

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT COUNT(*) FROM workspace.default.customers_bronze) AS customers,
# MAGIC        (SELECT COUNT(*) FROM workspace.default.stores_bronze)    AS stores;

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/default/raw/';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Catalog, schemas, tables, volume

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ivyfresh COMMENT 'IvyFresh training lakehouse';
# MAGIC CREATE SCHEMA IF NOT EXISTS ivyfresh.bronze COMMENT 'Raw data as received';
# MAGIC CREATE SCHEMA IF NOT EXISTS ivyfresh.silver COMMENT 'Cleaned and typed';
# MAGIC CREATE SCHEMA IF NOT EXISTS ivyfresh.gold COMMENT 'Business-ready tables';
# MAGIC SHOW SCHEMAS IN ivyfresh;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ivyfresh.bronze.orders    AS SELECT * FROM workspace.default.orders_bronze;
# MAGIC CREATE OR REPLACE TABLE ivyfresh.bronze.customers AS SELECT * FROM workspace.default.customers_bronze;
# MAGIC CREATE OR REPLACE TABLE ivyfresh.bronze.stores    AS SELECT * FROM workspace.default.stores_bronze;
# MAGIC SELECT (SELECT COUNT(*) FROM ivyfresh.bronze.orders), (SELECT COUNT(*) FROM ivyfresh.bronze.customers), (SELECT COUNT(*) FROM ivyfresh.bronze.stores);   -- 12849, 3000, 26

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ivyfresh.silver.customers AS
# MAGIC SELECT customer_id, full_name, email, phone, city,
# MAGIC        CAST(signup_date AS DATE) AS signup_date, loyalty_tier
# MAGIC FROM ivyfresh.bronze.customers;                                   -- 3000
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ivyfresh.silver.stores AS
# MAGIC SELECT store_id, city, area, CAST(opened_date AS DATE) AS opened_date
# MAGIC FROM ivyfresh.bronze.stores;                                      -- 26
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ivyfresh.silver.orders AS
# MAGIC SELECT order_id, customer_id, store_id,
# MAGIC        CAST(order_ts AS TIMESTAMP)   AS order_ts,
# MAGIC        to_date(order_ts)             AS order_date,
# MAGIC        payment_method, order_status,
# MAGIC        CAST(order_amount AS DECIMAL(10,2)) AS order_amount
# MAGIC FROM ivyfresh.bronze.orders;                                      -- 12849

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT COUNT(*) FROM ivyfresh.silver.customers) AS customers,
# MAGIC        (SELECT COUNT(*) FROM ivyfresh.silver.stores)    AS stores,
# MAGIC        (SELECT COUNT(*) FROM ivyfresh.silver.orders)    AS orders;

# COMMAND ----------

# MAGIC %md
# MAGIC Complete the gold table: delivered orders only, grouped by store, city and date. Expect 780 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ivyfresh.gold.store_daily_sales AS
# MAGIC SELECT o.store_id, s.city, o.order_date,
# MAGIC        COUNT(*)            AS orders,
# MAGIC        SUM(o.order_amount) AS revenue
# MAGIC FROM ivyfresh.silver.orders o
# MAGIC JOIN ivyfresh.silver.stores s ON o.store_id = s.store_id
# MAGIC WHERE o.order_status = 'DELIVERED'
# MAGIC GROUP BY o.store_id, s.city, o.order_date;      -- 780 rows, 12160 orders, 6051608.15

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS n, SUM(orders) AS orders, SUM(revenue) AS revenue
# MAGIC FROM ivyfresh.gold.store_daily_sales;   -- 780, 12160, 6051608.15

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS ivyfresh.bronze.landing COMMENT 'Files received from partners';

# COMMAND ----------

dbutils.fs.cp("/Volumes/workspace/default/raw/stores.csv",
             "/Volumes/ivyfresh/bronze/landing/stores.csv")
display(dbutils.fs.ls("/Volumes/ivyfresh/bronze/landing"))          # 1 file
print(spark.read.csv("/Volumes/ivyfresh/bronze/landing/stores.csv", header=True).count())   # 26

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Comments and tags
# MAGIC Add tags to full_name, email and phone (pii = name / email / phone).

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE ivyfresh.silver.customers
# MAGIC   IS 'One row per customer. Contains PII: email, phone.';
# MAGIC ALTER TABLE ivyfresh.silver.customers
# MAGIC   ALTER COLUMN email COMMENT 'Customer email. PII.';
# MAGIC ALTER TABLE ivyfresh.silver.customers
# MAGIC   ALTER COLUMN phone COMMENT 'Customer mobile. PII.';
# MAGIC
# MAGIC ALTER TABLE ivyfresh.silver.customers
# MAGIC   SET TAGS ('domain' = 'customer', 'contains_pii' = 'yes');
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN full_name SET TAGS ('pii' = '____');
# MAGIC -- add email and phone

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Grants
# MAGIC Create the group `ivy_analysts` first: Settings > Identity and access > Groups. If you cannot, use `account users`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GROUPS;

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG ON CATALOG ivyfresh TO `ivy_analysts`;
# MAGIC GRANT USE SCHEMA ON SCHEMA ivyfresh.gold TO `ivy_analysts`;
# MAGIC GRANT SELECT ON SCHEMA ivyfresh.gold TO `ivy_analysts`;
# MAGIC SHOW GRANTS `ivy_analysts` ON SCHEMA ivyfresh.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE SELECT ON SCHEMA ivyfresh.gold FROM `ivy_analysts`;
# MAGIC GRANT SELECT ON TABLE ivyfresh.gold.store_daily_sales TO `ivy_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Dynamic view, masks, row filter

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW ivyfresh.gold.customer_contacts_v AS
# MAGIC SELECT customer_id, city, loyalty_tier,
# MAGIC        CASE WHEN is_account_group_member('pii_readers') THEN email
# MAGIC             ELSE concat(left(email, 2), '***@', split_part(email, '@', 2)) END AS email,
# MAGIC        CASE WHEN is_account_group_member('pii_readers') THEN phone
# MAGIC             ELSE concat('+91 XXXXXX', right(phone, 4)) END AS phone
# MAGIC FROM ivyfresh.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ivyfresh.gold.customer_contacts_v WHERE customer_id = 'C00001';   -- ro***@example.com

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION ivyfresh.silver.mask_email(email STRING)
# MAGIC RETURNS STRING
# MAGIC RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
# MAGIC             ELSE concat(left(email, 2), '***@', split_part(email, '@', 2)) END;
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION ivyfresh.silver.mask_phone(phone STRING)
# MAGIC RETURNS STRING
# MAGIC RETURN CASE WHEN is_account_group_member('pii_readers') THEN phone
# MAGIC             ELSE concat('+91 XXXXXX', right(phone, 4)) END;
# MAGIC
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN email SET MASK ivyfresh.silver.mask_email;
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN phone SET MASK ivyfresh.silver.mask_phone;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, email, phone FROM ivyfresh.silver.customers WHERE customer_id = 'C00001';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ivyfresh.gold.city_managers (user_email STRING, city STRING);
# MAGIC INSERT INTO ivyfresh.gold.city_managers VALUES (current_user(), 'Kolkata');
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION ivyfresh.gold.city_filter(store_city STRING)
# MAGIC RETURNS BOOLEAN
# MAGIC RETURN is_account_group_member('sales_admins')
# MAGIC     OR EXISTS (SELECT 1 FROM ivyfresh.gold.city_managers m
# MAGIC                WHERE m.user_email = current_user() AND m.city = store_city);
# MAGIC
# MAGIC ALTER TABLE ivyfresh.gold.store_daily_sales
# MAGIC   SET ROW FILTER ivyfresh.gold.city_filter ON (city);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, COUNT(*) AS days, SUM(orders) AS orders, SUM(revenue) AS revenue
# MAGIC FROM ivyfresh.gold.store_daily_sales GROUP BY city ORDER BY city;   -- Kolkata 120, 984, 494650.30

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO ivyfresh.gold.city_managers VALUES (current_user(), 'Pune');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, COUNT(*) AS days, SUM(orders) AS orders, SUM(revenue) AS revenue
# MAGIC FROM ivyfresh.gold.store_daily_sales GROUP BY city ORDER BY city;   -- now Kolkata and Pune

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part F. Lineage and information_schema
# MAGIC Open Catalog > ivyfresh > gold > store_daily_sales > Lineage.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_schema, table_type, COUNT(*) AS n
# MAGIC FROM ivyfresh.information_schema.tables
# MAGIC WHERE table_schema <> 'information_schema'
# MAGIC GROUP BY ALL ORDER BY 1, 2;
# MAGIC
# MAGIC SELECT table_name, column_name, tag_value
# MAGIC FROM ivyfresh.information_schema.column_tags WHERE tag_name = 'pii';
# MAGIC
# MAGIC SELECT routine_schema, routine_name
# MAGIC FROM ivyfresh.information_schema.routines ORDER BY 1, 2;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_schema, table_type, COUNT(*) AS n
# MAGIC FROM ivyfresh.information_schema.tables
# MAGIC WHERE table_schema <> 'information_schema'
# MAGIC GROUP BY ALL ORDER BY 1, 2;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, column_name, tag_value
# MAGIC FROM ivyfresh.information_schema.column_tags WHERE tag_name = 'pii';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- optional: may give a permission error on some accounts
# MAGIC SELECT * FROM system.access.table_lineage LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN full_name SET TAGS ('pii' = 'name');
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
# MAGIC ALTER TABLE ivyfresh.silver.customers ALTER COLUMN phone SET TAGS ('pii' = 'phone');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, column_name, tag_value
# MAGIC FROM ivyfresh.information_schema.column_tags WHERE tag_name = 'pii';
