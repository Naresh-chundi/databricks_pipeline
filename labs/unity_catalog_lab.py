# Databricks notebook source
# MAGIC %md
# MAGIC # Unity Catalog lab
# MAGIC Run the daily job once first.

# COMMAND ----------
p = "workspace.credit_limit_watch"

# COMMAND ----------
# 1. Everything in the schema: tables, then volumes.
display(spark.sql("""SELECT table_name, table_type, comment FROM workspace.information_schema.tables
                     WHERE table_schema = 'credit_limit_watch' ORDER BY table_name"""))
display(spark.sql(f"SHOW VOLUMES IN {p}"))

# COMMAND ----------
# 2. The raw files, seen through the volume path.
display(dbutils.fs.ls("/Volumes/workspace/credit_limit_watch/landing/transactions"))

# COMMAND ----------
# 3. The same data twice. The report masks names and hides CORPORATE customers.
display(spark.sql(f"SELECT customer_id, customer_name, segment FROM {p}.dim_customer WHERE is_current ORDER BY 1"))
display(spark.sql(f"SELECT customer_id, customer_name, segment FROM {p}.risk_report ORDER BY 1"))

# COMMAND ----------
# 4. Who can read the report?
display(spark.sql(f"SHOW GRANTS ON TABLE {p}.risk_report"))

# COMMAND ----------
# 5. A view shares only part of a table.
spark.sql(f"""CREATE OR REPLACE VIEW {p}.v_red_customers AS
              SELECT business_date, customer_id, utilisation_pct FROM {p}.gold_daily_exposure WHERE status = 'RED'""")
display(spark.table(f"{p}.v_red_customers"))

# COMMAND ----------
# 6. Tags help people find data.
spark.sql(f"ALTER TABLE {p}.gold_daily_exposure SET TAGS ('layer' = 'gold')")
display(spark.sql("""SELECT table_name, tag_name, tag_value FROM workspace.information_schema.table_tags
                     WHERE schema_name = 'credit_limit_watch'"""))

# COMMAND ----------
# 7. Lineage: in Catalog Explorer, open gold_daily_exposure and select the Lineage tab.
#    You should see silver_transactions and dim_customer as sources, and risk_report downstream.
