# Databricks notebook source
import sys

for name, default in {
    "catalog": "workspace",
    "schema": "credit_limit_watch",
    "raw_path": "/Volumes/workspace/credit_limit_watch/landing",
    "business_date": "",
    "src_path": "",
    "generate_sample_data": "true",
    "reader_group": "",
}.items():
    dbutils.widgets.text(name, default)

p = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
raw_path = dbutils.widgets.get("raw_path").rstrip("/")

# The job passes src_path, so that imports work whatever the working directory is.
if dbutils.widgets.get("src_path"):
    sys.path.insert(0, dbutils.widgets.get("src_path"))

# COMMAND ----------
# Weekly table care. Databricks can also do this for you with predictive optimization.
TABLES = ["bronze_transactions", "bronze_customers", "silver_transactions", "dim_customer", "gold_daily_exposure"]

for table in TABLES:
    name = f"{p}.{table}"
    before = spark.sql(f"DESCRIBE DETAIL {name}").first()["numFiles"]
    spark.sql(f"OPTIMIZE {name}")                                    # merge small files, apply clustering
    spark.sql(f"ANALYZE TABLE {name} COMPUTE STATISTICS FOR ALL COLUMNS")  # help the optimizer choose joins
    spark.sql(f"VACUUM {name}")                                      # remove old files past the retention period
    after = spark.sql(f"DESCRIBE DETAIL {name}").first()["numFiles"]
    print(f"{table}: {before} -> {after} files")
