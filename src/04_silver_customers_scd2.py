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
# SCD Type 2: keep the full history of each customer's limit and rating.
from pyspark.sql import functions as F

from statements import MERGE_CUSTOMERS
from transforms import clean_customers, latest_per_key, stage_scd2

dim = f"{p}.dim_customer"
snapshots = clean_customers(spark.table(f"{p}.bronze_customers"))
last = spark.table(dim).agg(F.max("effective_from")).first()[0]
if last is not None:
    snapshots = snapshots.where(F.col("snapshot_date") >= F.lit(last))

# COMMAND ----------
# Apply the snapshots one day at a time, oldest first, so that history builds up in order.
for row in snapshots.select("snapshot_date").distinct().orderBy("snapshot_date").collect():
    day = latest_per_key(snapshots.where(F.col("snapshot_date") == F.lit(row[0])), "customer_id")
    stage_scd2(day, spark.table(dim)).createOrReplaceTempView("staged_customers")
    spark.sql(MERGE_CUSTOMERS.format(p=p))
    print("Applied", row[0])

display(spark.table(dim).orderBy("customer_id", "effective_from"))
