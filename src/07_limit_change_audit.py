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
# Change data feed: stream every change made to dim_customer into an audit table.
# The checkpoint remembers the last version read, so each change is stored once.
from pyspark.sql import functions as F

root = "/Volumes/" + p.replace(".", "/")

query = (
    spark.readStream
    .option("readChangeFeed", "true")
    .table(f"{p}.dim_customer")
    .where(F.col("_change_type") != "update_preimage")
    .select(
        "customer_id", "risk_rating", "credit_limit", "effective_from", "effective_to", "is_current",
        F.col("_change_type").alias("change_type"),
        F.col("_commit_version").alias("table_version"),
        F.col("_commit_timestamp").alias("changed_at"),
    )
    .writeStream
    .option("checkpointLocation", f"{root}/checkpoints/limit_change_audit")
    .trigger(availableNow=True)
    .toTable(f"{p}.limit_change_audit")
)
query.awaitTermination()
display(spark.table(f"{p}.limit_change_audit").orderBy(F.desc("changed_at"), "customer_id"))
