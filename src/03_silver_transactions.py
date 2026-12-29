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
# Silver: validate, remove duplicates, and MERGE so that a re-run is safe.
from pyspark.sql import functions as F

from statements import MERGE_QUARANTINE, MERGE_TRANSACTIONS
from transforms import latest_per_key, validate_transactions

# Read only what arrived since the last load. ">=" may re-read a few rows; MERGE ignores them.
last = spark.table(f"{p}.silver_transactions").agg(F.max("_ingested_at")).first()[0]
bronze = spark.table(f"{p}.bronze_transactions")
if last is not None:
    bronze = bronze.where(F.col("_ingested_at") >= F.lit(last))

valid, rejected = validate_transactions(bronze)

# COMMAND ----------
# Quarantine first. If the next step fails, silver's high-water mark has not moved,
# so the re-run picks up the same rows again.
latest_per_key(rejected, "record_hash").createOrReplaceTempView("staged_rejects")
spark.sql(MERGE_QUARANTINE.format(p=p)).show()

new_rows = latest_per_key(valid, "txn_id")
new_rows.createOrReplaceTempView("staged_transactions")
min_date = new_rows.agg(F.min("txn_date")).first()[0]
if min_date is None:
    print("No new valid transactions")
else:
    # min_date lets Delta skip files with only older dates (see MERGE_TRANSACTIONS).
    spark.sql(MERGE_TRANSACTIONS.format(p=p, min_date=min_date)).show()
