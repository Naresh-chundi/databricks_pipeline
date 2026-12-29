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
# Gold: daily credit utilisation per customer, with alerts.
from datetime import date, timedelta

from pyspark.sql import functions as F

from transforms import daily_exposure

REPROCESS_DAYS = 3  # rebuild recent days, so that late transactions are included
business_date = date.fromisoformat(dbutils.widgets.get("business_date") or date.today().isoformat())
gold = f"{p}.gold_daily_exposure"

exposure = daily_exposure(
    spark.table(f"{p}.silver_transactions"), spark.table(f"{p}.dim_customer"), business_date.isoformat()
)

last = spark.table(gold).agg(F.max("business_date")).first()[0]
start = date(1900, 1, 1)  # first run: build everything
if last is not None:
    start = min(last + timedelta(days=1), business_date - timedelta(days=REPROCESS_DAYS - 1))

# COMMAND ----------
# replaceWhere swaps just these dates in one atomic step, so a re-run never duplicates rows.
window = f"business_date >= '{start}' AND business_date <= '{business_date}'"
(exposure.where(window).write.mode("overwrite").option("replaceWhere", window).saveAsTable(gold))

display(spark.table(gold).where(F.col("business_date") == F.lit(business_date))
        .orderBy(F.desc("utilisation_pct")))
