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
# Stop the job if the data is wrong. The report is published only after this step passes.
from datetime import date

from statements import CHECKS, WARNINGS

d = dbutils.widgets.get("business_date") or date.today().isoformat()
failed = []
for name, query in CHECKS.items():
    problems = spark.sql(query.format(p=p, d=d)).first()[0]
    print("PASS" if problems == 0 else "FAIL", "-", name, f"({problems})")
    if problems:
        failed.append(name)

for name, query in WARNINGS.items():
    if spark.sql(query.format(p=p, d=d)).first()[0]:
        print("WARN -", name)

if failed:
    raise Exception("Quality checks failed: " + "; ".join(failed))
