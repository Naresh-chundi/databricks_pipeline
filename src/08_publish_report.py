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
# Publish the checked data for risk users, with a masked name and filtered rows.
from datetime import date

from statements import INSERT_REPORT, REPORT_OBJECTS

d = dbutils.widgets.get("business_date") or date.today().isoformat()
for statement in REPORT_OBJECTS:
    spark.sql(statement.format(p=p))
spark.sql(INSERT_REPORT.format(p=p, d=d))

# COMMAND ----------
# Give one group read access. All three permissions are needed.
group = dbutils.widgets.get("reader_group")
if group:
    spark.sql(f"GRANT USE CATALOG ON CATALOG {p.split('.')[0]} TO `{group}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {p} TO `{group}`")
    spark.sql(f"GRANT SELECT ON TABLE {p}.risk_report TO `{group}`")

display(spark.table(f"{p}.risk_report"))
