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
# Create the schema, volumes, tables and constraints. Safe to run every day.
from statements import CONSTRAINTS, CREATE_TABLES, TABLE_PROPERTIES

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {p} COMMENT 'Credit limit monitoring'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {p}.landing COMMENT 'Sample raw files'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {p}.checkpoints COMMENT 'Streaming progress'")

for ddl in CREATE_TABLES:
    spark.sql(ddl.format(p=p))

# COMMAND ----------
# Set table features and rules only where they are missing.
for table in sorted(set(TABLE_PROPERTIES) | set(CONSTRAINTS)):
    existing = {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {p}.{table}").collect()}
    for key, value in TABLE_PROPERTIES.get(table, {}).items():
        if key not in existing:
            spark.sql(f"ALTER TABLE {p}.{table} SET TBLPROPERTIES ('{key}' = '{value}')")
    for name, rule in CONSTRAINTS.get(table, {}).items():
        if f"delta.constraints.{name}" not in existing:
            spark.sql(f"ALTER TABLE {p}.{table} ADD CONSTRAINT {name} CHECK ({rule})")
