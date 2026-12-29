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
# Practice only: write fake source files. Skipped when real files arrive in S3.
from datetime import date

from generator import generate

if dbutils.widgets.get("generate_sample_data") == "true":
    business_date = date.fromisoformat(dbutils.widgets.get("business_date") or date.today().isoformat())
    print("Files written for:", generate(raw_path, business_date, history_days=14) or "nothing new")
else:
    print("Skipped. Reading real files from", raw_path)
