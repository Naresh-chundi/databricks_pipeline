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
# Bronze: load only NEW files, unchanged, with every column kept as a string.
from pyspark.sql import functions as F

root = "/Volumes/" + p.replace(".", "/")


def ingest(name, file_format, options):
    checkpoint = f"{root}/checkpoints/{name}"
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", checkpoint)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .options(**options)
        .load(f"{raw_path}/{name}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)  # process everything waiting, then stop
        .toTable(f"{p}.bronze_{name}")
    )
    query.awaitTermination()
    print(name, spark.table(f"{p}.bronze_{name}").count(), "rows in total")


ingest("transactions", "json", {})
ingest("customers", "csv", {"header": "true"})
