# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake lab
# MAGIC Run the daily job once first. This lab works on a **copy**, so the pipeline's tables stay safe. Guess each result before you run the cell.

# COMMAND ----------
p = "workspace.credit_limit_watch"
lab = f"{p}.lab_transactions"


def version():
    return spark.sql(f"DESCRIBE HISTORY {lab} LIMIT 1").first()["version"]


# COMMAND ----------
# 1. DEEP CLONE copies the data. The new table has its own history.
spark.sql(f"CREATE OR REPLACE TABLE {lab} DEEP CLONE {p}.silver_transactions")
start = version()
print("Rows:", spark.table(lab).count(), "| version:", start)

# COMMAND ----------
# 2. Table details: file count, size, location, features.
display(spark.sql(f"DESCRIBE DETAIL {lab}"))

# COMMAND ----------
# 3. An update writes new files. Compare numFiles and the operation metrics.
spark.sql(f"UPDATE {lab} SET amount = amount + 1 WHERE customer_id = 'C001'")
display(spark.sql(f"DESCRIBE HISTORY {lab}").select("version", "operation", "operationMetrics"))

# COMMAND ----------
# 4. Time travel: C001's total before and after the update.
for v in (start, version()):
    total = spark.sql(f"SELECT sum(amount) FROM {lab} VERSION AS OF {v} WHERE customer_id = 'C001'").first()[0]
    print("version", v, "total", total)

# COMMAND ----------
# 5. A bad delete, then RESTORE. The restore is a new version, so nothing is hidden.
before_delete = version()
spark.sql(f"DELETE FROM {lab}")
print("After delete:", spark.table(lab).count())
spark.sql(f"RESTORE TABLE {lab} TO VERSION AS OF {before_delete}")
print("After restore:", spark.table(lab).count())

# COMMAND ----------
# 6. A CHECK constraint rejects bad data. Expect an error message, and no new row.
spark.sql(f"ALTER TABLE {lab} DROP CONSTRAINT IF EXISTS lab_positive")
spark.sql(f"ALTER TABLE {lab} ADD CONSTRAINT lab_positive CHECK (amount > 0)")
try:
    spark.sql(f"INSERT INTO {lab} (txn_id, customer_id, txn_type, amount) VALUES ('BAD', 'C001', 'DRAW', -5)")
except Exception as e:
    print("Rejected:", str(e)[:200])

# COMMAND ----------
# 7. Schema enforcement, then schema evolution.
from pyspark.sql import functions as F

extra = spark.table(lab).limit(1).withColumn("txn_id", F.lit("NEWCOL")).withColumn("branch", F.lit("Hyderabad"))
try:
    extra.write.mode("append").saveAsTable(lab)
except Exception as e:
    print("Rejected:", str(e)[:200])
extra.write.mode("append").option("mergeSchema", "true").saveAsTable(lab)
display(spark.table(lab).where("txn_id = 'NEWCOL'"))

# COMMAND ----------
# 8. Change data feed: see the exact rows that changed, before and after.
spark.sql(f"ALTER TABLE {lab} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
spark.sql(f"UPDATE {lab} SET amount = 999 WHERE txn_id = 'NEWCOL'")
display(spark.sql(f"SELECT txn_id, amount, _change_type, _commit_version FROM table_changes('{lab}', {version()})"))

# COMMAND ----------
# 9. OPTIMIZE merges small files. VACUUM DRY RUN lists files it would delete, without deleting.
display(spark.sql(f"OPTIMIZE {lab}"))
display(spark.sql(f"VACUUM {lab} DRY RUN"))
# VACUUM may list nothing, because it only removes files older than 7 days.

# COMMAND ----------
# 10. Clean up.
spark.sql(f"DROP TABLE {lab}")
