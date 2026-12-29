# Databricks notebook source
# MAGIC %md
# MAGIC # Performance lab
# MAGIC Uses 2 million fake rows, where one customer has 80% of them (**skew**). After each query, open its query profile and compare bytes read, files read and shuffle.

# COMMAND ----------
import time

from pyspark.sql import functions as F

p = "workspace.credit_limit_watch"


def timed(label, df):
    start = time.time()
    rows = df.collect()
    print(f"{label}: {time.time() - start:.1f}s, {len(rows)} rows")
    return rows


txns = (
    spark.range(2_000_000)
    .withColumn("customer_id", F.when(F.col("id") % 10 < 8, F.lit(1)).otherwise(F.col("id") % 1000 + 2).cast("int"))
    .withColumn("txn_date", F.expr("date_add(DATE '2026-01-01', cast(id % 365 as int))"))
    .withColumn("amount", (F.col("id") % 500 + 1).cast("double"))
)
customers = spark.range(1, 1002).select(
    F.col("id").cast("int").alias("customer_id"), (F.col("id") % 5).cast("int").alias("branch"))

# COMMAND ----------
# 1. See the skew: customer 1 has about 1.6 million rows.
txns.groupBy("customer_id").count().orderBy(F.desc("count")).show(3)

# COMMAND ----------
# 2. Broadcast join or shuffle join? Look for BroadcastHashJoin and SortMergeJoin in the plans.
#    With Photon the names may start with "Photon".
shuffle_join = txns.join(customers.hint("merge"), "customer_id").groupBy("branch").agg(F.sum("amount").alias("total"))
broadcast_join = txns.join(F.broadcast(customers), "customer_id").groupBy("branch").agg(F.sum("amount").alias("total"))
shuffle_join.explain()
broadcast_join.explain()
a = timed("Shuffle join", shuffle_join)
b = timed("Broadcast join", broadcast_join)
assert sorted(a) == sorted(b)

# COMMAND ----------
# 3. Salting: split the big customer into 8 smaller groups. Use it when both sides are too big to broadcast.
#    AQE often handles skew for you, so check the profile before you add this by hand.
SALTS = 8
salted_txns = txns.withColumn("salt", (F.col("id") % SALTS).cast("int"))
salted_customers = customers.crossJoin(spark.range(SALTS).select(F.col("id").cast("int").alias("salt")))
salted = (salted_txns.join(salted_customers.hint("merge"), ["customer_id", "salt"])
          .groupBy("branch").agg(F.sum("amount").alias("total")))
assert sorted(timed("Salted join", salted)) == sorted(a)

# COMMAND ----------
# 4. Liquid clustering: rows with similar dates are stored together, so Delta can skip files.
spark.sql(f"CREATE OR REPLACE TABLE {p}.lab_plain (id BIGINT, customer_id INT, txn_date DATE, amount DOUBLE)")
spark.sql(f"CREATE OR REPLACE TABLE {p}.lab_clustered (id BIGINT, customer_id INT, txn_date DATE, amount DOUBLE) CLUSTER BY (txn_date)")
for table in ("lab_plain", "lab_clustered"):
    txns.write.mode("append").saveAsTable(f"{p}.{table}")
spark.sql(f"OPTIMIZE {p}.lab_clustered")
for table in ("lab_plain", "lab_clustered"):
    timed(table, spark.sql(f"SELECT sum(amount) FROM {p}.{table} WHERE txn_date = '2026-03-01'"))
# Compare "files pruned" in the two query profiles. This table is small, so the gain may be small too.

# COMMAND ----------
# 5. Small files: 20 tiny writes, then OPTIMIZE.
spark.sql(f"CREATE OR REPLACE TABLE {p}.lab_small (id BIGINT)")
for i in range(20):
    spark.range(i * 10, i * 10 + 10).write.mode("append").saveAsTable(f"{p}.lab_small")


def files(table):
    return spark.sql(f"DESCRIBE DETAIL {p}.{table}").first()["numFiles"]


before = files("lab_small")
spark.sql(f"OPTIMIZE {p}.lab_small")
print("Files before:", before, "after:", files("lab_small"))
# Databricks may merge some files by itself, so "before" can be less than 20.

# COMMAND ----------
# 6. Clean up.
for table in ("lab_plain", "lab_clustered", "lab_small"):
    spark.sql(f"DROP TABLE {p}.{table}")
