"""Business logic. DataFrame in, DataFrame out: no reads or writes, so it can be unit tested."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

OPEN_END = "9999-12-31"
TXN_COLUMNS = ["txn_id", "customer_id", "txn_type", "amount", "txn_ts"]
CUSTOMER_ATTRIBUTES = ["customer_name", "segment", "risk_rating", "credit_limit"]


def validate_transactions(bronze: DataFrame):
    """Cast raw strings, then split into (valid, rejected). Rejected rows keep a reason."""
    typed = (
        bronze
        .withColumn("record_hash", F.sha2(F.to_json(F.struct(*TXN_COLUMNS)), 256))
        .withColumn("amount_d", F.expr("try_cast(amount AS DECIMAL(18,2))"))
        .withColumn("txn_ts_t", F.expr("try_cast(txn_ts AS TIMESTAMP)"))
        .withColumn(
            "reject_reason",
            F.when(F.col("txn_id").isNull(), "missing txn_id")
            .when(F.col("customer_id").isNull(), "missing customer_id")
            .when(F.col("txn_type").isNull() | ~F.col("txn_type").isin("DRAW", "REPAY"), "invalid txn_type")
            .when(F.col("amount_d").isNull() | (F.col("amount_d") <= 0), "invalid amount")
            .when(F.col("txn_ts_t").isNull(), "invalid txn_ts"),
        )
    )
    valid = typed.where("reject_reason IS NULL").select(
        "txn_id", "customer_id", "txn_type",
        F.col("amount_d").alias("amount"),
        F.col("txn_ts_t").alias("txn_ts"),
        F.to_date("txn_ts_t").alias("txn_date"),
        "_ingested_at",
    )
    rejected = typed.where("reject_reason IS NOT NULL").select(
        "record_hash", *TXN_COLUMNS, "reject_reason", "_ingested_at"
    )
    return valid, rejected


def latest_per_key(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per key. MERGE fails if two source rows match the same target row."""
    w = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def clean_customers(bronze: DataFrame) -> DataFrame:
    return (
        bronze
        .withColumn("credit_limit", F.expr("try_cast(credit_limit AS DECIMAL(18,2))"))
        .withColumn("snapshot_date", F.expr("try_cast(snapshot_date AS DATE)"))
        .where("customer_id IS NOT NULL AND credit_limit > 0 AND snapshot_date IS NOT NULL")
    )


def stage_scd2(snapshot: DataFrame, dim: DataFrame) -> DataFrame:
    """Prepare one day's snapshot for a single SCD2 MERGE.

    Every customer appears once with merge_key = customer_id. This row closes the
    old version, or inserts a brand-new customer.
    A changed customer appears a second time with merge_key = NULL. NULL never
    matches, so this row is inserted as the new version.
    """
    s, d = snapshot.alias("s"), dim.where("is_current").alias("d")
    changed = F.lit(False)
    for c in CUSTOMER_ATTRIBUTES:
        changed = changed | ~F.col(f"s.{c}").eqNullSafe(F.col(f"d.{c}"))
    columns = ["customer_id", *CUSTOMER_ATTRIBUTES, "snapshot_date"]
    new_versions = (
        s.join(d, F.col("s.customer_id") == F.col("d.customer_id"))
        .where(changed)
        .select(F.lit(None).cast("string").alias("merge_key"), *[F.col(f"s.{c}") for c in columns])
    )
    everyone = snapshot.select(F.col("customer_id").alias("merge_key"), *columns)
    return everyone.unionByName(new_versions)


def daily_exposure(txns: DataFrame, dim: DataFrame, end_date: str) -> DataFrame:
    """One row per customer per day: balance, limit on that day, utilisation, alerts."""
    net = txns.groupBy("customer_id", F.col("txn_date").alias("business_date")).agg(
        F.sum(F.when(F.col("txn_type") == "DRAW", F.col("amount")).otherwise(-F.col("amount"))).alias("net_amount")
    )
    # Fill in days without transactions, so "7 rows back" really means 7 days back.
    spine = (
        net.groupBy("customer_id").agg(F.min("business_date").alias("first_date"))
        .where(F.col("first_date") <= F.lit(end_date).cast("date"))
        .select("customer_id", F.explode(F.sequence("first_date", F.lit(end_date).cast("date"))).alias("business_date"))
    )
    by_day = Window.partitionBy("customer_id").orderBy("business_date")
    balance = (
        spine.join(net, ["customer_id", "business_date"], "left")
        .withColumn("balance", F.sum(F.coalesce("net_amount", F.lit(0))).over(
            by_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    )
    # Point-in-time join: use the limit that applied on that day, not today's limit.
    # The customer table is small, so send a copy to every worker instead of shuffling.
    b, d = balance.alias("b"), F.broadcast(dim).alias("d")
    joined = b.join(
        d,
        (F.col("b.customer_id") == F.col("d.customer_id"))
        & (F.col("b.business_date") >= F.col("d.effective_from"))
        & (F.col("b.business_date") < F.col("d.effective_to")),
    ).select("b.business_date", "b.customer_id", "d.segment", "d.risk_rating", "d.credit_limit",
             F.col("b.balance").cast("decimal(18,2)").alias("balance"))
    return (
        joined
        .withColumn("utilisation_pct", F.round(F.col("balance") / F.col("credit_limit") * 100, 2).cast("double"))
        .withColumn("change_7d", F.round(F.col("utilisation_pct") - F.lag("utilisation_pct", 7).over(by_day), 2))
        .withColumn("status", F.when(F.col("utilisation_pct") >= 90, "RED")
                    .when(F.col("utilisation_pct") >= 75, "AMBER").otherwise("GREEN"))
        # Not over the limit yet, but heading there fast.
        .withColumn("early_warning",
                    (F.col("status") != "RED") & F.coalesce(F.col("change_7d") >= 15, F.lit(False)))
    )
