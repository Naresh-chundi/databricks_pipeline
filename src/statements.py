"""SQL used by the notebooks: tables, MERGE statements and quality checks."""

CREATE_TABLES = [
    """CREATE TABLE IF NOT EXISTS {p}.silver_transactions (
        txn_id STRING, customer_id STRING, txn_type STRING, amount DECIMAL(18,2),
        txn_ts TIMESTAMP, txn_date DATE, _ingested_at TIMESTAMP) CLUSTER BY (txn_date)""",
    """CREATE TABLE IF NOT EXISTS {p}.quarantine_transactions (
        record_hash STRING, txn_id STRING, customer_id STRING, txn_type STRING, amount STRING,
        txn_ts STRING, reject_reason STRING, _ingested_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS {p}.dim_customer (
        customer_id STRING, customer_name STRING, segment STRING, risk_rating STRING,
        credit_limit DECIMAL(18,2), effective_from DATE, effective_to DATE, is_current BOOLEAN)""",
    """CREATE TABLE IF NOT EXISTS {p}.gold_daily_exposure (
        business_date DATE, customer_id STRING, segment STRING, risk_rating STRING,
        credit_limit DECIMAL(18,2), balance DECIMAL(18,2), utilisation_pct DOUBLE,
        change_7d DOUBLE, status STRING, early_warning BOOLEAN) CLUSTER BY (business_date)""",
]

TABLE_PROPERTIES = {
    "dim_customer": {"delta.enableChangeDataFeed": "true"},  # used by 07_limit_change_audit
}

# Delta rejects the whole write if any row breaks one of these rules.
CONSTRAINTS = {
    "silver_transactions": {"positive_amount": "amount > 0", "known_type": "txn_type IN ('DRAW', 'REPAY')"},
    "dim_customer": {"valid_period": "effective_from <= effective_to"},
    "gold_daily_exposure": {"known_status": "status IN ('RED', 'AMBER', 'GREEN')"},
}

# Insert-only: loading the same transaction again changes nothing.
# The date condition is for speed: Delta skips files that hold only older dates.
# It assumes that a transaction keeps its date. A quality check catches any exception.
MERGE_TRANSACTIONS = """
MERGE INTO {p}.silver_transactions AS t
USING staged_transactions AS s
ON t.txn_id = s.txn_id AND t.txn_date >= DATE '{min_date}'
WHEN NOT MATCHED THEN INSERT
  (txn_id, customer_id, txn_type, amount, txn_ts, txn_date, _ingested_at)
  VALUES (s.txn_id, s.customer_id, s.txn_type, s.amount, s.txn_ts, s.txn_date, s._ingested_at)
"""

MERGE_QUARANTINE = """
MERGE INTO {p}.quarantine_transactions AS t
USING staged_rejects AS s
ON t.record_hash = s.record_hash
WHEN NOT MATCHED THEN INSERT
  (record_hash, txn_id, customer_id, txn_type, amount, txn_ts, reject_reason, _ingested_at)
  VALUES (s.record_hash, s.txn_id, s.customer_id, s.txn_type, s.amount, s.txn_ts, s.reject_reason, s._ingested_at)
"""

# See stage_scd2 in transforms.py for how merge_key works.
MERGE_CUSTOMERS = """
MERGE INTO {p}.dim_customer AS t
USING staged_customers AS s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED AND (
     t.customer_name IS DISTINCT FROM s.customer_name
  OR t.segment IS DISTINCT FROM s.segment
  OR t.risk_rating IS DISTINCT FROM s.risk_rating
  OR t.credit_limit IS DISTINCT FROM s.credit_limit)
  THEN UPDATE SET effective_to = s.snapshot_date, is_current = false
WHEN NOT MATCHED THEN INSERT
  (customer_id, customer_name, segment, risk_rating, credit_limit, effective_from, effective_to, is_current)
  VALUES (s.customer_id, s.customer_name, s.segment, s.risk_rating, s.credit_limit,
          s.snapshot_date, DATE '9999-12-31', true)
"""

# Each query returns the number of problems. 0 means the check passed.
CHECKS = {
    "duplicate transactions in silver":
        "SELECT count(*) - count(DISTINCT txn_id) FROM {p}.silver_transactions",
    "bronze transactions missing from both silver and quarantine":
        """SELECT count(*) FROM {p}.bronze_transactions b
           WHERE NOT EXISTS (SELECT 1 FROM {p}.silver_transactions s WHERE s.txn_id = b.txn_id)
             AND NOT EXISTS (SELECT 1 FROM {p}.quarantine_transactions q WHERE q.txn_id IS NOT DISTINCT FROM b.txn_id)""",
    "customers without exactly one current version":
        """SELECT count(*) FROM (SELECT customer_id FROM {p}.dim_customer GROUP BY customer_id
           HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1) x""",
    "customers missing from gold on the business date":
        """SELECT count(*) FROM {p}.dim_customer d WHERE d.is_current
             AND d.effective_from <= DATE '{d}' AND NOT EXISTS (SELECT 1 FROM {p}.gold_daily_exposure g
             WHERE g.customer_id = d.customer_id AND g.business_date = DATE '{d}')""",
    "duplicate rows in gold":
        """SELECT count(*) FROM (SELECT customer_id, business_date FROM {p}.gold_daily_exposure
           GROUP BY customer_id, business_date HAVING count(*) > 1) x""",
}

# Printed, but they do not stop the job.
WARNINGS = {
    "no transactions for the business date":
        """SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {p}.silver_transactions
           WHERE txn_date = DATE '{d}'""",
}

# Members of the account group risk_team see everything.
# Everyone else, including you, sees masked names and no CORPORATE customers.
# The mask and filter are part of CREATE TABLE, so the data is never exposed without them.
# They are only on this final table: masking a table that the pipeline reads would corrupt SCD2.
REPORT_OBJECTS = [
    """CREATE FUNCTION IF NOT EXISTS {p}.mask_name(name STRING) RETURNS STRING
       RETURN CASE WHEN is_account_group_member('risk_team') THEN name ELSE '*****' END""",
    """CREATE FUNCTION IF NOT EXISTS {p}.segment_filter(segment STRING) RETURNS BOOLEAN
       RETURN is_account_group_member('risk_team') OR segment <> 'CORPORATE'""",
    """CREATE OR REPLACE TABLE {p}.risk_report (
        business_date DATE, customer_id STRING, customer_name STRING MASK {p}.mask_name,
        segment STRING, risk_rating STRING, credit_limit DECIMAL(18,2), balance DECIMAL(18,2),
        utilisation_pct DOUBLE, change_7d DOUBLE, status STRING, early_warning BOOLEAN)
       COMMENT 'Checked daily exposure for risk users'
       WITH ROW FILTER {p}.segment_filter ON (segment)""",
]

INSERT_REPORT = """
INSERT INTO {p}.risk_report
SELECT g.business_date, g.customer_id, d.customer_name, g.segment, g.risk_rating, g.credit_limit,
       g.balance, g.utilisation_pct, g.change_7d, g.status, g.early_warning
FROM {p}.gold_daily_exposure g
JOIN {p}.dim_customer d ON d.customer_id = g.customer_id AND d.is_current
WHERE g.business_date = DATE '{d}'
"""
