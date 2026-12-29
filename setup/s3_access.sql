-- Run once in SQL Editor, only for the "s3" target.
--
-- First, in Catalog Explorer, create a storage credential: an IAM role that lets
-- Databricks read your bucket. You must be a metastore admin or have that privilege.
-- Then replace the credential name and the bucket path below.
--
-- The path must contain two folders:
--   transactions/  JSON files: txn_id, customer_id, txn_type, amount, txn_ts
--   customers/     CSV files:  customer_id, customer_name, segment, risk_rating, credit_limit, snapshot_date

CREATE EXTERNAL LOCATION IF NOT EXISTS bank_raw
  URL 's3://YOUR-BUCKET/bank/raw'
  WITH (STORAGE CREDENTIAL YOUR_CREDENTIAL)
  COMMENT 'Raw bank files';

CREATE SCHEMA IF NOT EXISTS workspace.credit_limit_watch_s3;

-- The external volume gives the S3 folder a Unity Catalog name.
CREATE EXTERNAL VOLUME IF NOT EXISTS workspace.credit_limit_watch_s3.raw_s3
  LOCATION 's3://YOUR-BUCKET/bank/raw';

-- Check: this should list the customers and transactions folders.
LIST '/Volumes/workspace/credit_limit_watch_s3/raw_s3';
