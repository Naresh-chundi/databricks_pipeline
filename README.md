# Credit Limit Watch

An end-to-end daily pipeline. It starts from raw bank files in one S3 location, and ends with a checked, protected report of customers who are close to their credit limit. The sample data is fake.

```
S3 / volume (raw files)
   |
 bronze  ->  silver_transactions  ---->  gold_exposure -> quality_checks -> publish_report
         \-> silver_customers_scd2 -/
                      \-> limit_change_audit
```

`setup` and `generate_data` run first. A second job, `maintenance`, runs weekly.

## Where each topic is used

| Topic | Where to look |
|---|---|
| 1. Delta Lake | Constraints and properties in `statements.py`, change data feed in `07`, `replaceWhere` in `05`, everything else in `labs/delta_lab.py` |
| 2. Unity Catalog and volumes | `setup/s3_access.sql`, `00_setup.py`, masks, filters and grants in `08`, `labs/unity_catalog_lab.py` |
| 3. Bronze, silver, gold | `02` to `05` |
| 4. Auto Loader and checkpoints | `02_bronze.py`, and a second checkpoint in `07` |
| 5. MERGE and safe re-runs | `03`, `04`, `MERGE_TRANSACTIONS` in `statements.py` |
| 6. SCD Type 2 | `04`, `stage_scd2` in `transforms.py` |
| 7. Window functions, point-in-time join | `daily_exposure` in `transforms.py` |
| 8. Jobs, quality checks, bundles | `databricks.yml`, `06`, `tests/` |
| 9. Performance tuning | Clustering, date condition in the MERGE, broadcast join, `09_maintenance.py`, `labs/performance_lab.py` |

## Option A: practise on Free Edition

The project writes its own raw files into a volume, which plays the role of S3.

1. Put your workspace URL in `databricks.yml` (it appears twice).
2. `databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com`
3. `databricks bundle deploy`
4. `databricks bundle run credit_limit_watch`

If you deployed the earlier version, deploy over it. Your tables and data stay.

## Option B: raw data in your own S3 bucket

You need a Databricks workspace that allows storage credentials and external locations. Free Edition may not. A Databricks free trial on AWS is the safer choice.

1. Make 14 days of sample files: `python src/generator.py sample_raw`
2. Upload them: `aws s3 cp sample_raw s3://YOUR-BUCKET/bank/raw --recursive`
3. Edit and run `setup/s3_access.sql` once in SQL Editor.
4. `databricks bundle deploy -t s3`
5. `databricks bundle run credit_limit_watch -t s3`

Each day, new files must arrive in `transactions/` and `customers/`. AWS may charge for the bucket. Trial compute stops being free when the trial ends.

## What each step does

| Step | What happens | Safe to re-run because |
|---|---|---|
| `00` setup | Creates schema, volumes, tables, rules | It only adds what is missing |
| `01` generate | Writes fake files (Option A only) | It skips dates that exist |
| `02` bronze | Loads new files unchanged | The checkpoint remembers loaded files |
| `03` silver transactions | Validates, dedupes, quarantines, merges | `MERGE` inserts only new IDs |
| `04` silver customers | Builds limit history (SCD2) | No change found, so nothing is written |
| `05` gold | Daily utilisation and alerts | `replaceWhere` swaps the same dates |
| `07` audit | Streams every customer change | The checkpoint remembers the last version |
| `06` checks | Stops the job on bad data | It only reads |
| `08` report | Publishes with masks and filters | It rebuilds the report |

## Check the results

```sql
SELECT * FROM workspace.credit_limit_watch.risk_report ORDER BY utilisation_pct DESC;
SELECT * FROM workspace.credit_limit_watch.dim_customer ORDER BY customer_id, effective_from;
SELECT * FROM workspace.credit_limit_watch.limit_change_audit ORDER BY changed_at DESC;
SELECT reject_reason, count(*) FROM workspace.credit_limit_watch.quarantine_transactions GROUP BY 1;
```

In `risk_report` you will see masked names and no CORPORATE customers. That is correct: you are not in the account group `risk_team`.

## Learning order

1. Run the job, then read `02` to `05` beside `transforms.py`.
2. Run the job again and confirm that row counts do not change.
3. Open the three notebooks in `labs/` from your workspace, under `.bundle/credit_limit_watch/free/files/labs`. Run one cell at a time.
4. Break something on purpose: insert a duplicate into silver, run `06`, and see the job stop before the report.
5. Do the exercises in `INTERVIEW.md`.

Unit tests (need Java): `pip install -r requirements-dev.txt`, then `pytest`

## Alert rules

- RED: utilisation is 90% or more
- AMBER: 75% to below 90%
- Early warning: not RED, but up 15 points or more in 7 days

## Stop or remove

Pause the schedules on the job pages. `databricks bundle destroy` removes the jobs but keeps the tables. To drop them too: `DROP SCHEMA workspace.credit_limit_watch CASCADE`. For an external volume, the files in S3 stay.
