# Interview guide

## 60-second pitch

"I built a daily credit limit monitoring pipeline on Databricks as a personal project, using generated data. Auto Loader picks up new files from an S3 landing location, through a Unity Catalog volume, into bronze. Silver validates and deduplicates transactions, sends bad rows to quarantine, and keeps customer limit history as SCD Type 2. Gold calculates daily utilisation using the limit that applied on that day, and flags customers who are rising fast. Every step is safe to re-run, quality checks stop bad data before the report is published, and I deploy it as code with a bundle."

Only say S3 if you ran Option B. If you used Free Edition, say "a landing volume, designed to switch to S3".

Say plainly that it is a personal project with a small dataset. Be ready to explain what you would change at scale.

## Questions you should expect

**What happens if the job runs twice?**
Nothing changes. Auto Loader's checkpoint skips files it has loaded. The transaction MERGE only inserts new IDs. SCD2 finds no changes. Gold replaces the same dates.

**Why not just append in silver?**
A retry, or a file sent twice, would double-count money.

**Why remove duplicates before MERGE if MERGE is on the key?**
The key only protects against rows already in the target. Two copies in the same batch would both be inserted. For a MERGE that updates, Delta raises an error when several source rows match one target row.

**How does SCD2 work in one MERGE?**
A changed customer is staged twice. The row with the real key closes the old version. The row with a NULL key matches nothing, so it is inserted as the new version.

**What is a point-in-time join, and why use it?**
It joins on `business_date >= effective_from AND business_date < effective_to`. Using today's limit would rewrite past utilisation whenever a limit changes.

**How do you handle late data?**
Gold rebuilds the last 3 days on each run. Data later than that needs a wider rebuild. A better version finds the affected dates from the new silver rows.

**Why write quarantine before silver?**
The next run starts from the latest ingestion time in silver. If silver moved first and quarantine then failed, those bad rows could be skipped.

**Auto Loader or a plain file read?**
A plain read lists and reads every file each time, or you track files yourself. Auto Loader records what it has processed and can handle new columns.

**What happens if a new column arrives?**
By default the stream records the new column and stops. The restart succeeds, which is why the bronze task has one retry.

**How does Delta give ACID on S3?**
Data files are immutable. Each commit adds an entry to the transaction log. Readers see only committed versions, and conflicting writers are detected (optimistic concurrency).

**What would you change for 1 billion rows a day?**

- Stop recalculating balances from the first day. Start from yesterday's gold balance and add new transactions.
- Tune clustering, and check skew and shuffle in the query profile.
- Load only changed customers instead of full snapshots.

**How does Databricks get access to S3?**
A storage credential holds an IAM role. An external location joins that credential to an S3 path. An external volume then gives the path a Unity Catalog name, so users need no AWS keys.

**Why not put the column mask on the customer table itself?**
The pipeline reads that table. If its owner is not in the allowed group, it would read `*****`, see every name as changed, and write wrong history. The mask is on the final report, which nothing reads back.

**What does the change data feed give you?**
The exact rows that were inserted, updated or deleted between versions. Here it feeds an audit table without comparing full snapshots.

**What did you tune, and why?**
Clustering by date and a date condition in the MERGE, so that Delta skips files. A broadcast join for the small customer table, to avoid a shuffle. Weekly `OPTIMIZE` for small files.

**What is the risk of the date condition in your MERGE?**
If the same transaction came back with a different, later date, it could be inserted twice. The duplicate check would catch it.

## Known weaknesses (know these before they ask)

- Gold recalculates every balance on each run. Fine for 20 customers, not for millions.
- SCD2 ignores a snapshot older than the latest change it has applied.
- Invalid customer rows are dropped, not quarantined.
- Quality checks run after gold is written. The report is protected, but anyone who reads gold directly could see bad rows.
- The report is replaced and then filled, so a reader could briefly see it empty.

## The same design on AWS

| This project | AWS equivalent |
|---|---|
| Volume over the landing files | S3, with IAM policies |
| Auto Loader | Glue job bookmarks, or S3 events with SQS |
| Notebook tasks | Glue jobs or EMR |
| Delta tables | Iceberg or Delta on S3 |
| Unity Catalog | Glue Data Catalog and Lake Formation |
| Job workflow | Step Functions or MWAA (Airflow) |
| Bundle | CDK, CloudFormation or Terraform |

## Practice without Copilot

Delete the function body, write it again yourself, then run `pytest`.

1. `latest_per_key` (easy: a window function)
2. `validate_transactions` (easy: casts and `when`)
3. `daily_exposure` (medium: date spine, running total, point-in-time join)
4. `stage_scd2` (hard: the NULL key trick)

Then fix the weaknesses:

5. Quarantine invalid customer rows.
6. Build gold incrementally from the previous day's balance.
7. Rebuild only the dates affected by late transactions.
8. Rebuild bronze and silver as a Lakeflow pipeline, and compare the two.
