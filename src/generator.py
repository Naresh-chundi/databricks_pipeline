"""Creates fake bank files. The same date always produces the same data."""
import csv
import json
import math
import random
import sys
from datetime import date, timedelta
from pathlib import Path

CUSTOMERS = 20


def _base_limit(i):
    return 100_000 + (i * 37 % 10) * 50_000


def _balance(i, day):
    """Target balance: moves in a slow wave between about 20% and 100% of the base limit."""
    wave = math.sin(day.toordinal() / (5 + i % 4) + i)
    return _base_limit(i) * (0.60 + 0.38 * wave)


def customer_rows(day):
    for i in range(1, CUSTOMERS + 1):
        # A customer's limit and rating change every few days, which gives SCD2 some history.
        reduced = (day.toordinal() // 5 + i) % 6 == 0
        yield {
            "customer_id": f"C{i:03d}",
            "customer_name": f"Customer {i:03d}",
            "segment": ["RETAIL", "SME", "CORPORATE"][i % 3],
            "risk_rating": "HIGH" if reduced else ["LOW", "MEDIUM"][i % 2],
            "credit_limit": round(_base_limit(i) * (0.8 if reduced else 1.0), 2),
            "snapshot_date": day.isoformat(),
        }


def transaction_rows(day, first_day):
    rng = random.Random(day.toordinal())
    rows = []

    def add(cust, kind, amount, on=day):
        rows.append({
            "txn_id": f"T{day:%Y%m%d}{len(rows):04d}",
            "customer_id": cust,
            "txn_type": kind,
            "amount": round(amount, 2),
            "txn_ts": f"{on.isoformat()} {rng.randint(8, 19):02d}:{rng.randint(0, 59):02d}:00",
        })

    for i in range(1, CUSTOMERS + 1):
        change = _balance(i, day) - (0 if first_day else _balance(i, day - timedelta(days=1)))
        if abs(change) >= 0.01:
            add(f"C{i:03d}", "DRAW" if change > 0 else "REPAY", abs(change))

    # Deliberate problems for the pipeline to handle
    if not first_day:
        add("C005", "DRAW", 500, on=day - timedelta(days=1))  # arrives one day late
    add(None, "DRAW", 1000)                                   # no customer
    add("C002", "DRAW", -50)                                  # negative amount
    add("C003", "UNKNOWN", 75)                                # invalid type
    rows.append(dict(rows[0]))                                # exact duplicate
    return rows


def generate(landing, end, history_days):
    """Write any missing files from (end - history_days + 1) to end. Returns the dates written."""
    landing = Path(landing)
    cust_dir, txn_dir = landing / "customers", landing / "transactions"
    cust_dir.mkdir(parents=True, exist_ok=True)
    txn_dir.mkdir(parents=True, exist_ok=True)

    existing = sorted(p.stem for p in txn_dir.glob("*.json"))
    if existing:
        # Continue from the last file, so a missed day leaves no gap.
        day = date.fromisoformat(existing[-1]) + timedelta(days=1)
    else:
        day = end - timedelta(days=history_days - 1)

    written, first_day = [], not existing
    while day <= end:
        with open(cust_dir / f"{day}.csv", "w", newline="") as f:
            rows = list(customer_rows(day))
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        with open(txn_dir / f"{day}.json", "w") as f:
            f.write("\n".join(json.dumps(r) for r in transaction_rows(day, first_day)))
        written.append(day.isoformat())
        first_day = False
        day += timedelta(days=1)
    return written


if __name__ == "__main__":
    # python src/generator.py sample_raw   -> 14 days of files to upload to S3
    print(generate(sys.argv[1], date.today(), history_days=14))
