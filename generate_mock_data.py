"""
scripts/generate_mock_data.py
------------------------------
Generates realistic mock transaction data for local testing.

Usage:
    python scripts/generate_mock_data.py                      # 10,000 rows, yesterday
    python scripts/generate_mock_data.py --rows 100000        # 100K rows
    python scripts/generate_mock_data.py --date 2024-01-15    # specific date
    python scripts/generate_mock_data.py --upload             # upload to S3 after generating
"""

import argparse
import csv
import os
import random
import string
import uuid
from datetime import date, timedelta

# ─────────────────────────────────────────────
# Reference Data
# ─────────────────────────────────────────────

CATEGORIES = ["Electronics", "Clothing", "Home & Kitchen", "Books", "Sports", "Toys", "Beauty", "Automotive"]

REGIONS = ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL"]

PRODUCTS = {
    "Electronics":    [("ELEC-001", 250.0, 180.0), ("ELEC-002", 999.0, 750.0), ("ELEC-003", 49.99, 25.0)],
    "Clothing":       [("CLTH-001", 39.99, 12.0),  ("CLTH-002", 89.99, 30.0),  ("CLTH-003", 19.99, 8.0)],
    "Home & Kitchen": [("HOME-001", 59.99, 20.0),  ("HOME-002", 129.99, 55.0), ("HOME-003", 24.99, 9.0)],
    "Books":          [("BOOK-001", 14.99, 5.0),   ("BOOK-002", 29.99, 10.0),  ("BOOK-003", 9.99, 3.0)],
    "Sports":         [("SPRT-001", 79.99, 35.0),  ("SPRT-002", 149.99, 70.0), ("SPRT-003", 34.99, 14.0)],
    "Toys":           [("TOYS-001", 24.99, 10.0),  ("TOYS-002", 49.99, 20.0),  ("TOYS-003", 12.99, 5.0)],
    "Beauty":         [("BEAU-001", 19.99, 6.0),   ("BEAU-002", 39.99, 14.0),  ("BEAU-003", 9.99, 3.5)],
    "Automotive":     [("AUTO-001", 199.99, 90.0), ("AUTO-002", 49.99, 22.0),  ("AUTO-003", 29.99, 12.0)],
}


def generate_transaction(transaction_date: str) -> dict:
    category = random.choice(CATEGORIES)
    product_id, base_sell, base_cost = random.choice(PRODUCTS[category])

    # Add some price variance (±10%)
    selling_price = round(base_sell * random.uniform(0.9, 1.1), 2)
    cost_price = round(base_cost * random.uniform(0.95, 1.05), 2)
    quantity = random.randint(1, 10)
    shipping_cost = round(random.uniform(0.0, 15.0), 2)
    discount = round(random.uniform(0.0, selling_price * 0.2), 2)  # up to 20% discount

    # Inject ~5% loss-making transactions (realistic)
    if random.random() < 0.05:
        cost_price = selling_price * random.uniform(1.05, 1.5)

    return {
        "transaction_id":   str(uuid.uuid4()),
        "order_id":         f"ORD-{''.join(random.choices(string.digits, k=8))}",
        "product_id":       product_id,
        "category":         category,
        "quantity":         quantity,
        "selling_price":    selling_price,
        "cost_price":       round(cost_price, 2),
        "shipping_cost":    shipping_cost,
        "discount":         discount,
        "transaction_date": transaction_date,
        "region":           random.choice(REGIONS),
    }


def generate_dataset(num_rows: int, transaction_date: str, output_path: str):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    fieldnames = [
        "transaction_id", "order_id", "product_id", "category",
        "quantity", "selling_price", "cost_price", "shipping_cost",
        "discount", "transaction_date", "region"
    ]
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for _ in range(num_rows):
            writer.writerow(generate_transaction(transaction_date))

    print(f"Generated {num_rows:,} rows → {output_path}")


def upload_to_s3(local_path: str, bucket: str, transaction_date: str):
    import boto3
    s3 = boto3.client("s3")
    s3_key = f"raw/transactions/transaction_date={transaction_date}/transactions.csv"
    s3.upload_file(local_path, bucket, s3_key)
    print(f"Uploaded to s3://{bucket}/{s3_key}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate mock transaction data")
    parser.add_argument("--rows",   type=int, default=10_000, help="Number of rows")
    parser.add_argument("--date",   type=str, default="",     help="YYYY-MM-DD (default: yesterday)")
    parser.add_argument("--upload", action="store_true",      help="Upload to S3 after generating")
    parser.add_argument("--bucket", type=str, default="your-profit-intelligence-bucket")
    args = parser.parse_args()

    batch_date = args.date or (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
    output_path = f"data/mock_transactions_{batch_date}.csv"

    generate_dataset(args.rows, batch_date, output_path)

    if args.upload:
        upload_to_s3(output_path, args.bucket, batch_date)
