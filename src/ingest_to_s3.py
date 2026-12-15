import time
from pathlib import Path

import boto3
import pandas as pd
from botocore.exceptions import ClientError

RAW_DIR = Path("data/raw_source")
BATCHES_DIR = Path("data/batches")
S3_ENDPOINT = "http://127.0.0.1:5000"
RAW_BUCKET = "olist-raw"
QUARANTINE_BUCKET = "olist-quarantine"

# Ventana de 6 meses: carga inicial (ene-feb) + 4 lotes incrementales mensuales
BATCHES = [
    ("2018", "02", "2018-01-01", "2018-03-01"),
    ("2018", "03", "2018-03-01", "2018-04-01"),
    ("2018", "04", "2018-04-01", "2018-05-01"),
    ("2018", "05", "2018-05-01", "2018-06-01"),
    ("2018", "06", "2018-06-01", "2018-07-01"),
]


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def ensure_bucket_exists(s3_client, bucket_name: str) -> None:
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError:
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"Bucket creado: s3://{bucket_name}")


def load_source_tables() -> dict[str, pd.DataFrame]:
    return {
        "orders": pd.read_csv(RAW_DIR / "olist_orders_dataset.csv"),
        "order_items": pd.read_csv(RAW_DIR / "olist_order_items_dataset.csv"),
        "customers": pd.read_csv(RAW_DIR / "olist_customers_dataset.csv"),
        "products": pd.read_csv(RAW_DIR / "olist_products_dataset.csv"),
    }


def slice_batch(
    tables: dict[str, pd.DataFrame],
    purchase_ts: pd.Series,
    start_date: str,
    end_date: str,
) -> dict[str, pd.DataFrame]:
    mask = (purchase_ts >= start_date) & (purchase_ts < end_date)
    batch_orders = tables["orders"].loc[mask]

    order_ids = batch_orders["order_id"]
    customer_ids = batch_orders["customer_id"]

    batch_items = tables["order_items"].loc[
        tables["order_items"]["order_id"].isin(order_ids)
    ]
    batch_customers = tables["customers"].loc[
        tables["customers"]["customer_id"].isin(customer_ids)
    ]
    product_ids = batch_items["product_id"]
    batch_products = tables["products"].loc[
        tables["products"]["product_id"].isin(product_ids)
    ]

    return {
        "orders": batch_orders,
        "order_items": batch_items,
        "customers": batch_customers,
        "products": batch_products,
    }


def run_ingestion() -> None:
    start_time = time.perf_counter()
    s3_client = get_s3_client()

    ensure_bucket_exists(s3_client, RAW_BUCKET)
    ensure_bucket_exists(s3_client, QUARANTINE_BUCKET)

    tables = load_source_tables()
    purchase_ts = pd.to_datetime(tables["orders"]["order_purchase_timestamp"])

    totals = {name: 0 for name in tables}

    for year, month, start_date, end_date in BATCHES:
        batch_data = slice_batch(tables, purchase_ts, start_date, end_date)
        counts_str = []

        for table_name, df in batch_data.items():
            local_dir = BATCHES_DIR / table_name / f"year={year}" / f"month={month}"
            local_dir.mkdir(parents=True, exist_ok=True)
            local_file = local_dir / f"{table_name}.csv"
            df.to_csv(local_file, index=False)

            s3_key = f"{table_name}/year={year}/month={month}/{table_name}.csv"
            s3_client.upload_file(str(local_file), RAW_BUCKET, s3_key)

            row_count = len(df)
            totals[table_name] += row_count
            counts_str.append(f"{table_name}={row_count}")

        summary = ", ".join(counts_str)
        print(f"Lote {year}-{month} ({start_date} a {end_date}): {summary}")
        
    elapsed = time.perf_counter() - start_time
    print("\nTotales ingestados en la ventana de 6 meses:")
    for table_name, total in totals.items():
        print(f"  - {table_name}: {total:,} filas")
    print(f"Tiempo total de particionado y carga a S3: {elapsed:.2f} segundos")


if __name__ == "__main__":
    run_ingestion()