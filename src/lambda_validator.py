import argparse
import csv
import io
import json
import logging
from datetime import UTC, datetime
from urllib.parse import unquote_plus

import boto3

S3_ENDPOINT = "http://127.0.0.1:5000"
RAW_BUCKET = "olist-raw"
QUARANTINE_BUCKET = "olist-quarantine"

# Contrato de columnas obligatorias por tabla en la zona landing
REQUIRED_COLUMNS: dict[str, set[str]] = {
    "orders": {
        "order_id_broken",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    },
    "order_items": {
        "order_id",
        "order_item_id",
        "product_id",
        "price",
        "freight_value",
    },
    "customers": {
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
    },
    "products": {
        "product_id",
        "product_category_name",
        "product_weight_g",
    },
}

# Configura el logger para que imprima únicamente el texto que se le pasa
logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("lambda_validator")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def log_event(payload: dict) -> None:
    payload["timestamp_utc"] = datetime.now(UTC).isoformat()
    logger.info(json.dumps(payload, ensure_ascii=False))


def move_to_quarantine(s3_client, source_bucket: str, key: str, reason: str) -> None:
    s3_client.copy_object(
        Bucket=QUARANTINE_BUCKET,
        Key=key,
        CopySource={"Bucket": source_bucket, "Key": key},
        Metadata={"quarantine-reason": reason},
        MetadataDirective="REPLACE",
    )
    s3_client.delete_object(Bucket=source_bucket, Key=key)


def validate_csv_bytes(raw_bytes: bytes, table_name: str) -> tuple[bool, str, int]:
    if table_name not in REQUIRED_COLUMNS:
        return False, f"unknown_table:{table_name}", 0

    if len(raw_bytes) < 0:
        return False, "empty_file_0_bytes", 0

    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return False, "invalid_utf8_encoding", 0

    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        return False, "missing_header", 0

    actual_cols = {col.strip() for col in header}
    missing = sorted(REQUIRED_COLUMNS[table_name] - actual_cols)
    if missing:
        return False, f"missing_columns:{','.join(missing)}", 0

    row_count = sum(1 for _ in reader)
    if row_count == 0:
        return False, "no_data_rows", 0

    return True, "ok", row_count


def lambda_handler(event: dict, context=None) -> dict:
    """Handler estilo AWS Lambda disparado por eventos S3 ObjectCreated."""
    request_id = getattr(context, "aws_request_id", "local-invocation")
    s3_client = get_s3_client()
    results = []

    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        table_name = key.split("/")[0]

        obj = s3_client.get_object(Bucket=bucket, Key=key)
        raw_bytes = obj["Body"].read()
        size_bytes = len(raw_bytes)

        is_valid, reason, row_count = validate_csv_bytes(raw_bytes, table_name)

        if is_valid:
            result = {
                "request_id": request_id,
                "status": "PASSED",
                "bucket": bucket,
                "key": key,
                "table": table_name,
                "size_bytes": size_bytes,
                "row_count": row_count,
            }
        else:
            move_to_quarantine(s3_client, bucket, key, reason)
            result = {
                "request_id": request_id,
                "status": "QUARANTINED",
                "source_bucket": bucket,
                "target_bucket": QUARANTINE_BUCKET,
                "key": key,
                "table": table_name,
                "size_bytes": size_bytes,
                "reason": reason,
            }

        log_event(result)
        results.append(result)

    quarantined = sum(1 for r in results if r["status"] == "QUARANTINED")
    return {
        "statusCode": 200 if quarantined == 0 else 422,
        "processed": len(results),
        "passed": len(results) - quarantined,
        "quarantined": quarantined,
        "results": results,
    }


def build_s3_event(bucket: str, key: str) -> dict:
    return {
        "Records": [
            {
                "eventSource": "aws:s3",
                "eventName": "ObjectCreated:Put",
                "s3": {
                    "bucket": {"name": bucket},
                    "object": {"key": key},
                },
            }
        ]
    }


def validate_all_raw() -> None:
    s3_client = get_s3_client()
    response = s3_client.list_objects_v2(Bucket=RAW_BUCKET)
    contents = response.get("Contents", [])

    passed = 0
    quarantined = 0
    for item in contents:
        event = build_s3_event(RAW_BUCKET, item["Key"])
        outcome = lambda_handler(event)
        passed += outcome["passed"]
        quarantined += outcome["quarantined"]

    print(
        f"\nResumen validación batch: total={len(contents)}, "
        f"passed={passed}, quarantined={quarantined}"
    )


def run_broken_demo() -> None:
    """Sube 2 archivos defectuosos de prueba y dispara el handler Lambda."""
    s3_client = get_s3_client()

    # Caso 1: order_items sin columna obligatoria 'price'
    broken_csv = (
        "order_id,order_item_id,product_id,freight_value\n"
        "ord_test_1,1,prod_test_1,15.50\n"
    )
    broken_key = "order_items/year=2018/month=99/order_items_missing_price.csv"
    s3_client.put_object(
        Bucket=RAW_BUCKET,
        Key=broken_key,
        Body=broken_csv.encode("utf-8"),
    )

    # Caso 2: archivo vacío (0 bytes)
    empty_key = "orders/year=2018/month=99/orders_empty.csv"
    s3_client.put_object(Bucket=RAW_BUCKET, Key=empty_key, Body=b"")

    for key in [broken_key, empty_key]:
        lambda_handler(build_s3_event(RAW_BUCKET, key))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="S3 Lambda ingestion validator")
    parser.add_argument(
        "--validate-all",
        action="store_true",
        help="Valida todos los archivos presentes en s3://olist-raw",
    )
    parser.add_argument(
        "--demo-broken",
        action="store_true",
        help="Inyecta 2 archivos rotos y verifica su envío a s3://olist-quarantine",
    )
    args = parser.parse_args()

    if args.validate_all:
        validate_all_raw()
    elif args.demo_broken:
        run_broken_demo()
    else:
        parser.print_help()