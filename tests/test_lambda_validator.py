import boto3
import pytest
from moto import mock_aws

from src import lambda_validator
from src.lambda_validator import (
    QUARANTINE_BUCKET,
    RAW_BUCKET,
    build_s3_event,
    validate_csv_bytes,
)

# Contrato independiente esperado para los CSV de Olist (desacoplado de src/)
ORDERS_CONTRACT_COLS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
]
ORDER_ITEMS_CONTRACT_COLS = [
    "order_id",
    "order_item_id",
    "product_id",
    "price",
    "freight_value",
]


def _make_csv_bytes(columns: list[str], rows: list[list[str]]) -> bytes:
    lines = [",".join(columns)]
    lines.extend(",".join(row) for row in rows)
    return ("\n".join(lines) + "\n").encode("utf-8")


@pytest.fixture
def mock_s3(monkeypatch: pytest.MonkeyPatch):
    """Emula S3 en memoria sin depender de moto_server ni credenciales locales."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=RAW_BUCKET)
        client.create_bucket(Bucket=QUARANTINE_BUCKET)
        monkeypatch.setattr(lambda_validator, "get_s3_client", lambda: client)
        yield client


def test_validate_csv_bytes_valid_orders() -> None:
    raw = _make_csv_bytes(
        ORDERS_CONTRACT_COLS,
        [
            ["v1"] * len(ORDERS_CONTRACT_COLS),
            ["v2"] * len(ORDERS_CONTRACT_COLS),
        ],
    )

    is_valid, reason, row_count = validate_csv_bytes(raw, "orders")

    assert is_valid is True
    assert row_count == 2
    assert isinstance(reason, str)


def test_validate_csv_bytes_empty_file() -> None:
    is_valid, reason, row_count = validate_csv_bytes(b"", "orders")

    assert is_valid is False
    assert "empty" in reason.lower()
    assert row_count == 0


def test_validate_csv_bytes_invalid_utf8() -> None:
    is_valid, reason, row_count = validate_csv_bytes(b"\xff\xfe\x00\x01", "orders")

    assert is_valid is False
    assert "utf" in reason.lower()
    assert row_count == 0


def test_validate_csv_bytes_header_only_zero_rows() -> None:
    raw = _make_csv_bytes(ORDERS_CONTRACT_COLS, [])

    is_valid, reason, row_count = validate_csv_bytes(raw, "orders")

    assert is_valid is False
    assert reason == "no_data_rows"
    assert row_count == 0


def test_validate_csv_bytes_missing_required_column() -> None:
    cols = [c for c in ORDER_ITEMS_CONTRACT_COLS if c != "price"]
    raw = _make_csv_bytes(cols, [["v1"] * len(cols)])

    is_valid, reason, _ = validate_csv_bytes(raw, "order_items")

    assert is_valid is False
    assert "missing_columns" in reason
    assert "price" in reason


def test_validate_csv_bytes_unknown_table() -> None:
    raw = _make_csv_bytes(["col_a"], [["1"]])

    is_valid, _, _ = validate_csv_bytes(raw, "unknown_table")

    assert is_valid is False


def test_lambda_handler_keeps_valid_file_in_raw(mock_s3) -> None:
    key = "orders/year=2018/month=01/orders.csv"
    raw = _make_csv_bytes(ORDERS_CONTRACT_COLS, [["v1"] * len(ORDERS_CONTRACT_COLS)])
    mock_s3.put_object(Bucket=RAW_BUCKET, Key=key, Body=raw)

    response = lambda_validator.lambda_handler(build_s3_event(RAW_BUCKET, key))

    assert response["statusCode"] == 200
    assert response["passed"] == 1
    assert response["quarantined"] == 0

    raw_objs = mock_s3.list_objects_v2(Bucket=RAW_BUCKET).get("Contents", [])
    quarantine_objs = mock_s3.list_objects_v2(Bucket=QUARANTINE_BUCKET).get(
        "Contents", []
    )
    assert [obj["Key"] for obj in raw_objs] == [key]
    assert quarantine_objs == []


def test_lambda_handler_routes_broken_file_to_quarantine(mock_s3) -> None:
    key = "order_items/year=2018/month=01/order_items.csv"
    cols = [c for c in ORDER_ITEMS_CONTRACT_COLS if c != "price"]
    raw = _make_csv_bytes(cols, [["v1"] * len(cols)])
    mock_s3.put_object(Bucket=RAW_BUCKET, Key=key, Body=raw)

    response = lambda_validator.lambda_handler(build_s3_event(RAW_BUCKET, key))

    assert response["statusCode"] == 422
    assert response["passed"] == 0
    assert response["quarantined"] == 1

    raw_objs = mock_s3.list_objects_v2(Bucket=RAW_BUCKET).get("Contents", [])
    assert raw_objs == []

    head = mock_s3.head_object(Bucket=QUARANTINE_BUCKET, Key=key)
    assert "price" in head["Metadata"]["quarantine-reason"]