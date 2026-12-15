import boto3
import pandas as pd
import pytest
from moto import mock_aws

from src.ingest_to_s3 import ensure_bucket_exists, slice_batch


def test_slice_batch_half_open_interval_and_referential_integrity() -> None:
    orders = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "customer_id": ["c1", "c2", "c3"],
            "order_purchase_timestamp": [
                "2018-01-01 00:00:00",  # límite inferior: INCLUIDO
                "2018-01-15 12:30:00",  # dentro del rango: INCLUIDO
                "2018-02-01 00:00:00",  # límite superior: EXCLUIDO
            ],
        }
    )
    order_items = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "order_item_id": [1, 1, 1],
            "product_id": ["p1", "p2", "p3"],
        }
    )
    customers = pd.DataFrame(
        {
            "customer_id": ["c1", "c2", "c3", "c_unused"],
            "customer_state": ["SP", "RJ", "MG", "BA"],
        }
    )
    products = pd.DataFrame(
        {
            "product_id": ["p1", "p2", "p3", "p_unused"],
            "product_category_name": ["a", "b", "c", "d"],
        }
    )

    tables = {
        "orders": orders,
        "order_items": order_items,
        "customers": customers,
        "products": products,
    }
    purchase_ts = pd.to_datetime(orders["order_purchase_timestamp"])

    sliced = slice_batch(tables, purchase_ts, "2018-01-01", "2018-02-01")

    assert list(sliced["orders"]["order_id"]) == ["o1", "o2"]
    assert list(sliced["order_items"]["order_id"]) == ["o1", "o2"]
    assert list(sliced["customers"]["customer_id"]) == ["c1", "c2"]
    assert list(sliced["products"]["product_id"]) == ["p1", "p2"]


def test_ensure_bucket_exists_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        ensure_bucket_exists(client, "olist-ci-test")
        ensure_bucket_exists(client, "olist-ci-test")

        buckets = [b["Name"] for b in client.list_buckets()["Buckets"]]
        assert "olist-ci-test" in buckets