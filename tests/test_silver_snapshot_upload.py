
import json

import pandas as pd
import pytest

from src.silver_snapshot import publish_silver_snapshot
from src import s3_ingestion
from botocore.exceptions import ClientError

def sample_outputs():
    return {
        "customers_clean.csv": pd.DataFrame({
            "customer_id": [1],
            "name": ["A"],
            "city": ["Chennai"],
            "age": [25],
        }),
        "orders_clean.csv": pd.DataFrame({
            "order_id": [101],
            "customer_id": [1],
            "order_date": ["2026-10-01"],
            "amount": [1500.00],
        }),
        "products_clean.csv": pd.DataFrame({
            "product_id": [1],
            "product_name": ["Laptop"],
            "price": [55000.00],
            "stock": [8],
        }),
        "order_items_clean.csv": pd.DataFrame({
            "order_item_id": [1],
            "order_id": [101],
            "product_id": [1],
            "quantity": [1],
            "unit_price": [55000.00],
        }),
    }


def test_snapshot_upload_publishes_pointer_last(tmp_path, monkeypatch):
    publish_silver_snapshot(sample_outputs(), tmp_path)

    events = []

    def fake_upload_artifact(file_path, s3_key, content_type):
        events.append(("artifact", s3_key))
        return "verified"

    def fake_head_object(**kwargs):
        events.append(("head", kwargs["Key"]))
        return {"ETag": '"old-etag"'}

    def fake_put_object(**kwargs):
        events.append(("pointer", kwargs["Key"]))
        assert kwargs["IfMatch"] == '"old-etag"'
        assert "IfNoneMatch" not in kwargs

    monkeypatch.setattr(
        s3_ingestion,
        "upload_immutable_snapshot_artifact",
        fake_upload_artifact,
    )
    monkeypatch.setattr(
        s3_ingestion.s3,
        "head_object",
        fake_head_object,
    )
    monkeypatch.setattr(
        s3_ingestion.s3,
        "put_object",
        fake_put_object,
    )
    monkeypatch.setattr(
        s3_ingestion,
        "PROCESSED_DIR",
        tmp_path,
    )

    s3_ingestion.upload_silver_snapshot()

    artifact_events = [
        event for event in events if event[0] == "artifact"
    ]

    assert len(artifact_events) == 4
    assert all(
        key.startswith("silver/snapshots/")
        for _, key in artifact_events
    )

    assert events[-1] == ("pointer", "silver/CURRENT.json")

def test_snapshot_upload_does_not_publish_pointer_on_failure(
    tmp_path,
    monkeypatch,
):
    publish_silver_snapshot(sample_outputs(), tmp_path)

    uploaded = []

    def failing_upload_artifact(file_path, s3_key, content_type):
        uploaded.append(s3_key)

        if len(uploaded) == 2:
            raise RuntimeError("Simulated S3 failure")

        return "verified"

    monkeypatch.setattr(
        s3_ingestion,
        "upload_immutable_snapshot_artifact",
        failing_upload_artifact,
    )
    monkeypatch.setattr(
        s3_ingestion,
        "PROCESSED_DIR",
        tmp_path,
    )

    with pytest.raises(RuntimeError, match="Simulated S3 failure"):
        s3_ingestion.upload_silver_snapshot()

    assert "silver/CURRENT.json" not in uploaded
def test_snapshot_upload_creates_pointer_conditionally(
    tmp_path,
    monkeypatch,
):
    publish_silver_snapshot(sample_outputs(), tmp_path)

    def fake_upload_artifact(*args, **kwargs):
        return "verified"

    def missing_pointer(**kwargs):
        raise ClientError(
            {
                "Error": {
                    "Code": "404",
                    "Message": "Not Found",
                }
            },
            "HeadObject",
        )

    captured = {}

    def fake_put_object(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(
        s3_ingestion,
        "upload_immutable_snapshot_artifact",
        fake_upload_artifact,
    )
    monkeypatch.setattr(
        s3_ingestion.s3,
        "head_object",
        missing_pointer,
    )
    monkeypatch.setattr(
        s3_ingestion.s3,
        "put_object",
        fake_put_object,
    )
    monkeypatch.setattr(
        s3_ingestion,
        "PROCESSED_DIR",
        tmp_path,
    )

    s3_ingestion.upload_silver_snapshot()

    assert captured["IfNoneMatch"] == "*"
    assert "IfMatch" not in captured