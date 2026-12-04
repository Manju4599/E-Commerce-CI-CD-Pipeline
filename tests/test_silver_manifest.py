
import json
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError

from src.silver_manifest import (
    read_silver_manifest,
    write_silver_manifest,
    read_silver_manifest_with_etag,
    MANIFEST_KEY,
    BUCKET_NAME,
)


@pytest.fixture
def sample_manifest():
    return {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "a" * 64,
        "last_processed_order_id": 112,
        "committed_batches": [
            "orders_109_109",
            "orders_110_112",
        ],
    }


def test_read_existing_manifest(sample_manifest):

    response = {
        "Body": type(
            "MockBody",
            (),
            {
                "read": lambda self: json.dumps(
                    sample_manifest
                ).encode("utf-8")
            },
        )(),
        "ETag": '"test-etag-123"',
    }

    with patch(
        "src.silver_manifest.s3.get_object",
        return_value=response,
    ) as mock_get:

        result = read_silver_manifest()

        manifest, etag = read_silver_manifest_with_etag()

    assert result == sample_manifest
    assert manifest == sample_manifest
    assert etag == '"test-etag-123"'

    assert mock_get.call_count == 2
    mock_get.assert_any_call(
        Bucket=BUCKET_NAME,
        Key=MANIFEST_KEY,
    )


def test_read_missing_manifest():

    error = ClientError(
        {
            "Error": {
                "Code": "NoSuchKey",
                "Message": "Not found",
            }
        },
        "GetObject",
    )

    with patch(
        "src.silver_manifest.s3.get_object",
        side_effect=error,
    ):

        result = read_silver_manifest()

    assert result is None


def test_write_manifest(sample_manifest):

    with patch(
        "src.silver_manifest.s3.put_object"
    ) as mock_put:

        write_silver_manifest(
            sample_manifest,
            create_only = True
                              )

    mock_put.assert_called_once()

    call_args = mock_put.call_args.kwargs

    assert call_args["Bucket"] == BUCKET_NAME
    assert call_args["Key"] == MANIFEST_KEY
    assert call_args["ContentType"] == "application/json"

    uploaded_manifest = json.loads(
        call_args["Body"].decode("utf-8")
    )

    assert uploaded_manifest == sample_manifest


def test_write_manifest_rejects_missing_fields():

    invalid_manifest = {
        "silver_version": 1,
    }

    with pytest.raises(
        ValueError,
        match="Missing manifest fields",
    ):
        write_silver_manifest(invalid_manifest)


def test_read_manifest_propagates_unexpected_s3_error():

    error = ClientError(
        {
            "Error": {
                "Code": "AccessDenied",
                "Message": "Access denied",
            }
        },
        "GetObject",
    )

    with patch(
        "src.silver_manifest.s3.get_object",
        side_effect=error,
    ):

        with pytest.raises(ClientError):
            read_silver_manifest()


import pytest
from botocore.exceptions import ClientError

from src.silver_manifest import read_silver_manifest


def make_client_error(code, status):
    return ClientError(
        {
            "Error": {
                "Code": code,
                "Message": "Simulated S3 error",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status,
            },
        },
        "GetObject",
    )


@pytest.mark.parametrize(
    "code,status",
    [
        ("NoSuchKey", 404),
        ("404", 404),
        ("NotFound", 404),
    ],
)
def test_missing_manifest_returns_none(monkeypatch, code, status):
    def fake_get_object(**kwargs):
        raise make_client_error(code, status)

    monkeypatch.setattr(
        "src.silver_manifest.s3.get_object",
        fake_get_object,
    )

    assert read_silver_manifest("test/manifest.json") is None


@pytest.mark.parametrize(
    "code,status",
    [
        ("AccessDenied", 403),
        ("InternalError", 500),
        ("SlowDown", 503),
        ("NoSuchBucket", 404),
    ],
)
def test_unexpected_s3_errors_propagate(monkeypatch, code, status):
    def fake_get_object(**kwargs):
        raise make_client_error(code, status)

    monkeypatch.setattr(
        "src.silver_manifest.s3.get_object",
        fake_get_object,
    )

    with pytest.raises(ClientError):
        read_silver_manifest("test/manifest.json")


def test_read_manifest_rejects_invalid_json():
    response = {
        "Body": type(
            "MockBody",
            (),
            {"read": lambda self: b"{invalid json"},
        )()
    }

    with patch(
        "src.silver_manifest.s3.get_object",
        return_value=response,
    ):
        with pytest.raises(ValueError):
            read_silver_manifest()


@pytest.mark.parametrize(
    "field,value",
    [
        ("silver_version", "latest"),
        ("silver_version", True),
        ("silver_version", 0),
        ("file", ""),
        ("file", None),
        ("sha256", "invalid"),
        ("last_processed_order_id", True),
        ("last_processed_order_id", -1),
        ("committed_batches", "orders_109_109"),
        ("committed_batches", [None]),
    ],
)

def test_read_manifest_rejects_invalid_fields(
    sample_manifest, field, value
):
    invalid_manifest = sample_manifest.copy()
    invalid_manifest[field] = value

    response = {
        "Body": type(
            "MockBody",
            (),
            {
                "read": lambda self: json.dumps(
                    invalid_manifest
                ).encode("utf-8")
            },
        )()
    }

    with patch(
        "src.silver_manifest.s3.get_object",
        return_value=response,
    ):
        with pytest.raises(ValueError):
            read_silver_manifest()


def test_read_manifest_rejects_incomplete_parquet_metadata(
    sample_manifest,
):
    sample_manifest["parquet_file"] = (
        "silver/orders/orders_v001.parquet"
    )

    response = {
        "Body": type(
            "MockBody",
            (),
            {
                "read": lambda self: json.dumps(
                    sample_manifest
                ).encode("utf-8")
            },
        )()
    }

    with patch(
        "src.silver_manifest.s3.get_object",
        return_value=response,
    ):
        with pytest.raises(ValueError):
            read_silver_manifest()

