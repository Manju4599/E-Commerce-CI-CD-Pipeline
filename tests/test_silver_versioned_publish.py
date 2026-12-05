
from pathlib import Path
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError

from src.silver_versioning import publish_versioned_silver

import hashlib
from io import BytesIO


def make_batch(batch_id="orders_109_110", last_id=110):
    return {
        "batch_id": batch_id,
        "first_id": last_id - 1,
        "last_id": last_id,
    }


def make_missing_object_error():
    return ClientError(
        {
            "Error": {
                "Code": "404",
                "Message": "Not Found",
            }
        },
        "HeadObject",
    )


def test_first_silver_publication_creates_v001(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    checksum = "a" * 64

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value=checksum,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(None,None)
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),    ],
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ) as mock_verify,
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 1
    assert result["file"] == "silver/orders/orders_v001.csv"
    assert result["sha256"] == checksum
    assert result["last_processed_order_id"] == 110
    assert result["committed_batches"] == ["orders_109_110"]
    assert result["parquet_file"] == ("silver/orders/orders_v001.parquet")
    assert len(result["parquet_sha256"]) == 64
    mock_parquet_upload.assert_called_once()

    mock_upload.assert_called_once_with(
        silver_file,
        "silver/orders/orders_v001.csv",
    )

    mock_verify.assert_called_once_with(result)
    mock_write.assert_called_once_with(
        result,
        manifest_key="silver/orders/manifest.json",
        create_only=True,
    )


def test_second_publication_creates_v002(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("updated data", encoding="utf-8")

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "a" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value="b" * 64,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),]
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ),
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 2
    assert result["file"] == "silver/orders/orders_v002.csv"
    assert result["last_processed_order_id"] == 110

    assert result["committed_batches"] == [
        "orders_107_108",
        "orders_109_110",
    ]
    mock_upload.assert_called_once_with(
        silver_file,
        "silver/orders/orders_v002.csv",
    )
    assert result["parquet_file"] == ("silver/orders/orders_v002.parquet")
    assert len(result["parquet_sha256"]) == 64
    mock_parquet_upload.assert_called_once()

    mock_write.assert_called_once_with(
        result,
        manifest_key="silver/orders/manifest.json",
        expected_etag='"test-etag-v1"',
    )


def test_existing_identical_orphaned_version_is_reused(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    checksum = "a" * 64

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "b" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value=checksum,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            return_value={
                "Metadata": {"sha256": checksum}
            },
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ) as mock_verify,
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 2

    mock_upload.assert_not_called()
    mock_parquet_upload.assert_not_called()
    mock_verify.assert_called_once_with(result)
    mock_write.assert_called_once_with(
        result,
        manifest_key="silver/orders/manifest.json",
        expected_etag='"test-etag-v1"',
    )
    

def test_existing_version_with_different_content_is_rejected(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("new data", encoding="utf-8")

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "b" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value="a" * 64,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            return_value={
                "Metadata": {"sha256": "c" * 64}
            },
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        with pytest.raises(
            RuntimeError,
            match="Immutable Silver version already exists",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

    mock_upload.assert_not_called()
    mock_write.assert_not_called()
    mock_parquet_upload.assert_not_called()


def test_checksum_verification_failure_prevents_manifest_update(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value="a" * 64,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(None,None)
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),]
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=False,
        ),
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        with pytest.raises(
            RuntimeError,
            match="Silver artifact verification failed",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

    mock_upload.assert_called_once()
    mock_write.assert_not_called()
    mock_parquet_upload.assert_called_once()

def test_csv_upload_failure_stops_silver_publication(tmp_path):
    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value="a" * 64,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(None,None)
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),
            ],
        ),
        patch(
            "src.silver_versioning.upload_csv",
            side_effect=RuntimeError("CSV upload failed"),
        ) as mock_upload,
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
        ) as mock_verify,
        patch(
            "src.silver_versioning.write_silver_manifest",
        ) as mock_write,
    ):
        with pytest.raises(RuntimeError, match="CSV upload failed"):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

    mock_upload.assert_called_once()
    mock_parquet_upload.assert_not_called()
    mock_verify.assert_not_called()
    mock_write.assert_not_called()


def test_parquet_upload_failure_retries_without_reuploading_csv(tmp_path):
    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text(
        "order_id,customer_id,order_date,amount\n"
        "109,1,2026-11-27,100\n",
        encoding="utf-8",
    )

    checksum = "a" * 64
    parquet_checksum = "b" * 64

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "c" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    existing_csv = {
        "Metadata": {"sha256": checksum}
    }

    csv_upload_calls = []
    parquet_upload_calls = []
    manifest_calls = []

    def fake_csv_upload(file_path, s3_key):
        csv_upload_calls.append(s3_key)

    def fake_parquet_upload(file_path, s3_key, content_type):
        parquet_upload_calls.append(s3_key)

        if len(parquet_upload_calls) == 1:
            raise RuntimeError("Parquet upload failed")

        return parquet_checksum

    def fake_write_manifest(manifest, **kwargs):
        manifest_calls.append(manifest)

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            side_effect=[checksum, parquet_checksum] * 2,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),
                existing_csv,
                make_missing_object_error(),
            ],
        ),
        patch(
            "src.silver_versioning.upload_csv",
            side_effect=fake_csv_upload,
        ),
        patch(
            "src.silver_versioning.upload_artifact",
            side_effect=fake_parquet_upload,
        ),
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ) as mock_verify,
        patch(
            "src.silver_versioning.write_silver_manifest",
            side_effect=fake_write_manifest,
        ),
    ):
        # First attempt: CSV succeeds, Parquet fails.
        with pytest.raises(
            RuntimeError,
            match="Parquet upload failed",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

        # Manifest must not be committed.
        assert manifest_calls == []

        # Second attempt: reuse CSV and upload Parquet.
        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 2

    assert csv_upload_calls == [
        "silver/orders/orders_v002.csv"
    ]

    assert parquet_upload_calls == [
        "silver/orders/orders_v002.parquet",
        "silver/orders/orders_v002.parquet",
    ]

    assert len(manifest_calls) == 1
    assert manifest_calls[0] == result
    assert mock_verify.call_count == 1


def test_parquet_timeout_after_storage_reuses_existing_object(tmp_path):
    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text(
        "order_id,customer_id,order_date,amount\n"
        "109,1,2026-11-27,100\n",
        encoding="utf-8",
    )

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "c" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    # Simulated objects actually stored in S3.
    stored_objects = {}

    csv_upload_calls = []
    parquet_upload_calls = []
    manifest_calls = []

    def store_object(file_path, s3_key):
        content = file_path.read_bytes()
        stored_objects[s3_key] = content

    def fake_head_object(Bucket, Key):
        if Key not in stored_objects:
            raise make_missing_object_error()

        return {
            "Metadata": {
                "sha256": hashlib.sha256(
                    stored_objects[Key]
                ).hexdigest()
            }
        }

    def fake_get_object(Bucket, Key):
        return {
            "Body": BytesIO(stored_objects[Key])
        }

    def fake_csv_upload(file_path, s3_key):
        csv_upload_calls.append(s3_key)
        store_object(file_path, s3_key)

    def fake_parquet_upload(file_path, s3_key, content_type):
        parquet_upload_calls.append(s3_key)

        # S3 stores the object before the client times out.
        store_object(file_path, s3_key)

        if len(parquet_upload_calls) == 1:
            raise TimeoutError(
                "Upload timed out after object storage"
            )

    def fake_write_manifest(manifest,**kwargs):
        manifest_calls.append(manifest)

    with (
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=fake_head_object,
        ),
        patch(
            "src.silver_versioning.s3.get_object",
            side_effect=fake_get_object,
        ),
        patch(
            "src.silver_versioning.upload_csv",
            side_effect=fake_csv_upload,
        ),
        patch(
            "src.silver_versioning.upload_artifact",
            side_effect=fake_parquet_upload,
        ),
        patch(
            "src.silver_versioning.write_silver_manifest",
            side_effect=fake_write_manifest,
        ),
    ):
        # First attempt: object is stored, but client reports timeout.
        with pytest.raises(
            TimeoutError,
            match="Upload timed out",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

        # Both artifacts exist, but the manifest is not committed.
        assert len(stored_objects) == 2
        assert manifest_calls == []

        # Retry: both existing objects should be reused.
        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 2

    assert csv_upload_calls == [
        "silver/orders/orders_v002.csv"
    ]

    assert parquet_upload_calls == [
        "silver/orders/orders_v002.parquet"
    ]

    assert len(manifest_calls) == 1
    assert manifest_calls[0] == result

    # Confirm that the manifest checksums match the stored bytes.
    assert result["sha256"] == hashlib.sha256(
        stored_objects[result["file"]]
    ).hexdigest()

    assert result["parquet_sha256"] == hashlib.sha256(
        stored_objects[result["parquet_file"]]
    ).hexdigest()

def test_manifest_write_failure_is_propagated(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value="a" * 64,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(None,None)
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),
            ],
        ),
        patch(
            "src.silver_versioning.upload_csv",
        ) as mock_upload,
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ),
        patch(
            "src.silver_versioning.write_silver_manifest",
            side_effect=RuntimeError("Manifest write failed"),
        ),
        patch(
            "src.silver_versioning.upload_artifact",
        ) as mock_parquet_upload,
    ):

        with pytest.raises(
            RuntimeError,
            match="Manifest write failed",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

    mock_upload.assert_called_once()
    mock_parquet_upload.assert_called_once()


def test_retry_reuses_orphaned_version_after_manifest_failure(tmp_path):

    silver_file = tmp_path / "orders_clean.csv"
    silver_file.write_text("test data", encoding="utf-8")

    checksum = "a" * 64

    current_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "b" * 64,
        "last_processed_order_id": 108,
        "committed_batches": ["orders_107_108"],
    }

    existing_object = {
        "Metadata": {"sha256": checksum}
    }

    upload_calls = []
    manifest_calls = []

    def fake_upload(file_path, s3_key):
        upload_calls.append(s3_key)

    def fake_write_manifest(manifest,**kwargs):
        manifest_calls.append(manifest)

        if len(manifest_calls) == 1:
            raise RuntimeError("Simulated manifest failure")
    parquet_upload_calls = []

    def fake_parquet_upload(file_path, s3_key, content_type):
        parquet_upload_calls.append(s3_key)
        return checksum

    with (
        patch(
            "src.silver_versioning.calculate_sha256",
            return_value=checksum,
        ),
        patch(
            "src.silver_versioning.read_silver_manifest_with_etag",
            return_value=(current_manifest, '"test-etag-v1"'),
        ),
        patch(
            "src.silver_versioning.s3.head_object",
            side_effect=[
                make_missing_object_error(),
                make_missing_object_error(),
                existing_object,
                existing_object,
            ],
        ),
        patch(
            "src.silver_versioning.upload_csv",
            side_effect=fake_upload,
        ),
        patch(
            "src.silver_versioning.verify_silver_artifact",
            return_value=True,
        ) as mock_verify,
        patch(
            "src.silver_versioning.write_silver_manifest",
            side_effect=fake_write_manifest,
        ),
        patch(
            "src.silver_versioning.upload_artifact",
            side_effect=fake_parquet_upload,
        ),
    ):

        # First attempt: upload succeeds, manifest fails.
        with pytest.raises(
            RuntimeError,
            match="Simulated manifest failure",
        ):
            publish_versioned_silver(
                silver_file,
                [make_batch()],
            )

        assert len(upload_calls) == 1

        # Second attempt: existing artifact is reused.
        result = publish_versioned_silver(
            silver_file,
            [make_batch()],
        )

    assert result["silver_version"] == 2

    assert result["file"] == (
        "silver/orders/orders_v002.csv"
    )

    assert "orders_109_110" in result["committed_batches"]

    # Only the first attempt uploads.
    assert upload_calls == ["silver/orders/orders_v002.csv"]

    # Manifest writing is attempted twice.
    assert len(manifest_calls) == 2

    # Both attempts verify the artifact before manifest publication.
    assert mock_verify.call_count == 2

    assert manifest_calls[1] == result
    
    assert parquet_upload_calls == ["silver/orders/orders_v002.parquet"]
