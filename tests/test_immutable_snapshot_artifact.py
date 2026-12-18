
import io

import pytest
from botocore.exceptions import ClientError

from src import s3_ingestion


def make_client_error(code):
    return ClientError(
        {
            "Error": {
                "Code": code,
                "Message": "Simulated S3 response",
            }
        },
        "TestOperation",
    )


class FakeS3:
    def __init__(self, existing_data=None, put_error=None):
        self.existing_data = existing_data
        self.put_error = put_error
        self.put_calls = []

    def head_object(self, **kwargs):
        if self.existing_data is None:
            raise make_client_error("404")

        return {"ETag": '"existing-etag"'}

    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)

        if self.put_error:
            raise self.put_error

        self.existing_data = kwargs["Body"]

    def get_object(self, **kwargs):
        if self.existing_data is None:
            raise make_client_error("404")

        return {"Body": io.BytesIO(self.existing_data)}


def test_missing_artifact_is_created(tmp_path, monkeypatch):
    artifact = tmp_path / "orders.csv"
    artifact.write_bytes(b"order_id,amount\n101,1500\n")

    fake_s3 = FakeS3()

    monkeypatch.setattr(s3_ingestion, "s3", fake_s3)

    result = s3_ingestion.upload_immutable_snapshot_artifact(
        artifact,
        "silver/snapshots/snapshot_test/orders.csv",
        "text/csv",
    )

    assert result == s3_ingestion.calculate_sha256(artifact)
    assert len(fake_s3.put_calls) == 1
    assert fake_s3.put_calls[0]["IfNoneMatch"] == "*"


def test_identical_existing_artifact_is_reused(
    tmp_path,
    monkeypatch,
):
    content = b"order_id,amount\n101,1500\n"

    artifact = tmp_path / "orders.csv"
    artifact.write_bytes(content)

    fake_s3 = FakeS3(existing_data=content)

    monkeypatch.setattr(s3_ingestion, "s3", fake_s3)

    s3_ingestion.upload_immutable_snapshot_artifact(
        artifact,
        "silver/snapshots/snapshot_test/orders.csv",
        "text/csv",
    )

    assert fake_s3.put_calls == []


def test_different_existing_artifact_is_rejected(
    tmp_path,
    monkeypatch,
):
    artifact = tmp_path / "orders.csv"
    artifact.write_bytes(b"new content")

    fake_s3 = FakeS3(existing_data=b"old content")

    monkeypatch.setattr(s3_ingestion, "s3", fake_s3)

    with pytest.raises(
        RuntimeError,
        match="Immutable snapshot artifact conflict",
    ):
        s3_ingestion.upload_immutable_snapshot_artifact(
            artifact,
            "silver/snapshots/snapshot_test/orders.csv",
            "text/csv",
        )

    assert fake_s3.put_calls == []


def test_concurrent_identical_creation_is_reused(
    tmp_path,
    monkeypatch,
):
    content = b"order_id,amount\n101,1500\n"

    artifact = tmp_path / "orders.csv"
    artifact.write_bytes(content)

    fake_s3 = FakeS3(
        put_error=make_client_error("412")
    )

    def concurrent_winner(**kwargs):
        fake_s3.existing_data = content

    original_put = fake_s3.put_object

    def simulate_race(**kwargs):
        fake_s3.put_calls.append(kwargs)
        concurrent_winner()
        raise make_client_error("412")

    fake_s3.put_object = simulate_race

    monkeypatch.setattr(s3_ingestion, "s3", fake_s3)

    s3_ingestion.upload_immutable_snapshot_artifact(
        artifact,
        "silver/snapshots/snapshot_test/orders.csv",
        "text/csv",
    )

    assert len(fake_s3.put_calls) == 1


def test_conditional_conflict_retries_and_succeeds(
    tmp_path,
    monkeypatch,
):
    artifact = tmp_path / "orders.csv"
    artifact.write_bytes(b"order_id,amount\n101,1500\n")

    fake_s3 = FakeS3()
    original_put = fake_s3.put_object
    attempts = {"count": 0}

    def transient_conflict(**kwargs):
        attempts["count"] += 1

        if attempts["count"] == 1:
            raise make_client_error("409")

        return original_put(**kwargs)

    fake_s3.put_object = transient_conflict
    monkeypatch.setattr(s3_ingestion, "s3", fake_s3)

    result = s3_ingestion.upload_immutable_snapshot_artifact(
        artifact,
        "silver/snapshots/snapshot_test/orders.csv",
        "text/csv",
    )

    assert attempts["count"] == 2
    assert result == s3_ingestion.calculate_sha256(artifact)
    assert fake_s3.existing_data == artifact.read_bytes()
