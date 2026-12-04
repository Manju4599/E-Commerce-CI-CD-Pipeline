
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from threading import Barrier, Lock

import pytest
from botocore.exceptions import ClientError

from src import silver_versioning


def test_two_publishers_preserve_both_batches_after_manifest_race(
    tmp_path, monkeypatch
):
    csv_file = tmp_path / "orders_clean.csv"
    csv_file.write_text(
        "order_id,customer_id,order_date,amount\n"
        "101,1,2026-12-04,100\n",
        encoding="utf-8",
    )

    initial_manifest = {
        "silver_version": 1,
        "file": "silver/orders/orders_v001.csv",
        "sha256": "a" * 64,
        "parquet_file": "silver/orders/orders_v001.parquet",
        "parquet_sha256": "b" * 64,
        "last_processed_order_id": 100,
        "committed_batches": ["seed-batch"],
    }

    state = {
        "manifest": deepcopy(initial_manifest),
        "etag": '"etag-1"',
        "read_count": 0,
        "successful_writes": 0,
        "conflicts": 0,
    }

    state_lock = Lock()
    initial_reads_barrier = Barrier(2)

    def fake_read_manifest(manifest_key):
        with state_lock:
            snapshot = (
                deepcopy(state["manifest"]),
                state["etag"],
            )
            state["read_count"] += 1
            is_initial_read = state["read_count"] <= 2

        # Force both publishers to read the same initial ETag
        # before either publisher can commit.
        if is_initial_read:
            initial_reads_barrier.wait(timeout=10)

        return snapshot

    def fake_write_manifest(
        manifest,
        manifest_key,
        expected_etag=None,
        create_only=False,
    ):
        with state_lock:
            if create_only:
                raise AssertionError(
                    "This test starts with an existing manifest"
                )

            if expected_etag != state["etag"]:
                state["conflicts"] += 1
                raise ClientError(
                    {
                        "Error": {
                            "Code": "PreconditionFailed",
                            "Message": "ETag does not match",
                        }
                    },
                    "PutObject",
                )

            state["manifest"] = deepcopy(manifest)
            state["successful_writes"] += 1
            state["etag"] = (
                f'"etag-{state["successful_writes"] + 1}"'
            )

    def fake_write_parquet(dataframe, output_path):
        Path(output_path).write_bytes(b"test-parquet-content")

    monkeypatch.setattr(
        silver_versioning,
        "read_silver_manifest_with_etag",
        fake_read_manifest,
    )
    monkeypatch.setattr(
        silver_versioning,
        "write_silver_manifest",
        fake_write_manifest,
    )
    monkeypatch.setattr(
        silver_versioning,
        "write_parquet_atomically",
        fake_write_parquet,
    )
    monkeypatch.setattr(
        silver_versioning,
        "_ensure_immutable_artifact",
        lambda **kwargs: None,
    )
    monkeypatch.setattr(
        silver_versioning,
        "verify_silver_artifact",
        lambda manifest: True,
    )

    batch_a = [{"batch_id": "batch-A", "last_id": 101}]
    batch_b = [{"batch_id": "batch-B", "last_id": 102}]

    with ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(
            silver_versioning.publish_versioned_silver,
            csv_file,
            batch_a,
        )
        future_b = executor.submit(
            silver_versioning.publish_versioned_silver,
            csv_file,
            batch_b,
        )

        result_a = future_a.result(timeout=20)
        result_b = future_b.result(timeout=20)

    final_manifest = state["manifest"]

    assert state["conflicts"] == 1
    assert state["successful_writes"] == 2

    assert set(final_manifest["committed_batches"]) == {
        "seed-batch",
        "batch-A",
        "batch-B",
    }

    assert final_manifest["silver_version"] == 3
    assert final_manifest["last_processed_order_id"] == 102

    assert result_a["committed_batches"]
    assert result_b["committed_batches"]
