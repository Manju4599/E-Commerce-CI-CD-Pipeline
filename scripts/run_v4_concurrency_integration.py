
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Lock
import tempfile
import uuid

from botocore.exceptions import ClientError

from src import silver_versioning


def cleanup_prefix(prefix):
    """Delete only objects created by this unique test run."""

    continuation_token = None

    while True:
        args = {
            "Bucket": silver_versioning.BUCKET_NAME,
            "Prefix": prefix,
        }

        if continuation_token:
            args["ContinuationToken"] = continuation_token

        response = silver_versioning.s3.list_objects_v2(**args)

        objects = [
            {"Key": item["Key"]}
            for item in response.get("Contents", [])
        ]

        if objects:
            silver_versioning.s3.delete_objects(
                Bucket=silver_versioning.BUCKET_NAME,
                Delete={"Objects": objects},
            )

        if not response.get("IsTruncated"):
            break

        continuation_token = response["NextContinuationToken"]


def main():
    run_id = uuid.uuid4().hex
    run_prefix = f"integration-tests-v4/concurrency/{run_id}"

    manifest_key = f"{run_prefix}/silver/orders/manifest.json"
    silver_prefix = f"{run_prefix}/silver/orders"

    actual_read = silver_versioning.read_silver_manifest_with_etag
    actual_write = silver_versioning.write_silver_manifest

    barrier = Barrier(2)
    state_lock = Lock()

    state = {
        "initial_reads": 0,
        "conflicts": 0,
    }

    print("Starting real Floci OCC concurrency test.")
    print(f"Isolated test prefix: {run_prefix}")

    try:
        with tempfile.TemporaryDirectory(
            prefix="v4_occ_"
        ) as temporary_directory:

            csv_path = Path(temporary_directory) / "orders.csv"

            # Both publishers use exactly the same artifact content.
            csv_path.write_text(
                "order_id,customer_id,order_date,amount\n"
                "101,1,2026-12-04,100\n",
                encoding="utf-8",
            )

            csv_hash = silver_versioning.calculate_sha256(
                csv_path
            )

            # Create a real initial CSV artifact.
            seed_csv_key = f"{silver_prefix}/orders_v001.csv"

            silver_versioning.upload_csv(
                csv_path,
                seed_csv_key,
            )

            initial_manifest = {
                "silver_version": 1,
                "file": seed_csv_key,
                "sha256": csv_hash,
                "last_processed_order_id": 100,
                "committed_batches": ["seed-batch"],
            }

            # Create the initial manifest using a real conditional write.
            actual_write(
                initial_manifest,
                manifest_key=manifest_key,
                create_only=True,
            )

            def synchronized_read(key):
                result = actual_read(key)

                with state_lock:
                    state["initial_reads"] += 1
                    should_wait = state["initial_reads"] <= 2

                if should_wait:
                    barrier.wait(timeout=30)

                return result

            def observed_write(
                manifest,
                manifest_key,
                expected_etag=None,
                create_only=False,
            ):
                try:
                    return actual_write(
                        manifest,
                        manifest_key=manifest_key,
                        expected_etag=expected_etag,
                        create_only=create_only,
                    )

                except ClientError as error:
                    code = error.response.get(
                        "Error", {}
                    ).get("Code")

                    if code in ("PreconditionFailed", "412"):
                        with state_lock:
                            state["conflicts"] += 1

                    raise

            # Replace only the publisher's function references.
            # Actual Floci reads and conditional writes remain enabled.
            silver_versioning.read_silver_manifest_with_etag = (
                synchronized_read
            )
            silver_versioning.write_silver_manifest = observed_write

            try:
                batch_a = [
                    {"batch_id": "concurrent-batch-A", "last_id": 101}
                ]

                batch_b = [
                    {"batch_id": "concurrent-batch-B", "last_id": 102}
                ]

                with ThreadPoolExecutor(max_workers=2) as executor:
                    future_a = executor.submit(
                        silver_versioning.publish_versioned_silver,
                        csv_path,
                        batch_a,
                        manifest_key,
                        silver_prefix,
                    )

                    future_b = executor.submit(
                        silver_versioning.publish_versioned_silver,
                        csv_path,
                        batch_b,
                        manifest_key,
                        silver_prefix,
                    )

                    result_a = future_a.result(timeout=180)
                    result_b = future_b.result(timeout=180)

            finally:
                silver_versioning.read_silver_manifest_with_etag = (
                    actual_read
                )
                silver_versioning.write_silver_manifest = actual_write

            final_manifest, final_etag = actual_read(manifest_key)

            assert final_manifest is not None
            assert final_etag is not None

            assert state["conflicts"] >= 1, (
                "Expected at least one stale ETag conflict."
            )

            assert set(final_manifest["committed_batches"]) == {
                "seed-batch",
                "concurrent-batch-A",
                "concurrent-batch-B",
            }

            assert final_manifest["silver_version"] == 3
            assert final_manifest["last_processed_order_id"] == 102

            assert result_a["committed_batches"]
            assert result_b["committed_batches"]

            print("\nPASS: Both publishers initially read the same manifest.")
            print("PASS: Floci rejected a stale conditional write.")
            print("PASS: Publisher retried using the latest ETag.")
            print("PASS: Both batch IDs survived.")
            print("PASS: Final Silver version is 3.")
            print("PASS: Final watermark is 102.")
            print(f"Observed 412 conflicts: {state['conflicts']}")

    finally:
        # Restore function references even if the test fails.
        silver_versioning.read_silver_manifest_with_etag = actual_read
        silver_versioning.write_silver_manifest = actual_write

        try:
            cleanup_prefix(run_prefix)
            print(f"\nCleaned up isolated prefix: {run_prefix}")
        except Exception as cleanup_error:
            print(
                "\nWARNING: Test cleanup failed. "
                f"Check only this prefix manually: {run_prefix}"
            )
            print(cleanup_error)

    print("\nReal Floci OCC concurrency test completed.")


if __name__ == "__main__":
    main()
