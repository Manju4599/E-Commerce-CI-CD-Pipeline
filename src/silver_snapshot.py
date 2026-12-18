
import hashlib
import json
import os
import shutil
import tempfile
import uuid

from pathlib import Path

import pandas as pd


REQUIRED_FILES = {
    "customers_clean.csv",
    "orders_clean.csv",
    "products_clean.csv",
    "order_items_clean.csv",
}


def calculate_sha256(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def publish_silver_snapshot(silver_outputs, processed_dir):
    processed_dir = Path(processed_dir)

    if set(silver_outputs) != REQUIRED_FILES:
        raise ValueError(
            "Silver snapshot must contain exactly four required datasets"
        )

    for filename, dataframe in silver_outputs.items():
        if not isinstance(dataframe, pd.DataFrame):
            raise TypeError(
                f"{filename} must contain a pandas DataFrame"
            )

    snapshots_dir = processed_dir / "snapshots"
    snapshots_dir.mkdir(parents=True, exist_ok=True)

    snapshot_id = f"snapshot_{uuid.uuid4().hex}"
    staging_dir = Path(
        tempfile.mkdtemp(
            prefix=".staging_",
            dir=snapshots_dir,
        )
    )

    final_dir = snapshots_dir / snapshot_id
    snapshot_published = False

    try:
        file_checksums = {}

        # 1. Write every dataset into the staging directory.
        for filename, dataframe in silver_outputs.items():
            file_path = staging_dir / filename
            dataframe.to_csv(file_path, index=False)

            file_checksums[filename] = calculate_sha256(
                file_path
            )

        # 2. Verify every written file.
        for filename, expected_hash in file_checksums.items():
            actual_hash = calculate_sha256(
                staging_dir / filename
            )

            if actual_hash != expected_hash:
                raise ValueError(
                    f"Checksum verification failed: {filename}"
                )

        # 3. Publish the immutable snapshot directory.
        staging_dir.rename(final_dir)
        snapshot_published = True

        # 4. Prepare the new current pointer.
        manifest = {
            "snapshot_id": snapshot_id,
            "files": file_checksums,
        }

        pointer_fd, pointer_temp_name = tempfile.mkstemp(
            prefix=".CURRENT_",
            suffix=".tmp",
            dir=processed_dir,
        )
        pointer_temp = Path(pointer_temp_name)

        try:
            with os.fdopen(
                pointer_fd,
                "w",
                encoding="utf-8",
            ) as pointer_file:
                json.dump(
                    manifest,
                    pointer_file,
                    indent=4,
                )
                pointer_file.flush()
                os.fsync(pointer_file.fileno())

            # 5. Commit: atomically replace CURRENT.json.
            pointer_temp.replace(processed_dir / "CURRENT.json")

        finally:
            if pointer_temp.exists():
                pointer_temp.unlink()

        return manifest

    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir)

        # If pointer publication fails, the completed snapshot
        # remains unreferenced. The previous CURRENT.json is untouched.

def load_current_silver_snapshot(processed_dir):
    processed_dir = Path(processed_dir)
    current_file = processed_dir / "CURRENT.json"

    # Read the pointer exactly once for a consistent snapshot.
    with open(current_file, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    snapshot_id = manifest.get("snapshot_id")
    files = manifest.get("files")

    if (
        not isinstance(snapshot_id, str)
        or not snapshot_id.startswith("snapshot_")
        or Path(snapshot_id).name != snapshot_id
    ):
        raise ValueError("Invalid Silver snapshot ID")

    if not isinstance(files, dict) or set(files) != REQUIRED_FILES:
        raise ValueError("Invalid Silver snapshot file manifest")

    snapshot_dir = processed_dir / "snapshots" / snapshot_id

    if not snapshot_dir.is_dir():
        raise FileNotFoundError("Silver snapshot directory not found")

    datasets = {}

    for filename in sorted(REQUIRED_FILES):
        expected_hash = files[filename]

        if (
            not isinstance(expected_hash, str)
            or len(expected_hash) != 64
            or any(c not in "0123456789abcdef" for c in expected_hash)
        ):
            raise ValueError(f"Invalid checksum metadata: {filename}")

        file_path = snapshot_dir / filename

        if not file_path.is_file():
            raise FileNotFoundError(
                f"Silver snapshot file missing: {filename}"
            )

        actual_hash = calculate_sha256(file_path)

        if actual_hash != expected_hash:
            raise ValueError(
                f"Silver snapshot checksum verification failed: {filename}"
            )

        datasets[filename] = pd.read_csv(file_path)

    return (
        datasets["customers_clean.csv"],
        datasets["orders_clean.csv"],
        datasets["products_clean.csv"],
        datasets["order_items_clean.csv"],
    )
