import logging
import boto3
import hashlib
import json
from pathlib import Path
from botocore.exceptions import ClientError
from botocore.config import Config
from config.settings import S3_MAX_ATTEMPTS
from config.settings import (
    PROJECT_ROOT,
    RAW_DIR,
    PROCESSED_DIR,
    S3_BUCKET_NAME,
    AWS_ENDPOINT_URL,
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    AWS_DEFAULT_REGION,
)

from src.file_integrity import calculate_sha256

logger = logging.getLogger(__name__)

# Preserve existing names used by other modules and tests.
BUCKET_NAME = S3_BUCKET_NAME

# Centralized S3 client configuration.
s3 = boto3.client(
    "s3",
    endpoint_url=AWS_ENDPOINT_URL,
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    region_name=AWS_DEFAULT_REGION,
    config=Config(
        retries={
            "mode": "standard",
            "total_max_attempts": S3_MAX_ATTEMPTS,
        }
    ),
)



def upload_csv(file_path: Path, s3_key: str):
    """Upload a CSV only when its content has changed."""

    if not file_path.is_file():
        raise FileNotFoundError(f"CSV file not found: {file_path}")

    local_hash = calculate_sha256(file_path)

    # Check whether the object already exists in S3.
    try:
        existing = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=s3_key,
        )
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code", "")

        # A missing object is expected on its first upload.
        if error_code not in ("404", "NoSuchKey", "NotFound"):
            raise

        existing = None

    # Skip uploading if the saved hash matches the local file.
    if (
        existing is not None
        and existing.get("Metadata", {}).get("sha256") == local_hash
    ):
        logger.info(
            "Skipping unchanged file: s3://%s/%s",
            BUCKET_NAME,
            s3_key,
        )
        return

    # Upload changed or previously unseen content.
    s3.upload_file(
        str(file_path),
        BUCKET_NAME,
        s3_key,
        ExtraArgs={
            "ContentType": "text/csv",
            "Metadata": {"sha256": local_hash},
        },
    )

    # Verify the uploaded object.
    result = s3.head_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
    )

    saved_hash = result.get("Metadata", {}).get("sha256")

    if saved_hash != local_hash:
        raise RuntimeError(
            f"SHA-256 metadata verification failed for {s3_key}"
        )

    logger.info(
        "Uploaded %s to s3://%s/%s (%s bytes)",
        file_path.name,
        BUCKET_NAME,
        s3_key,
        result["ContentLength"],
    )

def download_csv(s3_key: str, destination_path: Path):
    """Download a CSV from S3 and verify its SHA-256 checksum."""

    import tempfile

    # Retrieve expected checksum from S3 metadata.
    try:
        response = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=s3_key,
        )

    except ClientError as error:
        raise RuntimeError(
            f"Unable to find S3 object: {s3_key}"
        ) from error

    expected_hash = response.get(
        "Metadata", {}
    ).get("sha256")

    if not expected_hash:
        raise RuntimeError(
            f"SHA-256 metadata missing for {s3_key}"
        )

    # Reuse an existing local file only if its checksum matches.
    if destination_path.is_file():

        local_hash = calculate_sha256(destination_path)

        if local_hash == expected_hash:
            logger.info(
                "Using verified local Bronze file: %s",
                destination_path,
            )
            return destination_path

        logger.warning(
            "Local Bronze checksum mismatch: %s",
            destination_path,
        )
    destination_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temp_path = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=destination_path.parent,
            prefix=".bronze_",
            suffix=".tmp",
            delete=False,
        ) as temp_file:
            temp_path = Path(temp_file.name)

        s3.download_file(
            BUCKET_NAME,
            s3_key,
            str(temp_path),
        )

        downloaded_hash = calculate_sha256(temp_path)

        if downloaded_hash != expected_hash:
            raise RuntimeError(
                f"SHA-256 verification failed for {s3_key}"
            )

        # Publish only after successful verification.
        temp_path.replace(destination_path)

        logger.info(
            "Downloaded and verified Bronze file: %s",
            destination_path,
        )

        return destination_path

    finally:
        if temp_path is not None and temp_path.exists():
            temp_path.unlink()

def upload_bronze_files():
    """Upload every extracted CSV file to the Bronze layer."""

    files = sorted(RAW_DIR.glob("*.csv"))

    if not files:
        raise FileNotFoundError(
            f"No extracted CSV files found in {RAW_DIR}"
        )

    for file_path in files:
        s3_key = f"bronze/{file_path.stem}/{file_path.name}"
        upload_csv(file_path, s3_key)


def upload_silver_orders():
    """Upload the transformed orders CSV to the Silver layer."""

    clean_orders = PROCESSED_DIR / "orders_clean.csv"

    upload_csv(
        clean_orders,
        "silver/orders/orders_clean.csv",
    )

def upload_artifact(file_path, s3_key, content_type):
    """
    Upload a file to S3 with SHA-256 metadata.

    Supports different artifact formats such as CSV and Parquet.
    """
    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Artifact not found: {file_path}"
        )

    local_hash = calculate_sha256(file_path)

    s3.upload_file(
        str(file_path),
        BUCKET_NAME,
        s3_key,
        ExtraArgs={
            "ContentType": content_type,
            "Metadata": {"sha256": local_hash},
        },
    )

    response = s3.head_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
    )

    saved_hash = response.get(
        "Metadata", {}
    ).get("sha256")

    if saved_hash != local_hash:
        raise RuntimeError(
            f"Artifact checksum verification failed: {s3_key}"
        )

    return local_hash


def upload_immutable_snapshot_artifact(
    file_path,
    s3_key,
    content_type,
):
    """Create an immutable snapshot artifact or reuse identical content."""

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Snapshot artifact not found: {file_path}"
        )

    local_hash = calculate_sha256(file_path)

    def verify_existing_object():
        response = s3.get_object(
            Bucket=BUCKET_NAME,
            Key=s3_key,
        )

        body = response["Body"]

        try:

            remote_hash = hashlib.sha256()

            while True:
                chunk = body.read(8192)

                if not chunk:
                    break

                remote_hash.update(chunk)
        finally:
            body.close()

        if remote_hash.hexdigest() != local_hash:
            raise RuntimeError(
                f"Immutable snapshot artifact conflict: {s3_key}"
            )

    try:
        s3.head_object(
            Bucket=BUCKET_NAME,
            Key=s3_key,
        )

    except ClientError as error:
        error_code = error.response.get(
            "Error", {}
        ).get("Code", "")

        if error_code not in ("404", "NoSuchKey", "NotFound"):
            raise

    else:
        verify_existing_object()
        logger.info("Reusing immutable snapshot artifact: %s", s3_key)
        return local_hash

    max_conflict_retries = 3

    for attempt in range(max_conflict_retries + 1):
        try:
            s3.put_object(
                Bucket=BUCKET_NAME,
                Key=s3_key,
                Body=file_path.read_bytes(),
                ContentType=content_type,
                Metadata={"sha256": local_hash},
                IfNoneMatch="*",
            )

        except ClientError as error:
            error_code = error.response.get(
                "Error", {}
            ).get("Code", "")

            # Another publisher successfully created the object.
            if error_code in ("412", "PreconditionFailed"):
                verify_existing_object()

                logger.info(
                    "Reusing concurrently created snapshot artifact: %s",
                    s3_key,
                )
                break

            # A conflicting operation occurred. Retry the PUT.
            if error_code in ("409", "ConditionalRequestConflict"):
                if attempt == max_conflict_retries:
                    raise

                logger.warning(
                    "Conditional upload conflict for %s. "
                    "Retrying attempt %d/%d.",
                    s3_key,
                    attempt + 1,
                    max_conflict_retries,
                )
                continue

            raise

        else:
            verify_existing_object()
            break

    return local_hash


def upload_silver_snapshot():
    """
    Upload all four files from the current local Silver snapshot.
    Publish the S3 CURRENT pointer only after all files upload successfully.
    """

    processed_dir = PROCESSED_DIR
    current_file = processed_dir / "CURRENT.json"

    if not current_file.is_file():
        raise FileNotFoundError(
            "Silver CURRENT.json pointer not found"
        )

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

    required_files = {
        "customers_clean.csv",
        "orders_clean.csv",
        "products_clean.csv",
        "order_items_clean.csv",
    }

    if not isinstance(files, dict) or set(files) != required_files:
        raise ValueError("Invalid Silver snapshot manifest")

    snapshot_dir = processed_dir / "snapshots" / snapshot_id

    if not snapshot_dir.is_dir():
        raise FileNotFoundError("Silver snapshot directory not found")

    # Verify and upload all four immutable snapshot artifacts.
    for filename in sorted(required_files):
        file_path = snapshot_dir / filename
        expected_hash = files[filename]

        if not file_path.is_file():
            raise FileNotFoundError(
                f"Silver snapshot file missing: {filename}"
            )

        if (
            not isinstance(expected_hash, str)
            or len(expected_hash) != 64
            or any(c not in "0123456789abcdef" for c in expected_hash)
        ):
            raise ValueError(
                f"Invalid checksum metadata: {filename}"
            )

        actual_hash = calculate_sha256(file_path)

        if actual_hash != expected_hash:
            raise ValueError(
                f"Silver snapshot checksum mismatch: {filename}"
            )

        s3_key = (
            f"silver/snapshots/{snapshot_id}/{filename}"
        )

        upload_immutable_snapshot_artifact(
            file_path,
            s3_key,
            "text/csv",
        )

    # Publish the pointer only after every artifact succeeds.

    # Read the current remote pointer and capture its ETag.
    pointer_key = "silver/CURRENT.json"

    try:
        existing_pointer = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=pointer_key,
        )
        expected_etag = existing_pointer["ETag"]

    except ClientError as error:
        error_code = error.response.get(
            "Error", {}
        ).get("Code", "")

        if error_code not in ("404", "NoSuchKey", "NotFound"):
            raise

        expected_etag = None

    # Publish only if the pointer has not changed since our read.
    put_args = {
        "Bucket": BUCKET_NAME,
        "Key": pointer_key,
        "Body": current_file.read_bytes(),
        "ContentType": "application/json",
    }

    if expected_etag is None:
        put_args["IfNoneMatch"] = "*"
    else:
        put_args["IfMatch"] = expected_etag

    s3.put_object(**put_args)


    logger.info(
        "Silver snapshot uploaded successfully: %s",
        snapshot_id,
    )

    return snapshot_id
