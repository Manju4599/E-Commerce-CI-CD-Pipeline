
import json
from botocore.exceptions import ClientError
from src.s3_ingestion import s3, BUCKET_NAME
import re

MANIFEST_KEY = "silver/orders/manifest.json"

def validate_silver_manifest(manifest):
    """Validate the structure and types of a Silver manifest."""

    if not isinstance(manifest, dict):
        raise ValueError("Silver manifest must be a JSON object")

    required_fields = {
        "silver_version",
        "file",
        "sha256",
        "last_processed_order_id",
        "committed_batches",
    }

    missing_fields = required_fields - manifest.keys()

    if missing_fields:
        raise ValueError(
            f"Missing manifest fields: {missing_fields}"
        )

    version = manifest["silver_version"]

    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version <= 0
    ):
        raise ValueError(
            "silver_version must be a positive integer"
        )

    if (
        not isinstance(manifest["file"], str)
        or not manifest["file"].strip()
    ):
        raise ValueError("file must be a non-empty string")

    checksum = manifest["sha256"]

    if (
        not isinstance(checksum, str)
        or not re.fullmatch(r"[0-9a-fA-F]{64}", checksum)
    ):
        raise ValueError(
            "sha256 must contain exactly 64 hexadecimal characters"
        )

    watermark = manifest["last_processed_order_id"]

    if (
        not isinstance(watermark, int)
        or isinstance(watermark, bool)
        or watermark < 0
    ):
        raise ValueError(
            "last_processed_order_id must be a non-negative integer"
        )

    batches = manifest["committed_batches"]

    if (
        not isinstance(batches, list)
        or any(
            not isinstance(batch, str) or not batch.strip()
            for batch in batches
        )
    ):
        raise ValueError(
            "committed_batches must be a list of non-empty strings"
        )

    parquet_file = manifest.get("parquet_file")
    parquet_sha256 = manifest.get("parquet_sha256")

    if (parquet_file is None) != (parquet_sha256 is None):
        raise ValueError(
            "parquet_file and parquet_sha256 must be provided together"
        )

    if parquet_file is not None:
        if (
            not isinstance(parquet_file, str)
            or not parquet_file.strip()
        ):
            raise ValueError(
                "parquet_file must be a non-empty string"
            )

        if (
            not isinstance(parquet_sha256, str)
            or not re.fullmatch(
                r"[0-9a-fA-F]{64}",
                parquet_sha256,
            )
        ):
            raise ValueError(
                "parquet_sha256 must contain exactly 64 hexadecimal characters"
            )

    return manifest


def read_silver_manifest_with_etag(
    manifest_key: str = MANIFEST_KEY,
):
    """Read and validate the manifest, returning its ETag."""

    try:
        response = s3.get_object(
            Bucket=BUCKET_NAME,
            Key=manifest_key,
        )

    except ClientError as error:
        error_code = error.response.get(
            "Error", {}
        ).get("Code")

        if error_code in ("NoSuchKey", "404", "NotFound"):
            return None, None

        raise

    manifest_content = response["Body"].read()

    manifest = json.loads(
        manifest_content.decode("utf-8")
    )

    validate_silver_manifest(manifest)

    etag = response.get("ETag")

    if not etag:
        raise RuntimeError(
            "S3 did not return an ETag for the Silver manifest"
        )

    return manifest, etag


def read_silver_manifest(
    manifest_key: str = MANIFEST_KEY,
):
    """Backward-compatible manifest reader."""

    manifest, _ = read_silver_manifest_with_etag(
        manifest_key
    )

    return manifest


def write_silver_manifest(
    manifest,
    manifest_key: str = MANIFEST_KEY,
    expected_etag=None,
    create_only=False,
):
    """Write a manifest using an optimistic concurrency condition."""

    validate_silver_manifest(manifest)

    if expected_etag is not None and create_only:
        raise ValueError(
            "Cannot use expected_etag and create_only together"
        )

    if expected_etag is None and not create_only:
        raise ValueError(
            "Manifest writes require an ETag or create_only=True"
        )

    put_args = {
        "Bucket": BUCKET_NAME,
        "Key": manifest_key,
        "Body": json.dumps(
            manifest,
            indent=4,
        ).encode("utf-8"),
        "ContentType": "application/json",
    }

    if create_only:
        put_args["IfNoneMatch"] = "*"
    else:
        put_args["IfMatch"] = expected_etag

    return s3.put_object(**put_args)
