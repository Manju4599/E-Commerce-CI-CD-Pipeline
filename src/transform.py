import logging
import tempfile
from pathlib import Path
import numpy as np
import pandas as pd
from src.silver_snapshot import publish_silver_snapshot

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


def validate_orders(df):
    df = df.copy()
    required_columns = {
        "order_id", "customer_id", "order_date", "amount"
    }

    missing_columns = required_columns - set(df.columns)
    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    if df["order_id"].isna().any():
        raise ValueError("Found missing order IDs")

    if df["order_id"].duplicated().any():
        raise ValueError("Found duplicate order IDs")

    if df["customer_id"].isna().any():
        raise ValueError("Found missing customer IDs")

    if df["amount"].isna().any():
        raise ValueError("Found missing order amounts")

    if (df["amount"] < 0).any():
        raise ValueError("Found negative order amounts")

    df["order_date"] = pd.to_datetime(
        df["order_date"],
        errors="raise",
    )

    return df


def validate_customer_references(orders, customers):
    valid_customer_ids = set(customers["customer_id"])

    invalid_orders = orders[
        ~orders["customer_id"].isin(valid_customer_ids)
    ]

    if not invalid_orders.empty:
        raise ValueError(
            f"Found {len(invalid_orders)} orders "
            "referencing nonexistent customers"
        )

    logger.info("Customer reference validation passed")


def validate_customers(df):
    df = df.copy()
    required_columns = {
        "customer_id", "name", "city", "age"
    }

    missing_columns = required_columns - set(df.columns)
    if missing_columns:
        raise ValueError(
            f"Customer columns missing: {missing_columns}"
        )

    if df["customer_id"].isna().any():
        raise ValueError("Found missing customer IDs")

    if df["customer_id"].duplicated().any():
        raise ValueError("Found duplicate customer IDs")

    if df[["name", "city", "age"]].isna().any().any():
        raise ValueError("Found missing customer details")

    df["age"] = pd.to_numeric(df["age"], errors="raise")

    if (df["age"] < 0).any():
        raise ValueError("Found negative customer ages")

    logger.info("Customer validation passed: %d rows", len(df))
    return df


def validate_products(df):
    df = df.copy()
    required_columns = {
        "product_id", "product_name", "price", "stock"
    }

    missing_columns = required_columns - set(df.columns)
    if missing_columns:
        raise ValueError(
            f"Product columns missing: {missing_columns}"
        )

    if df["product_id"].isna().any():
        raise ValueError("Found missing product IDs")

    if df["product_id"].duplicated().any():
        raise ValueError("Found duplicate product IDs")

    if df[["product_name", "price", "stock"]].isna().any().any():
        raise ValueError("Found missing product details")

    df["price"] = pd.to_numeric(df["price"], errors="raise")
    df["stock"] = pd.to_numeric(df["stock"], errors="raise")

    if (df["price"] <= 0).any():
        raise ValueError("Found non-positive product prices")

    if (df["stock"] < 0).any():
        raise ValueError("Found negative product stock")

    logger.info("Product validation passed: %d rows", len(df))
    return df


def validate_order_items(df):
    df = df.copy()
    required_columns = {
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
    }

    missing_columns = required_columns - set(df.columns)
    if missing_columns:
        raise ValueError(
            f"Order-item columns missing: {missing_columns}"
        )

    if df["order_item_id"].isna().any():
        raise ValueError("Found missing order-item IDs")

    if df["order_item_id"].duplicated().any():
        raise ValueError("Found duplicate order-item IDs")

    if df[["order_id", "product_id", "quantity", "unit_price"]].isna().any().any():
        raise ValueError("Found missing order-item details")

    df["quantity"] = pd.to_numeric(df["quantity"], errors="raise")
    df["unit_price"] = pd.to_numeric(
        df["unit_price"],
        errors="raise",
    )

    numeric_columns = ["quantity", "unit_price"]

    for column in numeric_columns:
        if not np.isfinite(df[column]).all():
            raise ValueError(
                f"Found non-finite values in order-item column: {column}"
            )

    if (df["quantity"] % 1 != 0).any():
        raise ValueError("Found fractional item quantities")

    if (df["quantity"] <= 0).any():
        raise ValueError("Found non-positive item quantities")

    if (df["unit_price"] <= 0).any():
        raise ValueError("Found non-positive item prices")

    logger.info("Order-item validation passed: %d rows", len(df))
    return df


def validate_order_item_references(order_items, orders, products):
    valid_order_ids = set(orders["order_id"])
    valid_product_ids = set(products["product_id"])

    invalid_orders = order_items[
        ~order_items["order_id"].isin(valid_order_ids)
    ]

    invalid_products = order_items[
        ~order_items["product_id"].isin(valid_product_ids)
    ]

    if not invalid_orders.empty:
        raise ValueError(
            f"Found {len(invalid_orders)} order items "
            "referencing nonexistent orders"
        )

    if not invalid_products.empty:
        raise ValueError(
            f"Found {len(invalid_products)} order items "
            "referencing nonexistent products"
        )

    logger.info("Order-item reference validation passed")


def load_validated_incremental_batch(
    batch_file,
    customers_file=None,
):
    batch_file = Path(batch_file)

    if not batch_file.exists():
        raise FileNotFoundError(
            f"Incremental batch not found: {batch_file}"
        )

    if customers_file is None:
        customers_file = RAW_DIR / "customers.csv"

    customers_file = Path(customers_file)

    if not customers_file.exists():
        raise FileNotFoundError(
            f"Customer snapshot not found: {customers_file}"
        )

    orders = pd.read_csv(batch_file)
    customers = pd.read_csv(customers_file)

    orders = validate_orders(orders)
    validate_customer_references(orders, customers)

    logger.info(
        "Incremental batch validation passed: %d orders",
        len(orders),
    )

    return orders


def merge_incremental_orders(
    new_orders,
    processed_dir=None,
):
    """
    Merge validated incremental orders into the consolidated
    Silver orders file without creating duplicate order IDs.
    """

    if processed_dir is None:
        processed_dir = PROCESSED_DIR

    processed_dir = Path(processed_dir)

    processed_dir.mkdir(parents=True, exist_ok=True)
    output_path = processed_dir / "orders_clean.csv"

    # First-ever Silver load
    if not output_path.exists():
        write_csv_atomically(new_orders, output_path)

        logger.info(
            "Silver file created with %d orders",
            len(new_orders),
        )

        return new_orders

    # Load existing Silver data
    existing_orders = pd.read_csv(output_path)

    # Validate existing Silver data too
    existing_orders = validate_orders(existing_orders)
    new_orders = validate_orders(new_orders)

    # Ensure both datasets have the same schema
    if set(existing_orders.columns) != set(new_orders.columns):
        raise ValueError(
            "Schema mismatch between existing and new orders"
        )

    # Align column order
    existing_orders = existing_orders[new_orders.columns]

    # Find order IDs already present in Silver
    existing_ids = set(existing_orders["order_id"])
    new_ids = set(new_orders["order_id"])

    overlapping_ids = existing_ids.intersection(new_ids)

    # Check whether overlapping records are identical
    if overlapping_ids:
        existing_overlap = (
            existing_orders[
                existing_orders["order_id"].isin(overlapping_ids)
            ]
            .sort_values("order_id")
            .reset_index(drop=True)
        )

        new_overlap = (
            new_orders[
                new_orders["order_id"].isin(overlapping_ids)
            ]
            .sort_values("order_id")
            .reset_index(drop=True)
        )

        try:
            pd.testing.assert_frame_equal(
                existing_overlap,
                new_overlap,
                check_dtype=False,
            )
        except AssertionError as exc:
            raise ValueError(
                "Conflicting data found for existing order IDs"
            ) from exc

    # Keep only genuinely new orders
    new_only = new_orders[
        ~new_orders["order_id"].isin(existing_ids)
    ]

    # Combine historical and new records
    merged_orders = pd.concat(
        [existing_orders, new_only],
        ignore_index=True,
    )

    # Maintain consistent order
    merged_orders = (
        merged_orders
        .sort_values("order_id")
        .reset_index(drop=True)
    )

    # Save consolidated Silver data
    write_csv_atomically(merged_orders, output_path)

    logger.info(
        "Silver merge completed: %d new orders added, "
        "%d total orders",
        len(new_only),
        len(merged_orders),
    )

    return merged_orders


def write_csv_atomically(df, output_path):
    """
    Write a DataFrame safely using a temporary file
    and replace the destination only after success.
    """

    output_path = Path(output_path)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with tempfile.NamedTemporaryFile(
        dir=output_path.parent,
        prefix=f".{output_path.stem}_",
        suffix=".tmp",
        delete=False,
    ) as temp_file:
        temp_path = Path(temp_file.name)

    try:
        df.to_csv(temp_path, index=False)
        temp_path.replace(output_path)

    finally:
        if temp_path.exists():
            temp_path.unlink()



def run_transformation():
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Read all four Bronze datasets.
    customers = pd.read_csv(RAW_DIR / "customers.csv")
    orders = pd.read_csv(RAW_DIR / "orders.csv")
    products = pd.read_csv(RAW_DIR / "product.csv")
    order_items = pd.read_csv(RAW_DIR / "order_items.csv")

    # 2. Validate individual datasets.
    customers = validate_customers(customers)
    orders = validate_orders(orders)
    products = validate_products(products)
    order_items = validate_order_items(order_items)

    # 3. Validate relationships between datasets.
    validate_customer_references(orders, customers)

    validate_order_item_references(
        order_items,
        orders,
        products,
    )

    # 4. Publish validated Silver datasets.
    silver_outputs = {
        "customers_clean.csv": customers,
        "orders_clean.csv": orders,
        "products_clean.csv": products,
        "order_items_clean.csv": order_items,
    }

    for filename, dataframe in silver_outputs.items():
        output_path = PROCESSED_DIR / filename
        write_csv_atomically(dataframe, output_path)

        logger.info(
            "Silver dataset published: %s (%d rows)",
            filename,
            len(dataframe),
        )

    logger.info("Four-dataset Silver transformation completed")

    # 5. Publish all four datasets as one Silver snapshot.
    snapshot_manifest = publish_silver_snapshot(
        silver_outputs,
        PROCESSED_DIR,
    )

    logger.info(
        "Silver snapshot published successfully: %s",
        snapshot_manifest["snapshot_id"],
    )


def transform_incremental_orders(
    batch_file,
    processed_dir=None,
    customers_file=None,
):
    validated_orders = load_validated_incremental_batch(
        batch_file,
        customers_file,
    )

    merged_orders = merge_incremental_orders(
        validated_orders,
        processed_dir,
    )

    logger.info(
        "Incremental transformation completed: "
        "%d total Silver orders",
        len(merged_orders),
    )

    return merged_orders
