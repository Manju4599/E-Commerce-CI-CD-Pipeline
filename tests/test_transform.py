import pandas as pd
import pytest
import json

from src.transform import (
    validate_orders,
    validate_customer_references,
)
from src import transform
from src.silver_snapshot import load_current_silver_snapshot


def sample_orders():
    return pd.DataFrame({
        "order_id": [101, 102],
        "customer_id": [1, 2],
        "order_date": ["2026-10-01", "2026-10-02"],
        "amount": [1500.00, 800.00],
    })


def test_valid_orders_pass():
    result = validate_orders(sample_orders())
    assert len(result) == 2


def test_duplicate_order_ids_fail():
    orders = sample_orders()
    orders.loc[1, "order_id"] = 101

    with pytest.raises(ValueError, match="duplicate"):
        validate_orders(orders)


def test_negative_amount_fails():
    orders = sample_orders()
    orders.loc[0, "amount"] = -100

    with pytest.raises(ValueError, match="negative"):
        validate_orders(orders)


def test_invalid_customer_reference_fails():
    orders = sample_orders()
    customers = pd.DataFrame({"customer_id": [1]})

    with pytest.raises(ValueError, match="nonexistent customers"):
        validate_customer_references(orders, customers)


def test_full_transformation_publishes_complete_snapshot(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw"
    processed_dir = tmp_path / "processed"

    raw_dir.mkdir()

    customers = pd.DataFrame({
        "customer_id": [1],
        "name": ["Test Customer"],
        "city": ["Chennai"],
        "age": [25],
    })

    orders = pd.DataFrame({
        "order_id": [101],
        "customer_id": [1],
        "order_date": ["2026-10-01"],
        "amount": [1500.00],
    })

    products = pd.DataFrame({
        "product_id": [1],
        "product_name": ["Laptop"],
        "price": [55000.00],
        "stock": [8],
    })

    order_items = pd.DataFrame({
        "order_item_id": [1],
        "order_id": [101],
        "product_id": [1],
        "quantity": [1],
        "unit_price": [55000.00],
    })

    customers.to_csv(raw_dir / "customers.csv", index=False)
    orders.to_csv(raw_dir / "orders.csv", index=False)
    products.to_csv(raw_dir / "product.csv", index=False)
    order_items.to_csv(raw_dir / "order_items.csv", index=False)

    monkeypatch.setattr(transform, "RAW_DIR", raw_dir)
    monkeypatch.setattr(transform, "PROCESSED_DIR", processed_dir)

    transform.run_transformation()

    current = json.loads(
        (processed_dir / "CURRENT.json").read_text(encoding="utf-8")
    )

    loaded = load_current_silver_snapshot(processed_dir)

    assert len(loaded[0]) == 1
    assert len(loaded[1]) == 1
    assert len(loaded[2]) == 1
    assert len(loaded[3]) == 1

    assert current["snapshot_id"].startswith("snapshot_")

    for filename in (
        "customers_clean.csv",
        "orders_clean.csv",
        "products_clean.csv",
        "order_items_clean.csv",
    ):
        assert (processed_dir / filename).exists()