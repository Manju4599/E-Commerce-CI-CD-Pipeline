
import json

import pandas as pd
import pytest

from src.silver_snapshot import publish_silver_snapshot, load_current_silver_snapshot


def sample_silver_outputs():
    return {
        "customers_clean.csv": pd.DataFrame({
            "customer_id": [1],
            "name": ["A"],
            "city": ["Chennai"],
            "age": [25],
        }),
        "orders_clean.csv": pd.DataFrame({
            "order_id": [101],
            "customer_id": [1],
            "order_date": ["2026-10-01"],
            "amount": [1500.00],
        }),
        "products_clean.csv": pd.DataFrame({
            "product_id": [1],
            "product_name": ["Laptop"],
            "price": [55000.00],
            "stock": [8],
        }),
        "order_items_clean.csv": pd.DataFrame({
            "order_item_id": [1],
            "order_id": [101],
            "product_id": [1],
            "quantity": [1],
            "unit_price": [55000.00],
        }),
    }


def read_current_snapshot(processed_dir):
    current_file = processed_dir / "CURRENT.json"
    return json.loads(current_file.read_text(encoding="utf-8"))


def test_successful_snapshot_publishes_all_four_datasets(tmp_path):
    outputs = sample_silver_outputs()

    publish_silver_snapshot(outputs, tmp_path)

    current = read_current_snapshot(tmp_path)
    snapshot_dir = tmp_path / "snapshots" / current["snapshot_id"]

    expected_files = set(outputs)

    assert set(current["files"]) == expected_files

    for filename in expected_files:
        file_path = snapshot_dir / filename
        assert file_path.exists()
        assert not pd.read_csv(file_path).empty

def test_failed_publication_preserves_previous_snapshot(
    tmp_path,
    monkeypatch,
):
    outputs = sample_silver_outputs()

    publish_silver_snapshot(outputs, tmp_path)

    previous_current = (
        tmp_path / "CURRENT.json"
    ).read_bytes()

    original_to_csv = pd.DataFrame.to_csv
    call_count = {"value": 0}

    def failing_to_csv(self, *args, **kwargs):
        call_count["value"] += 1

        if call_count["value"] == 3:
            raise OSError("Simulated disk failure")

        return original_to_csv(self, *args, **kwargs)

    monkeypatch.setattr(
        pd.DataFrame,
        "to_csv",
        failing_to_csv,
    )

    with pytest.raises(OSError, match="Simulated disk failure"):
        publish_silver_snapshot(outputs, tmp_path)

    current_after_failure = (
        tmp_path / "CURRENT.json"
    ).read_bytes()

    assert current_after_failure == previous_current


def test_incomplete_snapshot_is_rejected(tmp_path):
    outputs = sample_silver_outputs()
    outputs.pop("products_clean.csv")

    with pytest.raises(ValueError):
        publish_silver_snapshot(outputs, tmp_path)

    assert not (tmp_path / "CURRENT.json").exists()

def test_reader_loads_all_four_datasets_from_current_snapshot(tmp_path):
    outputs = sample_silver_outputs()
    publish_silver_snapshot(outputs, tmp_path)

    customers, orders, products, order_items = (
        load_current_silver_snapshot(tmp_path)
    )

    assert len(customers) == 1
    assert len(orders) == 1
    assert len(products) == 1
    assert len(order_items) == 1

    assert orders.iloc[0]["order_id"] == 101

def test_reader_rejects_corrupted_snapshot_file(tmp_path):
    outputs = sample_silver_outputs()
    publish_silver_snapshot(outputs, tmp_path)

    current = read_current_snapshot(tmp_path)
    snapshot_dir = tmp_path / "snapshots" / current["snapshot_id"]

    with open(
        snapshot_dir / "orders_clean.csv",
        "a",
        encoding="utf-8",
    ) as file:
        file.write("\ncorrupted,data")

    with pytest.raises(ValueError, match="checksum"):
        load_current_silver_snapshot(tmp_path)


def test_reader_rejects_missing_current_pointer(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_current_silver_snapshot(tmp_path)
