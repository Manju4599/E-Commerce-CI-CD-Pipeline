
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.load_fact_sales import load_fact_sales


def mock_source_data(missing_customer_key=False):
    orders = pd.DataFrame({
        "order_id": [101, 102],
        "customer_id": [1, 2],
        "order_date": ["2026-10-01", "2026-10-02"],
        "amount": [1500.00, 800.00],
    })

    order_items = pd.DataFrame({
        "order_item_id": [1, 2],
        "order_id": [101, 102],
        "product_id": [10, 20],
        "quantity": [1, 2],
        "unit_price": [1500.00, 400.00],
    })

    customers = pd.DataFrame({
        "customer_key": [1, None] if missing_customer_key else [1, 2],
        "customer_id": [1, 2],
    })

    products = pd.DataFrame({
        "product_key": [10, 20],
        "product_id": [10, 20],
    })

    dates = pd.DataFrame({
        "date_key": [20261001, 20261002],
        "full_date": ["2026-10-01", "2026-10-02"],
    })

    return orders, order_items, customers, products, dates


def run_loader_with_mock_data(missing_customer_key=False):
    warehouse_engine = MagicMock()
    orders, items, customers, products, dates = mock_source_data(
        missing_customer_key
    )

    with patch(
        "src.load_fact_sales.pd.read_sql_query",
        side_effect=[customers, products, dates],
    ):
        load_fact_sales(orders, items, warehouse_engine)

    return warehouse_engine



def test_fact_loader_inserts_orders_and_items():
    warehouse_engine = run_loader_with_mock_data()

    connection = warehouse_engine.begin.return_value.__enter__.return_value

    # DELETE items, DELETE orders, INSERT orders, INSERT items
    assert connection.execute.call_count == 4

    calls = connection.execute.call_args_list

    assert "fact_order_items" in str(calls[0].args[0])
    assert "DELETE" in str(calls[0].args[0]).upper()

    assert "fact_orders" in str(calls[1].args[0])
    assert "DELETE" in str(calls[1].args[0]).upper()

    order_records = calls[2].args[1]
    item_records = calls[3].args[1]

    assert len(order_records) == 2
    assert len(item_records) == 2

    assert order_records[0]["order_id"] == 101
    assert item_records[0]["order_item_id"] == 1
    assert item_records[0]["line_revenue"] == 1500.00



def test_fact_loader_rejects_missing_customer_key():
    warehouse_engine = MagicMock()
    orders, items, customers, products, dates = mock_source_data(
        missing_customer_key=True
    )

    with patch(
        "src.load_fact_sales.pd.read_sql_query",
        side_effect=[customers, products, dates],
    ):
        with pytest.raises(ValueError, match="Missing customer or date"):
            load_fact_sales(orders, items, warehouse_engine)

    warehouse_engine.begin.assert_not_called()



def test_fact_loader_rolls_back_when_item_insert_fails():
    warehouse_engine = MagicMock()
    orders, items, customers, products, dates = mock_source_data()

    connection = MagicMock()
    transaction_context = warehouse_engine.begin.return_value
    transaction_context.__enter__.return_value = connection

    connection.execute.side_effect = [
        None,  # Delete existing order items
        None,  # Delete existing orders
        None,  # Insert orders
        RuntimeError("Simulated item insertion failure"),
    ]

    with patch(
        "src.load_fact_sales.pd.read_sql_query",
        side_effect=[customers, products, dates],
    ):
        with pytest.raises(
            RuntimeError,
            match="Simulated item insertion failure",
        ):
            load_fact_sales(orders, items, warehouse_engine)

    assert connection.execute.call_count == 4
    transaction_context.__exit__.assert_called_once()

    exit_args = transaction_context.__exit__.call_args.args
    assert exit_args[0] is RuntimeError


def test_fact_loader_clears_gold_when_snapshot_is_empty():
    warehouse_engine = MagicMock()

    empty_orders = pd.DataFrame(
        columns=["order_id", "customer_id", "order_date", "amount"]
    )

    empty_items = pd.DataFrame(
        columns=[
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
        ]
    )

    load_fact_sales(empty_orders, empty_items, warehouse_engine)

    connection = warehouse_engine.begin.return_value.__enter__.return_value

    assert connection.execute.call_count == 2

    calls = connection.execute.call_args_list

    assert "DELETE" in str(calls[0].args[0]).upper()
    assert "fact_order_items" in str(calls[0].args[0])

    assert "DELETE" in str(calls[1].args[0]).upper()
    assert "fact_orders" in str(calls[1].args[0])


def test_fact_loader_rejects_items_without_orders():
    warehouse_engine = MagicMock()

    empty_orders = pd.DataFrame(
        columns=["order_id", "customer_id", "order_date", "amount"]
    )

    items = pd.DataFrame({
        "order_item_id": [1],
        "order_id": [101],
        "product_id": [10],
        "quantity": [1],
        "unit_price": [100.00],
    })

    with pytest.raises(ValueError):
        load_fact_sales(empty_orders, items, warehouse_engine)

    warehouse_engine.begin.assert_not_called()
