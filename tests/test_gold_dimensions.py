
from unittest.mock import MagicMock, patch

import pandas as pd

from src.load_dimensions import load_customers, load_products


def test_customer_dimension_upsert():
    warehouse_engine = MagicMock()

    customers = pd.DataFrame({
        "customer_id": [1, 2],
        "name": ["Arun", "Vijay"],
        "city": ["Chennai", "Bangalore"],
        "age": [25, 30],
    })

    with patch(
        "src.load_dimensions.pd.read_sql_query",
        return_value=customers,
    ):
        load_customers(customers, warehouse_engine)

    connection = (
        warehouse_engine.begin.return_value.__enter__.return_value
    )

    connection.execute.assert_called_once()

    records = connection.execute.call_args.args[1]

    assert len(records) == 2
    assert records[0]["customer_id"] == 1
    assert records[0]["name"] == "Arun"



def test_product_dimension_upsert():
    warehouse_engine = MagicMock()

    products = pd.DataFrame({
        "product_id": [10, 20],
        "product_name": ["Laptop", "Mouse"],
        "price": [50000.00, 800.00],
    })

    load_products(products, warehouse_engine)

    connection = (
        warehouse_engine.begin.return_value.__enter__.return_value
    )

    # Both statements must execute in one transaction.
    warehouse_engine.begin.assert_called_once()
    assert connection.execute.call_count == 2

    deactivate_call, upsert_call = connection.execute.call_args_list

    deactivate_sql = str(deactivate_call.args[0])
    upsert_sql = str(upsert_call.args[0])

    # Verify soft-deactivation.
    assert "UPDATE dim_products" in deactivate_sql
    assert "SET is_active = 0" in deactivate_sql

    # Verify insert, update and reactivation.
    assert "INSERT INTO dim_products" in upsert_sql
    assert "ON DUPLICATE KEY UPDATE" in upsert_sql
    assert "is_active = 1" in upsert_sql

    records = upsert_call.args[1]

    assert len(records) == 2
    assert records[0]["product_id"] == 10
    assert records[0]["price"] == 50000.00


def test_empty_customer_dimension_skips_write():
    warehouse_engine = MagicMock()


    empty_customers=pd.DataFrame(
        columns=["customer_id", "name", "city", "age"]
    )

    load_customers(empty_customers, warehouse_engine)

    warehouse_engine.begin.assert_not_called()


def test_empty_product_dimension_skips_write():

    warehouse_engine = MagicMock()


    empty_products=pd.DataFrame(
        columns=["product_id", "product_name", "price"]
    )

    load_products(empty_products, warehouse_engine)

    warehouse_engine.begin.assert_not_called()
