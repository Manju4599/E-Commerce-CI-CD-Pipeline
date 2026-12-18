
from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest

from src.load_gold import run_gold_load


def sample_data():
    customers = pd.DataFrame()
    orders = pd.DataFrame()
    products = pd.DataFrame()
    items = pd.DataFrame()
    return customers, orders, products, items


@patch("src.load_gold.reconcile_gold")
@patch("src.load_gold.load_fact_sales")
@patch("src.load_gold.load_dates")
@patch("src.load_gold.load_products")
@patch("src.load_gold.load_customers")
def test_gold_load_execution_order(
    mock_customers,
    mock_products,
    mock_dates,
    mock_facts,
    mock_reconciliation,
):
    customers, orders, products, items = sample_data()
    warehouse = MagicMock()

    mock_reconciliation.return_value = {"status": "passed"}

    manager = MagicMock()
    manager.attach_mock(mock_customers, "customers")
    manager.attach_mock(mock_products, "products")
    manager.attach_mock(mock_dates, "dates")
    manager.attach_mock(mock_facts, "facts")
    manager.attach_mock(mock_reconciliation, "reconciliation")

    result = run_gold_load(
        customers, orders, products, items, warehouse
    )

    assert manager.mock_calls == [
        call.customers(customers, warehouse),
        call.products(products, warehouse),
        call.dates(orders, warehouse),
        call.facts(orders, items, warehouse),
        call.reconciliation(orders, items, warehouse),
    ]

    assert result["status"] == "passed"


@patch("src.load_gold.reconcile_gold")
@patch("src.load_gold.load_fact_sales")
@patch("src.load_gold.load_dates")
@patch("src.load_gold.load_products")
@patch("src.load_gold.load_customers")
def test_gold_load_stops_when_dimension_loading_fails(
    mock_customers,
    mock_products,
    mock_dates,
    mock_facts,
    mock_reconciliation,
):
    customers, orders, products, items = sample_data()

    mock_customers.side_effect = RuntimeError(
        "Customer load failed"
    )

    with pytest.raises(RuntimeError, match="Customer load failed"):
        run_gold_load(
            customers, orders, products, items, MagicMock()
        )

    mock_products.assert_not_called()
    mock_dates.assert_not_called()
    mock_facts.assert_not_called()
    mock_reconciliation.assert_not_called()


@patch("src.load_gold.reconcile_gold")
@patch("src.load_gold.load_fact_sales")
@patch("src.load_gold.load_dates")
@patch("src.load_gold.load_products")
@patch("src.load_gold.load_customers")
def test_gold_load_fails_when_reconciliation_fails(
    mock_customers,
    mock_products,
    mock_dates,
    mock_facts,
    mock_reconciliation,
):
    customers, orders, products, items = sample_data()

    mock_reconciliation.side_effect = RuntimeError(
        "Gold reconciliation failed"
    )

    with pytest.raises(
        RuntimeError,
        match="Gold reconciliation failed",
    ):
        run_gold_load(
            customers, orders, products, items, MagicMock()
        )

    mock_facts.assert_called_once()
