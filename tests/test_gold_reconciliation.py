
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.gold_reconciliation import (
    GoldReconciliationError,
    reconcile_gold,
)



def setup_data():
    orders = pd.DataFrame({
        "order_id": list(range(101, 113)),
        "customer_id": list(range(1, 13)),
        "order_date": [
            "2026-10-01",
            "2026-10-02",
            "2026-10-03",
            "2026-10-04",
            "2026-10-05",
            "2026-10-06",
            "2026-11-01",
            "2026-11-05",
            "2026-11-08",
            "2026-11-10",
            "2026-11-11",
            "2026-11-23",
        ],
        "amount": [
            "1399", "1399", "1400", "1400",
            "1400", "1400", "1400", "1400",
            "1400", "1400", "1250", "1550",
        ],
    })

    items = pd.DataFrame({
        "order_item_id": list(range(1, 7)),
        "order_id": list(range(101, 107)),
        "product_id": [10, 20, 30, 40, 50, 60],
        "quantity": [1, 1, 1, 1, 1, 1],
        "unit_price": [
            "3200", "2200", "1500",
            "1200", "800", "500",
        ],
    })

    return orders, items


def setup_warehouse(
    order_revenue=16798,
    item_revenue=9400,
    invalid_orders=0,
    invalid_items=0,
    gold_orders=None,
    gold_items=None,
):
    warehouse_engine = MagicMock()
    warehouse_connection = MagicMock()

    warehouse_engine.connect.return_value.__enter__.return_value = (
        warehouse_connection
    )

    source_orders, source_items = setup_data()

    if gold_orders is None:
        gold_orders = [
            {
                "order_id": row.order_id,
                "customer_id": row.customer_id,
                "order_date": row.order_date,
                "order_amount": row.amount,
            }
            for row in source_orders.itertuples(index=False)
        ]

    if gold_items is None:
        order_lookup = source_orders.set_index("order_id")

        gold_items = [
            {
                "order_item_id": row.order_item_id,
                "order_id": row.order_id,
                "product_id": row.product_id,
                "item_customer_id": order_lookup.loc[
                    row.order_id, "customer_id"
                ],
                "item_order_date": order_lookup.loc[
                    row.order_id, "order_date"
                ],
                "quantity": row.quantity,
                "unit_price": row.unit_price,
                "line_revenue": row.quantity * float(row.unit_price),
            }
            for row in source_items.itertuples(index=False)
        ]

    class MockResult:
        def __init__(self, data=None, scalar=None):
            self.data = data
            self.scalar = scalar

        def mappings(self):
            return self

        def one(self):
            return self.data

        def all(self):
            return self.data

        def scalar_one(self):
            return self.scalar

    warehouse_connection.execute.side_effect = [
        MockResult({
            "total_orders": 12,
            "total_revenue": order_revenue,
        }),
        MockResult({
            "total_items": 6,
            "total_quantity": 6,
            "item_revenue": item_revenue,
        }),
        MockResult({
            "invalid_order_references": invalid_orders,
            "invalid_item_references": invalid_items,
        }),
        MockResult(scalar=6),
        MockResult(data=gold_orders),
        MockResult(data=gold_items),
    ]

    return warehouse_engine




def test_gold_reconciliation_passes():

    orders, items = setup_data()
    warehouse = setup_warehouse()

    result = reconcile_gold(orders, items, warehouse)

    assert result["status"] == "passed"
    assert result["order_count"] == 12
    assert result["order_revenue"] == 16798
    assert result["item_count"] == 6
    assert result["item_revenue"] == 9400
    assert result["orders_without_items"] == 6

    warehouse.connect.return_value.__exit__.assert_called_once()


def test_gold_reconciliation_detects_revenue_mismatch():
    orders, items = setup_data()
    orders.loc[0, "amount"] = "1000"

    warehouse = setup_warehouse()

    with pytest.raises(
        GoldReconciliationError,
        match="order_revenue mismatch",
    ):
        reconcile_gold(orders, items, warehouse)


def test_gold_reconciliation_detects_invalid_references():
    orders, items = setup_data()
    warehouse = setup_warehouse(invalid_items=1)

    with pytest.raises(
        GoldReconciliationError,
        match="Invalid order-item fact references",
    ):
        reconcile_gold(orders, items, warehouse)


def test_gold_reconciliation_detects_missing_order():
    orders, items = setup_data()

    gold_orders = [
        {
            "order_id": row.order_id,
            "customer_id": row.customer_id,
            "order_date": row.order_date,
            "order_amount": row.amount,
        }
        for row in orders.iloc[:-1].itertuples(index=False)
    ]

    warehouse = setup_warehouse(gold_orders=gold_orders)

    with pytest.raises(
        GoldReconciliationError,
        match="Missing orders",
    ):
        reconcile_gold(orders, items, warehouse)


def test_gold_reconciliation_detects_incorrect_order_amount():
    orders, items = setup_data()

    gold_orders = [
        {
            "order_id": row.order_id,
            "customer_id": row.customer_id,
            "order_date": row.order_date,
            "order_amount": (
                "999.00" if row.order_id == 101 else row.amount
            ),
        }
        for row in orders.itertuples(index=False)
    ]

    warehouse = setup_warehouse(gold_orders=gold_orders)

    with pytest.raises(
        GoldReconciliationError,
        match="Order amount mismatch",
    ):
        reconcile_gold(orders, items, warehouse)


def test_gold_reconciliation_detects_incorrect_item_quantity():
    orders, items = setup_data()

    order_lookup = orders.set_index("order_id")

    gold_items = [
        {
            "order_item_id": row.order_item_id,
            "order_id": row.order_id,
            "product_id": row.product_id,
            "item_customer_id": order_lookup.loc[
                row.order_id, "customer_id"
            ],
            "item_order_date": order_lookup.loc[
                row.order_id, "order_date"
            ],
            "quantity": 5 if row.order_item_id == 1 else row.quantity,
            "unit_price": row.unit_price,
            "line_revenue": row.quantity * float(row.unit_price),
        }
        for row in items.itertuples(index=False)
    ]
    warehouse = setup_warehouse(gold_items=gold_items)

    with pytest.raises(
        GoldReconciliationError,
        match="Item quantity mismatch",
    ):
        reconcile_gold(orders, items, warehouse)

def test_gold_reconciliation_detects_incorrect_item_customer_mapping():
    orders, items = setup_data()
    warehouse = setup_warehouse()
    source_orders, source_items = setup_data()
    order_lookup = source_orders.set_index("order_id")
    gold_items = [
        {
            "order_item_id": row.order_item_id,
            "order_id": row.order_id,
            "product_id": row.product_id,
            "item_customer_id": (
                2 if row.order_item_id == 1 else row.order_id - 100
            ),
            "item_order_date": order_lookup.loc[
                row.order_id, "order_date"
            ],
            "quantity": row.quantity,
            "unit_price": row.unit_price,
            "line_revenue": row.quantity * float(row.unit_price),
        }
        for row in source_items.itertuples(index=False)
    ]

    warehouse = setup_warehouse(gold_items=gold_items)

    with pytest.raises(
        GoldReconciliationError,
        match="Customer mapping mismatch for item 1",
    ):
        reconcile_gold(orders, items, warehouse)

def test_gold_reconciliation_detects_incorrect_item_date_mapping():

    orders, items = setup_data()

    source_orders, source_items = setup_data()
    order_lookup = source_orders.set_index("order_id")

    gold_items = [
        {
            "order_item_id": row.order_item_id,
            "order_id": row.order_id,
            "product_id": row.product_id,
            "item_customer_id": row.order_id - 100,
            "item_order_date": (
                "2026-10-02"
                if row.order_item_id == 1
                else order_lookup.loc[row.order_id, "order_date"]
            ),
            "quantity": row.quantity,
            "unit_price": row.unit_price,
            "line_revenue": row.quantity * float(row.unit_price),
        }
        for row in source_items.itertuples(index=False)
    ]

    warehouse = setup_warehouse(gold_items=gold_items)

    with pytest.raises(
        GoldReconciliationError,
        match="Order date mapping mismatch for item 1",
    ):
        reconcile_gold(orders, items, warehouse)