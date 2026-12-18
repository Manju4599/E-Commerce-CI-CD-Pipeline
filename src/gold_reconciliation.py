
import logging
from decimal import Decimal

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)


class GoldReconciliationError(Exception):
    """Raised when Gold warehouse reconciliation fails."""


def decimal_sum(series):
    return sum(
        (Decimal(str(value)) for value in series),
        Decimal("0"),
    )


def to_decimal(value):
    return Decimal(str(value))


def to_date(value):
    return pd.Timestamp(value).date()


def reconcile_gold(orders_df, order_items_df, warehouse_engine):

    # 1. Calculate expected metrics from Silver.
    source_orders = {
        "total_orders": len(orders_df),
        "total_revenue": decimal_sum(orders_df["amount"]),
    }

    source_items = {
        "total_items": len(order_items_df),
        "total_quantity": int(order_items_df["quantity"].sum()),
        "item_revenue": sum(
            (
                to_decimal(quantity) * to_decimal(unit_price)
                for quantity, unit_price in zip(
                    order_items_df["quantity"],
                    order_items_df["unit_price"],
                )
            ),
            Decimal("0"),
        ),
    }

    # 2. Read Gold metrics and record-level data.
    with warehouse_engine.connect() as warehouse_connection:

        gold_orders_metrics = warehouse_connection.execute(text("""
            SELECT
                COUNT(*) AS total_orders,
                COALESCE(SUM(order_amount), 0) AS total_revenue
            FROM fact_orders
        """)).mappings().one()

        gold_items_metrics = warehouse_connection.execute(text("""
            SELECT
                COUNT(*) AS total_items,
                COALESCE(SUM(quantity), 0) AS total_quantity,
                COALESCE(SUM(line_revenue), 0) AS item_revenue
            FROM fact_order_items
        """)).mappings().one()

        integrity = warehouse_connection.execute(text("""
            SELECT
                (
                    SELECT COUNT(*)
                    FROM fact_orders f
                    LEFT JOIN dim_customers c
                        ON f.customer_key = c.customer_key
                    LEFT JOIN dim_date d
                        ON f.date_key = d.date_key
                    WHERE c.customer_key IS NULL
                    OR d.date_key IS NULL
                ) AS invalid_order_references,

                (
                    SELECT COUNT(*)
                    FROM fact_order_items i
                    LEFT JOIN fact_orders o
                        ON i.order_id = o.order_id
                    LEFT JOIN dim_customers c
                        ON i.customer_key = c.customer_key
                    LEFT JOIN dim_products p
                        ON i.product_key = p.product_key
                    LEFT JOIN dim_date d
                        ON i.date_key = d.date_key
                    WHERE o.order_id IS NULL
                    OR c.customer_key IS NULL
                    OR p.product_key IS NULL
                    OR d.date_key IS NULL
                ) AS invalid_item_references
        """)).mappings().one()

        missing_item_details = warehouse_connection.execute(text("""
            SELECT COUNT(*)
            FROM fact_orders o
            LEFT JOIN fact_order_items i
                ON o.order_id = i.order_id
            WHERE i.order_item_id IS NULL
        """)).scalar_one()

        # Compare business identifiers, not surrogate keys.
        gold_orders = warehouse_connection.execute(text("""
            SELECT
                f.order_id,
                c.customer_id,
                d.full_date AS order_date,
                f.order_amount
            FROM fact_orders f
            JOIN dim_customers c
                ON f.customer_key = c.customer_key
            JOIN dim_date d
                ON f.date_key = d.date_key
        """)).mappings().all()

        gold_items = warehouse_connection.execute(text("""
            SELECT
                i.order_item_id,
                i.order_id,
                p.product_id,
                c.customer_id AS item_customer_id,
                d.full_date AS item_order_date,
                i.quantity,
                i.unit_price,
                i.line_revenue
            FROM fact_order_items i
            JOIN dim_products p
                ON i.product_key = p.product_key
            JOIN dim_customers c
                ON i.customer_key = c.customer_key
            JOIN dim_date d
                ON i.date_key = d.date_key
        """)).mappings().all()

    # 3. Compare aggregate metrics.
    checks = {
        "order_count": (
            source_orders["total_orders"],
            gold_orders_metrics["total_orders"],
        ),
        "order_revenue": (
            source_orders["total_revenue"],
            to_decimal(gold_orders_metrics["total_revenue"]),
        ),
        "item_count": (
            source_items["total_items"],
            gold_items_metrics["total_items"],
        ),
        "item_quantity": (
            source_items["total_quantity"],
            gold_items_metrics["total_quantity"],
        ),
        "item_revenue": (
            source_items["item_revenue"],
            to_decimal(gold_items_metrics["item_revenue"]),
        ),
    }

    failures = []

    for name, (silver_value, gold_value) in checks.items():
        if silver_value != gold_value:
            failures.append(
                f"{name} mismatch: silver={silver_value}, "
                f"gold={gold_value}"
            )

    # 4. Compare individual orders.
    source_order_map = {
        int(row["order_id"]): row
        for row in orders_df.to_dict("records")
    }

    gold_order_map = {
        int(row["order_id"]): row
        for row in gold_orders
    }

    source_order_ids = set(source_order_map)
    gold_order_ids = set(gold_order_map)

    missing_orders = source_order_ids - gold_order_ids
    unexpected_orders = gold_order_ids - source_order_ids

    if missing_orders:
        failures.append(
            f"Missing orders in Gold: {sorted(missing_orders)}"
        )

    if unexpected_orders:
        failures.append(
            f"Unexpected orders in Gold: {sorted(unexpected_orders)}"
        )

    for order_id in source_order_ids & gold_order_ids:
        source = source_order_map[order_id]
        gold = gold_order_map[order_id]

        if int(source["customer_id"]) != int(gold["customer_id"]):
            failures.append(
                f"Customer mapping mismatch for order {order_id}."
            )

        if to_date(source["order_date"]) != to_date(gold["order_date"]):
            failures.append(
                f"Order date mismatch for order {order_id}."
            )

        if to_decimal(source["amount"]) != to_decimal(
            gold["order_amount"]
        ):
            failures.append(
                f"Order amount mismatch for order {order_id}."
            )

    # 5. Compare individual order items.
    source_item_map = {
        int(row["order_item_id"]): row
        for row in order_items_df.to_dict("records")
    }

    gold_item_map = {
        int(row["order_item_id"]): row
        for row in gold_items
    }

    source_item_ids = set(source_item_map)
    gold_item_ids = set(gold_item_map)

    missing_items = source_item_ids - gold_item_ids
    unexpected_items = gold_item_ids - source_item_ids

    if missing_items:
        failures.append(
            f"Missing order items in Gold: {sorted(missing_items)}"
        )

    if unexpected_items:
        failures.append(
            f"Unexpected order items in Gold: {sorted(unexpected_items)}"
        )

    for item_id in source_item_ids & gold_item_ids:
        source = source_item_map[item_id]
        gold = gold_item_map[item_id]

        if int(source["order_id"]) != int(gold["order_id"]):
            failures.append(
                f"Order mapping mismatch for item {item_id}."
            )

        source_order = source_order_map[int(source["order_id"])]

        if int(source_order["customer_id"]) != int(
            gold["item_customer_id"]
        ):
            failures.append(
                f"Customer mapping mismatch for item {item_id}."
            )

        if to_date(source_order["order_date"]) != to_date(
            gold["item_order_date"]
        ):
            failures.append(
                f"Order date mapping mismatch for item {item_id}."
            )

        if int(source["product_id"]) != int(gold["product_id"]):
            failures.append(
                f"Product mapping mismatch for item {item_id}."
            )

        if int(source["quantity"]) != int(gold["quantity"]):
            failures.append(
                f"Item quantity mismatch for item {item_id}."
            )

        if to_decimal(source["unit_price"]) != to_decimal(
            gold["unit_price"]
        ):
            failures.append(
                f"Unit price mismatch for item {item_id}."
            )

        expected_revenue = (
            to_decimal(source["quantity"])
            * to_decimal(source["unit_price"])
        )

        if expected_revenue != to_decimal(gold["line_revenue"]):
            failures.append(
                f"Line revenue mismatch for item {item_id}."
            )

    # 6. Referential integrity checks.
    if integrity["invalid_order_references"] > 0:
        failures.append("Invalid order fact references detected.")

    if integrity["invalid_item_references"] > 0:
        failures.append("Invalid order-item fact references detected.")

    if failures:
        raise GoldReconciliationError(
            "Gold reconciliation failed: " + "; ".join(failures)
        )

    # 7. Missing item details are a warning, not automatically an error.
    if missing_item_details:
        logger.warning(
            "%d orders have no item details.",
            missing_item_details,
        )

    logger.info("Gold reconciliation passed.")

    return {
        "status": "passed",
        "order_count": gold_orders_metrics["total_orders"],
        "order_revenue": gold_orders_metrics["total_revenue"],
        "item_count": gold_items_metrics["total_items"],
        "item_quantity": gold_items_metrics["total_quantity"],
        "item_revenue": gold_items_metrics["item_revenue"],
        "orders_without_items": missing_item_details,
        "invalid_order_references": integrity[
            "invalid_order_references"
        ],
        "invalid_item_references": integrity[
            "invalid_item_references"
        ],
    }
