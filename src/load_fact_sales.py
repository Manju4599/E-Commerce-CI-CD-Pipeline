
import logging

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)


def load_fact_sales(orders_df, order_items_df, warehouse_engine):

    # An item cannot exist without its parent order.
    if orders_df.empty and not order_items_df.empty:
        raise ValueError(
            "Order items exist, but no orders were provided."
        )

    # A valid empty snapshot must also clear existing Gold facts.
    if orders_df.empty:
        with warehouse_engine.begin() as connection:
            connection.execute(
                text("DELETE FROM fact_order_items")
            )
            connection.execute(
                text("DELETE FROM fact_orders")
            )

        logger.info("Empty snapshot loaded. Gold fact tables cleared.")
        return

    # 1. Retrieve Gold dimension surrogate keys.
    customers = pd.read_sql_query(
        text("""
            SELECT customer_key, customer_id
            FROM dim_customers
        """),
        warehouse_engine,
    )

    products = pd.read_sql_query(
        text("""
            SELECT product_key, product_id
            FROM dim_products
        """),
        warehouse_engine,
    )

    dates = pd.read_sql_query(
        text("""
            SELECT date_key, full_date
            FROM dim_date
        """),
        warehouse_engine,
    )

    # 2. Map orders to customer and date dimensions.
    orders = orders_df.copy()
    order_items = order_items_df.copy()

    orders["order_date"] = pd.to_datetime(orders["order_date"])
    dates["full_date"] = pd.to_datetime(dates["full_date"])

    orders = orders.merge(
        customers,
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    orders = orders.merge(
        dates,
        left_on="order_date",
        right_on="full_date",
        how="left",
        validate="many_to_one",
    )

    if orders[["customer_key", "date_key"]].isna().any().any():
        raise ValueError(
            "Missing customer or date dimension keys. "
            "Load dimensions before loading facts."
        )

    # 3. Prepare order-level fact records.
    order_records = orders[
        [
            "order_id",
            "customer_key",
            "date_key",
            "amount",
        ]
    ].rename(
        columns={"amount": "order_amount"}
    ).to_dict("records")

    # 4. Map order items to product, customer and date dimensions.
    if not order_items.empty:

        order_items = order_items.merge(
            orders[
                ["order_id", "customer_key", "date_key"]
            ],
            on="order_id",
            how="left",
            validate="many_to_one",
        )

        order_items = order_items.merge(
            products,
            on="product_id",
            how="left",
            validate="many_to_one",
        )

        required_keys = [
            "customer_key",
            "date_key",
            "product_key",
        ]

        if order_items[required_keys].isna().any().any():
            raise ValueError(
                "Missing dimension keys for order items. "
                "Check customer, product and date dimensions."
            )

        order_items["line_revenue"] = (
            order_items["quantity"] * order_items["unit_price"]
        )

        item_records = order_items[
            [
                "order_item_id",
                "order_id",
                "customer_key",
                "product_key",
                "date_key",
                "quantity",
                "unit_price",
                "line_revenue",
            ]
        ].to_dict("records")

    else:
        item_records = []

    # 5. Define order-level fact upsert.
    order_sql = text("""
        INSERT INTO fact_orders (
            order_id,
            customer_key,
            date_key,
            order_amount
        )
        VALUES (
            :order_id,
            :customer_key,
            :date_key,
            :order_amount
        )
        ON DUPLICATE KEY UPDATE
            customer_key = VALUES(customer_key),
            date_key = VALUES(date_key),
            order_amount = VALUES(order_amount)
    """)

    # 6. Define order-item fact upsert.
    item_sql = text("""
        INSERT INTO fact_order_items (
            order_item_id,
            order_id,
            customer_key,
            product_key,
            date_key,
            quantity,
            unit_price,
            line_revenue
        )
        VALUES (
            :order_item_id,
            :order_id,
            :customer_key,
            :product_key,
            :date_key,
            :quantity,
            :unit_price,
            :line_revenue
        )
        ON DUPLICATE KEY UPDATE
            order_id = VALUES(order_id),
            customer_key = VALUES(customer_key),
            product_key = VALUES(product_key),
            date_key = VALUES(date_key),
            quantity = VALUES(quantity),
            unit_price = VALUES(unit_price),
            line_revenue = VALUES(line_revenue)
    """)

    # 7. Synchronize the complete snapshot atomically.
    with warehouse_engine.begin() as connection:

        # Delete child records before parent records.
        connection.execute(
            text("DELETE FROM fact_order_items")
        )

        connection.execute(
            text("DELETE FROM fact_orders")
        )

        # Insert the new snapshot.
        connection.execute(order_sql, order_records)

        if item_records:
            connection.execute(item_sql, item_records)

    logger.info(
        "Fact synchronization completed: %d orders, %d order items",
        len(order_records),
        len(item_records),
    )
