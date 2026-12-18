import logging
from sqlalchemy import text
import pandas as pd
logger = logging.getLogger(__name__)


def load_customers(customers_df, warehouse_engine):
    records = customers_df.to_dict("records")

    if not records:
        logger.info("No customers found.")
        return

    sql = text("""
        INSERT INTO dim_customers (
            customer_id,
            customer_name,
            city,
            age
        )
        VALUES (
            :customer_id,
            :name,
            :city,
            :age
        )
        ON DUPLICATE KEY UPDATE
            customer_name = VALUES(customer_name),
            city = VALUES(city),
            age = VALUES(age)
    """)

    with warehouse_engine.begin() as connection:
        connection.execute(sql, records)

    logger.info("Customer dimension loaded: %d rows", len(records))



def load_products(products_df, warehouse_engine):
    records = products_df.to_dict("records")

    if not records:
        logger.warning(
            "Empty product snapshot. Skipping product synchronization."
        )
        return

    deactivate_sql = text("""
        UPDATE dim_products
        SET is_active = 0
    """)

    upsert_sql = text("""
        INSERT INTO dim_products (
            product_id,
            product_name,
            current_price,
            is_active
        )
        VALUES (
            :product_id,
            :product_name,
            :price,
            1
        )
        ON DUPLICATE KEY UPDATE
            product_name = VALUES(product_name),
            current_price = VALUES(current_price),
            is_active = 1
    """)

    with warehouse_engine.begin() as connection:
        # First mark existing products inactive.
        connection.execute(deactivate_sql)

        # Then insert or reactivate products present in Silver.
        connection.execute(upsert_sql, records)

    logger.info(
        "Product dimension synchronized: %d active products",
        len(records),
    )