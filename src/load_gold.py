
import logging
from pathlib import Path

import pandas as pd

from config.settings import WAREHOUSE_DB_NAME
from src.database import create_db_engine
from src.load_dimensions import load_customers, load_products
from src.load_dates import load_dates
from src.load_fact_sales import load_fact_sales
from src.gold_reconciliation import reconcile_gold
from src.silver_snapshot import load_current_silver_snapshot

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


def load_silver_data():
    logger.info("Loading Silver data from current snapshot")

    datasets = load_current_silver_snapshot(PROCESSED_DIR)

    logger.info(
        "Loaded Silver snapshot: customers=%d, orders=%d, "
        "products=%d, order_items=%d",
        len(datasets[0]),
        len(datasets[1]),
        len(datasets[2]),
        len(datasets[3]),
    )

    return datasets


def run_gold_load(
    customers,
    orders,
    products,
    order_items,
    warehouse_engine,
):
    logger.info("Gold layer loading started")

    load_customers(customers, warehouse_engine)
    load_products(products, warehouse_engine)
    load_dates(orders, warehouse_engine)

    load_fact_sales(
        orders,
        order_items,
        warehouse_engine,
    )

    reconciliation_result = reconcile_gold(
        orders,
        order_items,
        warehouse_engine,
    )

    logger.info(
        "Gold reconciliation status: %s",
        reconciliation_result["status"],
    )

    logger.info("Gold layer loading completed successfully")

    return reconciliation_result


def run_gold_pipeline():
    warehouse_engine = create_db_engine(WAREHOUSE_DB_NAME)

    try:
        customers, orders, products, order_items = load_silver_data()

        return run_gold_load(
            customers,
            orders,
            products,
            order_items,
            warehouse_engine,
        )

    except Exception:
        logger.exception("Gold pipeline execution failed")
        raise

    finally:
        warehouse_engine.dispose()



def main():
    from src.logging_config import configure_logging

    configure_logging()
    return run_gold_pipeline()



if __name__ == "__main__":
    main()
