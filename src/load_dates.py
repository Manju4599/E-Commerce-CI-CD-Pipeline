
import logging

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)


def load_dates(orders_df, warehouse_engine):
    if orders_df.empty:
        logger.info("No orders found. Date dimension unchanged.")
        return

    order_dates = pd.to_datetime(orders_df["order_date"])

    start_date = order_dates.min()
    end_date = order_dates.max()

    # Generate every calendar date between the boundaries.
    dates = pd.DataFrame({
        "full_date": pd.date_range(
            start=start_date,
            end=end_date,
            freq="D",
        )
    })

    # Derive date attributes.
    dates["date_key"] = (
        dates["full_date"].dt.strftime("%Y%m%d").astype(int)
    )
    dates["day_number"] = dates["full_date"].dt.day
    dates["day_name"] = dates["full_date"].dt.strftime("%A")
    dates["month_number"] = dates["full_date"].dt.month
    dates["month_name"] = dates["full_date"].dt.strftime("%B")
    dates["quarter_number"] = dates["full_date"].dt.quarter
    dates["year_number"] = dates["full_date"].dt.year
    dates["is_weekend"] = (
        dates["full_date"].dt.dayofweek >= 5
    )

    sql = text("""
        INSERT INTO dim_date (
            date_key,
            full_date,
            day_number,
            day_name,
            month_number,
            month_name,
            quarter_number,
            year_number,
            is_weekend
        )
        VALUES (
            :date_key,
            :full_date,
            :day_number,
            :day_name,
            :month_number,
            :month_name,
            :quarter_number,
            :year_number,
            :is_weekend
        )
        ON DUPLICATE KEY UPDATE
            day_number = VALUES(day_number),
            day_name = VALUES(day_name),
            month_number = VALUES(month_number),
            month_name = VALUES(month_name),
            quarter_number = VALUES(quarter_number),
            year_number = VALUES(year_number),
            is_weekend = VALUES(is_weekend)
    """)

    records = dates.to_dict("records")

    with warehouse_engine.begin() as connection:
        connection.execute(sql, records)

    logger.info(
        "Date dimension loaded: %d calendar dates (%s to %s)",
        len(records),
        start_date,
        end_date,
    )
