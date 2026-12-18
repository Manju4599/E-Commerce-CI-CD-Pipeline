
from unittest.mock import MagicMock, patch

import pandas as pd

from src.load_dates import load_dates


def test_date_loader_generates_complete_calendar():
    warehouse_engine = MagicMock()

    orders = pd.DataFrame({
        "order_date": ["2026-10-01", "2026-11-23"],
    })

    load_dates(orders, warehouse_engine)

    connection = (
        warehouse_engine.begin.return_value.__enter__.return_value
    )

    connection.execute.assert_called_once()

    records = connection.execute.call_args.args[1]

    assert len(records) == 54

    first_date = records[0]
    assert first_date["date_key"] == 20261001
    assert first_date["day_name"] == "Thursday"
    assert first_date["quarter_number"] == 4
    assert first_date["is_weekend"] == False

    saturday = next(
        row for row in records
        if row["full_date"].day == 3
        and row["full_date"].month == 10
    )

    assert saturday["day_name"] == "Saturday"
    assert saturday["is_weekend"] == True


def test_date_loader_handles_empty_source():
    warehouse_engine = MagicMock()

    empty_orders = pd.DataFrame(columns=["order_date"])

    load_dates(empty_orders, warehouse_engine)

    warehouse_engine.begin.assert_not_called()
