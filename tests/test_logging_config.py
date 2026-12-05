
import logging

from src.logging_config import (
    RunIdFilter,
    pipeline_run_context,
    run_id_var,
)


def test_pipeline_runs_get_unique_ids():
    with pipeline_run_context() as first_id:
        assert run_id_var.get() == first_id

    with pipeline_run_context() as second_id:
        assert run_id_var.get() == second_id

    assert first_id != second_id


def test_run_id_filter_adds_id_to_log_record():
    with pipeline_run_context() as run_id:
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="test message",
            args=(),
            exc_info=None,
        )

        log_filter = RunIdFilter()

        assert log_filter.filter(record) is True
        assert record.run_id == run_id


def test_pipeline_context_restores_previous_id():
    run_id_var.set("previous-run")

    try:
        with pipeline_run_context() as current_id:
            assert run_id_var.get() == current_id

        assert run_id_var.get() == "previous-run"

    finally:
        run_id_var.set("system")
