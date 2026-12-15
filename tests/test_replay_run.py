"""A replay run loads the weeks that are due, and only those.

The file here has five weeks: 1, 8, 15, 22 and 29 March 2010. The second is
empty. A business date of 15 March makes the first two weeks due, because a
week is due once its Sunday is before the business date.
"""
from datetime import date

import pytest
from sqlalchemy import text

from src.orchestrate.pipeline_flow import replay
from src.source import online_retail
from src.validate.quality_checks import QualityGateError
from tests.lines import SHA, W1, W2, W3, W4, W5, rows, scalar, the_file


@pytest.fixture(autouse=True)
def start_with_five_weeks(five_weeks):
    pass


def loaded(engine) -> list:
    return [row[0] for row in rows(engine, 'SELECT week_start FROM bronze.loaded_weeks ORDER BY 1')]


def silver_rows(engine) -> int:
    return scalar(engine, 'SELECT COUNT(*) FROM silver.order_lines')


def test_a_run_loads_every_unloaded_week_up_to_its_date_and_nothing_later(engine):
    stats = replay(engine, the_file(), date(2010, 3, 22))
    assert loaded(engine) == [W1, W2, W3]
    assert stats['records_loaded'] == 4
    assert silver_rows(engine) == 4
    assert scalar(engine, 'SELECT MAX(invoice_date) FROM silver.order_lines') == date(2010, 3, 17)


def test_the_same_date_again_adds_no_rows_and_succeeds(engine):
    replay(engine, the_file(), date(2010, 3, 22))
    before = rows(engine, 'SELECT week_start, loaded_at FROM bronze.loaded_weeks ORDER BY 1')

    stats = replay(engine, the_file(), date(2010, 3, 22))

    assert (stats['source_rows'], stats['records_loaded']) == (0, 0)
    assert silver_rows(engine) == 4
    assert rows(engine, 'SELECT week_start, loaded_at FROM bronze.loaded_weeks ORDER BY 1') == before


def test_after_missed_runs_one_run_catches_up(engine):
    replay(engine, the_file(), date(2010, 3, 15))   # loads 1 and 2
    assert loaded(engine) == [W1, W2]

    replay(engine, the_file(), date(2010, 4, 5))    # three weeks later, nothing in between

    assert loaded(engine) == [W1, W2, W3, W4, W5]
    assert silver_rows(engine) == 7


def test_an_empty_week_is_recorded_as_loaded_with_no_rows(engine):
    replay(engine, the_file(), date(2010, 3, 15))
    assert rows(engine, 'SELECT week_start, source_rows FROM bronze.loaded_weeks ORDER BY 1') == [(W1, 2), (W2, 0)]


def test_a_week_that_fails_the_gate_leaves_earlier_weeks_and_no_later_ones(engine, monkeypatch):
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '10')
    with pytest.raises(QualityGateError, match='quarantine_rate_within_limit'):
        replay(engine, the_file(bad_week_three=True), date(2010, 4, 5))
    assert loaded(engine) == [W1, W2]
    assert silver_rows(engine) == 2
    assert scalar(engine, "SELECT COUNT(*) FROM bronze.raw_order_lines WHERE business_week >= '2010-03-15'") == 0


def test_the_weeks_are_recorded_with_their_file_and_rules(engine):
    replay(engine, the_file(), date(2010, 3, 15))
    assert rows(engine, 'SELECT DISTINCT source_sha256, rules_version FROM bronze.loaded_weeks') == [
        (SHA, online_retail.RULES_VERSION)]


def test_a_week_loaded_meanwhile_is_skipped_inside_the_transaction(engine, monkeypatch):
    """The list of due weeks is made first. A week that was loaded after that is not loaded twice."""
    from src.orchestrate import pipeline_flow

    def another_run_loaded_week_one(*args, **kwargs):
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO bronze.loaded_weeks (week_start, source_sha256, rules_version, "
                              "source_rows) VALUES ('2010-03-01', 'x', 1, 0)"))
        return [W1, W2]

    monkeypatch.setattr(pipeline_flow.schedule, 'weeks_due', another_run_loaded_week_one)
    replay(engine, the_file(), date(2010, 3, 15))
    assert loaded(engine) == [W1, W2]
    assert silver_rows(engine) == 0   # week one was not loaded again, week two is empty
