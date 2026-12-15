"""A week load rebuilds only the slice of silver and gold that the week touches."""
import pytest
from sqlalchemy import text

from src.transform import silver_order_lines
from src.validate.quality_checks import QualityGateError
from tests.lines import load_these_weeks, make_lines, rows, scalar

FEB_WEEK = '2010-02-22'    # 22-28 Feb
MARCH_WEEK = '2010-03-01'  # 1-7 Mar
LATER_MARCH_WEEK = '2010-03-08'
STRADDLE_WEEK = '2010-03-29'   # 29 Mar to 4 Apr


@pytest.fixture(autouse=True)
def start_empty(empty_pipeline, small_data_gate):
    pass


def refreshed(engine, month: str):
    return rows(engine, f"SELECT stock_code, _refreshed_at FROM gold.product_returns WHERE report_month = '{month}'")


def test_loading_march_leaves_february_unchanged(engine):
    lines = make_lines(
        {'invoice_date': '2010-02-23 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500002', 'stock_code': '22087'},
    )
    load_these_weeks(engine, lines, FEB_WEEK)
    february = refreshed(engine, '2010-02-01')
    daily_before = rows(engine, 'SELECT report_date, _refreshed_at FROM gold.daily_market_sales')

    load_these_weeks(engine, lines, MARCH_WEEK)

    assert refreshed(engine, '2010-02-01') == february
    assert rows(engine, "SELECT report_date, _refreshed_at FROM gold.daily_market_sales "
                        "WHERE report_date < '2010-03-01'") == daily_before
    assert scalar(engine, "SELECT COUNT(*) FROM gold.product_returns WHERE report_month = '2010-03-01'") == 1


def test_a_second_week_of_the_same_month_adds_to_that_month(engine):
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500001', 'quantity': '4'},
        {'invoice_date': '2010-03-09 10:00:00', 'invoice': '500002', 'quantity': '6'},
    )
    load_these_weeks(engine, lines, MARCH_WEEK)
    load_these_weeks(engine, lines, LATER_MARCH_WEEK)
    assert scalar(engine, "SELECT units_sold FROM gold.product_returns WHERE report_month = '2010-03-01'") == 10


def test_a_week_over_a_month_end_rebuilds_both_months(engine):
    lines = make_lines(
        {'invoice_date': '2010-03-30 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2010-04-02 10:00:00', 'invoice': '500002'},
    )
    load_these_weeks(engine, lines, STRADDLE_WEEK)
    months = rows(engine, 'SELECT report_month::TEXT FROM gold.product_returns ORDER BY 1')
    assert months == [('2010-03-01',), ('2010-04-01',)]


def test_a_date_outside_its_week_is_quarantined(engine):
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500001'},
        {'invoice_date': '1909-03-02 10:00:00', 'invoice': '500002'},   # joins the week above it
    )
    stats = load_these_weeks(engine, lines, MARCH_WEEK)
    assert (stats['records_loaded'], stats['records_quarantined']) == (1, 1)
    assert scalar(engine, 'SELECT _quarantine_reason FROM bronze.raw_order_lines WHERE _is_quarantined') == \
        'invoice date is outside its week'


def test_a_future_year_keeps_its_own_reason(engine):
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2091-03-02 10:00:00', 'invoice': '500002'},
    )
    load_these_weeks(engine, lines, MARCH_WEEK)
    assert scalar(engine, 'SELECT _quarantine_reason FROM bronze.raw_order_lines WHERE _is_quarantined') == \
        'invoice date is in the future'


def test_the_rate_check_judges_the_worst_week_not_the_average(engine, monkeypatch):
    """One bad week among many good lines must not be hidden by them."""
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '10')
    good = [{'invoice_date': '2010-03-09 10:00:00', 'invoice': str(600000 + i)} for i in range(100)]
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2010-03-02 11:00:00', 'invoice': '500002', 'quantity': 'abc'},   # 1 of 2 = 50%
        *good,
    )
    with pytest.raises(QualityGateError, match='quarantine_rate_within_limit'):
        load_these_weeks(engine, lines, MARCH_WEEK, LATER_MARCH_WEEK)   # overall 1 of 102 would pass


def test_the_gate_judges_each_week_on_its_own(engine, monkeypatch):
    """Weeks loaded earlier do not dilute a bad week that comes later."""
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '10')
    lines = make_lines(
        *[{'invoice_date': '2010-03-02 10:00:00', 'invoice': str(600000 + i)} for i in range(200)],
        {'invoice_date': '2010-03-09 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2010-03-09 11:00:00', 'invoice': '500002', 'quantity': 'abc'},
    )
    load_these_weeks(engine, lines, MARCH_WEEK)
    with pytest.raises(QualityGateError, match='quarantine_rate_within_limit'):
        load_these_weeks(engine, lines, LATER_MARCH_WEEK)
    assert scalar(engine, 'SELECT COUNT(*) FROM bronze.loaded_weeks') == 1


def test_a_silver_row_that_went_missing_fails_the_gate(engine, monkeypatch):
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00'},
        {'invoice_date': '2010-03-03 10:00:00', 'invoice': '500002'},
    )
    original = silver_order_lines.run

    def lose_a_row(conn, weeks):
        result = original(conn, weeks)
        conn.execute(text("DELETE FROM silver.order_lines WHERE invoice_no = '500002'"))
        return result

    monkeypatch.setattr(silver_order_lines, 'run', lose_a_row)
    with pytest.raises(QualityGateError, match='source_rows_equal_silver_plus_quarantined'):
        load_these_weeks(engine, lines, MARCH_WEEK)
