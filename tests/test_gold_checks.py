"""Every gold check must be able to fail.

Each case loads the fixture workbook, changes ONE gold value inside a
transaction, and expects the quality gate to name the check that caught it.
"""
from datetime import date

import pytest
from sqlalchemy import text

from src.ingest.extract import extract
from src.orchestrate.loading import reload
from src.storage.local import LocalStore
from src.validate.quality_checks import QualityGateError, build_checks, run_checks

# The fixture workbook loads two weeks (1 Dec 2009 and 1 Dec 2010) and 14 lines.
FIXTURE_WEEKS = [date(2009, 11, 30), date(2010, 11, 29)]
FIXTURE_ROWS = 14

DAILY = "WHERE country = 'France'"
RETURNS = "WHERE stock_code = '22087'"


@pytest.fixture
def loaded(engine, workbook_path, tmp_path, small_data_gate):
    reload(engine, extract(LocalStore(tmp_path / 'landing'), source_file=workbook_path, work_dir=tmp_path / 'w'), None)


def corrupt_and_check(engine, sql: str) -> str:
    """Run one corrupting statement, then the gate. Returns the gate's message."""
    with engine.connect() as conn:
        trans = conn.begin()
        run_checks(conn, FIXTURE_WEEKS, FIXTURE_ROWS)  # a clean load passes
        conn.execute(text(sql))
        try:
            run_checks(conn, FIXTURE_WEEKS, FIXTURE_ROWS)
        except QualityGateError as exc:
            return str(exc)
        finally:
            trans.rollback()
    return ''


@pytest.mark.parametrize('sql', [
    f'UPDATE gold.daily_market_sales SET gross_revenue = gross_revenue * 100 {DAILY}',
    f'UPDATE gold.daily_market_sales SET returns_value = returns_value + 1 {DAILY}',
    f'UPDATE gold.daily_market_sales SET order_count = order_count + 1 {DAILY}',
    f'UPDATE gold.daily_market_sales SET units_sold = units_sold + 1 {DAILY}',
    f'UPDATE gold.daily_market_sales SET avg_order_value = 1 {DAILY}',
    f'UPDATE gold.daily_market_sales SET net_revenue = net_revenue + 5 {DAILY}',
    f'DELETE FROM gold.daily_market_sales {DAILY}',
    "INSERT INTO gold.daily_market_sales (report_date, country, gross_revenue, returns_value, net_revenue,"
    " order_count, units_sold) VALUES ('2009-12-03', 'Spain', 1, 0, 1, 1, 1)",
])
def test_a_wrong_daily_value_is_caught(engine, loaded, sql):
    assert 'daily_sales_match_silver' in corrupt_and_check(engine, sql)


@pytest.mark.parametrize('sql', [
    f'UPDATE gold.product_returns SET units_sold = units_sold + 1 {RETURNS}',
    f'UPDATE gold.product_returns SET units_returned = units_returned + 1 {RETURNS}',
    f'UPDATE gold.product_returns SET returns_value = returns_value * 2 {RETURNS}',
    "UPDATE gold.product_returns SET return_rate = 50 WHERE stock_code = '21232'",
    f'DELETE FROM gold.product_returns {RETURNS}',
    "INSERT INTO gold.product_returns (report_month, stock_code, units_sold, units_returned, returns_value)"
    " VALUES ('2009-12-01', '99999', 1, 0, 0)",
])
def test_a_wrong_product_returns_value_is_caught(engine, loaded, sql):
    assert 'product_returns_match_silver' in corrupt_and_check(engine, sql)


def test_the_checks_that_could_never_fail_are_gone():
    names = {check['name'] for check in build_checks(FIXTURE_WEEKS, FIXTURE_ROWS)}
    assert not names & {'every_bronze_row_accounted_for', 'sales_have_positive_quantity', 'no_future_invoices',
                      # the source check now guards the file size; the daily check covers revenue
                      'bronze_row_count_at_least_expected', 'silver_order_lines_not_empty',
                      'gold_revenue_matches_silver',
                      # after the first week gold is never empty, so this could not fail
                      'gold_product_returns_not_empty'}
    assert {'daily_sales_match_silver', 'product_returns_match_silver'} <= names
