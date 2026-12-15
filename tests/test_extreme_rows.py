"""The largest rows silver accepts must load all the way to gold.

Silver limits quantity, price and customer id one by one. Gold adds many lines
together, so its columns must be wide enough for any sum. These tests go
through reload(), the same path as a real run.
"""
import pandas as pd
import pytest
from sqlalchemy import text

from src.ingest.extract import Extract
from src.orchestrate.pipeline_flow import reload

BASE = {
    'source_sheet': 'Year 2009-2010', 'description': 'D', 'customer_id': '13085',
    'country': 'United Kingdom', 'invoice_date': '2010-06-01 10:00:00',
    'invoice': '500001', 'stock_code': '85123A', 'quantity': '1', 'price': '1',
}


def load(engine, rows) -> dict:
    lines = pd.DataFrame([{**BASE, 'line_no': str(i + 1), **row} for i, row in enumerate(rows)])
    return reload(engine, Extract(lines=lines, sha256='x', origin='file'), None)


@pytest.fixture(autouse=True)
def small(small_data_gate):
    pass


def gold(engine, sql):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()


def test_the_largest_possible_lines_sum_without_overflow(engine):
    biggest = {'quantity': '1000000', 'price': '999999.999'}
    stats = load(engine, [{**biggest, 'invoice': '500001'}, {**biggest, 'invoice': '500002'}])
    assert stats['records_loaded'] == 2
    # two lines of 999,999,999,000.00 on one day: more than NUMERIC(14,2) holds
    assert gold(engine, 'SELECT gross_revenue FROM gold.daily_market_sales') == 1999999998000
    assert gold(engine, 'SELECT avg_order_value FROM gold.daily_market_sales') == 999999999000


def test_units_sold_can_pass_the_int_limit(engine):
    rows = [{'quantity': '1000000', 'price': '1', 'invoice': str(500000 + i)} for i in range(2200)]
    load(engine, rows)
    assert gold(engine, 'SELECT units_sold FROM gold.daily_market_sales') == 2_200_000_000
    assert gold(engine, 'SELECT units_sold FROM gold.product_returns') == 2_200_000_000


def test_a_huge_return_rate_fits(engine):
    load(engine, [
        {'quantity': '1', 'invoice': '500001'},
        {'quantity': '-1000000', 'invoice': 'C500002'},
    ])
    assert gold(engine, 'SELECT return_rate FROM gold.product_returns') == 100000000


@pytest.mark.parametrize('field, value, reason', [
    ('stock_code', 'X' * 6000, 'stock code too long'),
    ('invoice', '5' * 6000, 'invoice number too long'),
    ('country', 'Y' * 6000, 'country too long'),
])
def test_an_over_long_value_is_quarantined_not_fatal(engine, field, value, reason):
    stats = load(engine, [{'invoice': '500001'}, {'invoice': '500002', field: value}])
    assert (stats['records_loaded'], stats['records_quarantined']) == (1, 1)
    assert gold(engine, "SELECT _quarantine_reason FROM bronze.raw_order_lines WHERE _is_quarantined") == reason
