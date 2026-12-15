"""Silver must quarantine values that cannot be stored, and label lines strictly.

Each case puts one bronze row in front of silver_order_lines.run and rolls
back afterwards, so nothing here changes the test database for other tests.
"""
from datetime import date, timedelta

import pandas as pd
import pytest
from sqlalchemy import text

from src.ingest.extract import Extract
from src.orchestrate.pipeline_flow import reload
from src.transform import silver_order_lines

GOOD = {
    'invoice': '500001', 'stock_code': '85123A', 'quantity': '1',
    'invoice_date': '2010-06-01 10:00:00', 'price': '2.50',
    'customer_id': '13085', 'country': 'United Kingdom',
}


def run_silver(engine, **changes) -> tuple:
    """Run one row through silver. Returns (quarantine reason, line_type)."""
    row = {**GOOD, **changes}
    try:
        day = date.fromisoformat(row['invoice_date'][:10])
    except ValueError:
        day = date(2010, 6, 1)   # an unreadable date: any week will do, the date is quarantined first
    monday = day - timedelta(days=day.weekday())
    with engine.connect() as conn:
        trans = conn.begin()
        conn.execute(text('TRUNCATE bronze.raw_order_lines, silver.order_lines RESTART IDENTITY'))
        conn.execute(text("""
            INSERT INTO bronze.raw_order_lines
                (line_no, invoice, stock_code, quantity, invoice_date, price, customer_id, country, business_week)
            VALUES ('1', :invoice, :stock_code, :quantity, :invoice_date, :price, :customer_id, :country,
                    :monday)
        """), {**row, 'monday': monday})
        silver_order_lines.run(conn, [monday])
        reason = conn.execute(text('SELECT _quarantine_reason FROM bronze.raw_order_lines')).scalar()
        line_type = conn.execute(text('SELECT line_type FROM silver.order_lines')).scalar()
        trans.rollback()
    return reason, line_type


@pytest.mark.parametrize('changes, reason', [
    ({'quantity': '1000001'}, 'quantity out of range'),
    ({'quantity': '-1000001'}, 'quantity out of range'),
    ({'price': '1000000'}, 'price out of range'),
    ({'price': '-1000000'}, 'price out of range'),
    ({'customer_id': '2147483648'}, 'customer id out of range'),
    ({'invoice_date': '2010-02-30 10:00:00'}, 'invoice date cannot be read'),
    ({'invoice_date': '2010-13-01 10:00'}, 'invoice date cannot be read'),
    ({'invoice_date': '2010-06-01 25:00:00'}, 'invoice date cannot be read'),
])
def test_a_value_that_cannot_be_stored_is_quarantined(engine, changes, reason):
    assert run_silver(engine, **changes) == (reason, None)


@pytest.mark.parametrize('changes', [
    {'quantity': '1000000'},
    {'price': '999999.999'},
    {'customer_id': '2147483647'},
    {'customer_id': '13085.0'},
    {'invoice_date': '2010-06-01 10:00'},
    {'invoice_date': '2012-02-29 10:00:00'},
])
def test_the_largest_storable_value_loads(engine, changes):
    reason, line_type = run_silver(engine, **changes)
    assert (reason, line_type) == (None, 'sale')


@pytest.mark.parametrize('changes, line_type', [
    ({}, 'sale'),
    ({'price': '0'}, 'adjustment'),                                # a free line is not a sale
    ({'price': '-5'}, 'adjustment'),
    ({'quantity': '-3'}, 'adjustment'),                            # stock written off
    ({'invoice': 'A500001'}, 'adjustment'),
    ({'invoice': 'C500001', 'quantity': '-2'}, 'cancellation'),
    ({'invoice': 'C500001', 'quantity': '2'}, 'adjustment'),       # C with positive quantity
    ({'invoice': 'C500001', 'quantity': '-2', 'price': '0'}, 'adjustment'),
    ({'invoice': 'C500001', 'quantity': '-2', 'price': '-1'}, 'adjustment'),
])
def test_line_type_follows_the_sign_rules(engine, changes, line_type):
    assert run_silver(engine, **changes) == (None, line_type)


def test_one_sold_and_a_thousand_returned_loads(engine, small_data_gate):
    """A return rate of 100,000.00 used to overflow gold and abort the load."""
    base = {
        'source_sheet': 'Year 2009-2010', 'description': 'HEART', 'customer_id': '13085',
        'country': 'United Kingdom', 'invoice_date': '2010-06-01 10:00:00', 'price': '2.5',
    }
    lines = pd.DataFrame([
        {**base, 'line_no': '1', 'invoice': '500001', 'stock_code': '85123A', 'quantity': '1'},
        {**base, 'line_no': '2', 'invoice': 'C500002', 'stock_code': '85123A', 'quantity': '-1000'},
    ])
    stats = reload(engine, Extract(lines=lines, sha256='x', origin='file'), None)
    assert stats['records_loaded'] == 2
    with engine.connect() as conn:
        rate = conn.execute(text(
            "SELECT return_rate FROM gold.product_returns WHERE stock_code = '85123A'"
        )).scalar()
    assert float(rate) == 100000.0
