"""Silver keeps the description of each line, because product names are built from it."""

from datetime import date

import pytest
from sqlalchemy import text

from src.transform import silver_order_lines


@pytest.mark.parametrize('raw, kept', [
    ('HEART', 'HEART'),
    ('  HEART  ', 'HEART'),
    ('   ', None),
    ('', None),
    (None, None),
])
def test_the_description_is_trimmed_and_empty_becomes_null(engine, raw, kept):
    with engine.connect() as conn:
        trans = conn.begin()
        conn.execute(text('TRUNCATE bronze.raw_order_lines, silver.order_lines RESTART IDENTITY'))
        conn.execute(text("""
            INSERT INTO bronze.raw_order_lines
                (line_no, invoice, stock_code, quantity, invoice_date, price, country, description, business_week)
            VALUES ('1', '500001', '85123A', '1', '2010-06-01 10:00:00', '2.5', 'France', :d, '2010-05-31')
        """), {'d': raw})
        silver_order_lines.run(conn, [date(2010, 5, 31)])
        stored = conn.execute(text('SELECT description FROM silver.order_lines')).scalar()
        trans.rollback()
    assert stored == kept
