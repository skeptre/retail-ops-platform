"""Small helpers that build invoice lines for the weekly tests.

All dates sit between 30 Nov 2009 and 5 Dec 2010, the weeks the test fixture
treats as "the file" (see small_data_gate).
"""
from datetime import date

import pandas as pd
from sqlalchemy import text

from src.ingest.extract import Extract
from src.orchestrate import replay
from src.orchestrate.pipeline_flow import load_weeks

SHA = 'f' * 64

# The five weeks of the small file used by the replay tests (see five_weeks in conftest).
W1, W2, W3, W4, W5 = (date(2010, 3, 1), date(2010, 3, 8), date(2010, 3, 15), date(2010, 3, 22), date(2010, 3, 29))

BASE = {
    'source_sheet': 'Year 2009-2010', 'description': 'HEART', 'customer_id': '13085',
    'country': 'United Kingdom', 'invoice_date': '2010-03-02 10:00:00',
    'invoice': '500001', 'stock_code': '85123A', 'quantity': '1', 'price': '2.5',
}


def make_lines(*rows) -> pd.DataFrame:
    """One line per dict; anything not given is filled from BASE. line_no counts up."""
    return pd.DataFrame([{**BASE, 'line_no': str(i + 1), **row} for i, row in enumerate(rows)])


def extract_of(*rows) -> Extract:
    return Extract(lines=make_lines(*rows), sha256=SHA, origin='file')


def the_file(bad_week_three=False) -> Extract:
    """Seven lines in five weeks. The week of 8 March is empty. Week three can hold one bad line."""
    third = {'invoice_date': '2010-03-16 10:00:00', 'invoice': '500003'}
    return extract_of(
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '500001'},
        {'invoice_date': '2010-03-03 10:00:00', 'invoice': '500002'},
        # nothing in the week of 8 March
        {**third, **({'quantity': 'abc'} if bad_week_three else {})},
        {'invoice_date': '2010-03-17 10:00:00', 'invoice': '500004'},
        {'invoice_date': '2010-03-23 10:00:00', 'invoice': '500005'},
        {'invoice_date': '2010-03-30 10:00:00', 'invoice': '500006'},
        {'invoice_date': '2010-03-31 10:00:00', 'invoice': '500007'},
    )


def write_workbook(path, lines: pd.DataFrame):
    """Save lines as a workbook shaped like the real file (one sheet), so the whole flow can read it."""
    from openpyxl import Workbook

    book = Workbook()
    sheet = book.active
    sheet.title = 'Year 2009-2010'
    sheet.append(['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Price', 'Customer ID', 'Country'])
    for line in lines.itertuples():
        sheet.append([line.invoice, line.stock_code, line.description, line.quantity, line.invoice_date,
                      line.price, line.customer_id, line.country])
    book.save(path)
    return path


def load_these_weeks(engine, lines, *weeks) -> dict:
    """Load the given Mondays (all in one transaction) the way a replay run does."""
    by_week = replay.split_weeks(lines)
    with engine.begin() as conn:
        return load_weeks(conn, by_week, [date.fromisoformat(week) for week in weeks], SHA)


def rows(engine, sql: str) -> list:
    with engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql))]


def scalar(engine, sql: str):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()
