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
