"""The two sheets share some invoices. They must be identical, or we stop."""
from datetime import datetime

import pytest
from openpyxl import Workbook

from src.errors import PipelineError
from src.source.online_retail import read_workbook
from tests.conftest import HEADER

DATE = datetime(2010, 12, 1, 8, 26)
LINE_A = [536365, '85123A', 'WHITE HEART', 6, DATE, 2.55, 17850, 'United Kingdom']
LINE_B = [536365, '71053', 'WHITE METAL LANTERN', 6, DATE, 3.39, 17850, 'United Kingdom']
OTHER = [536400, '22633', 'HAND WARMER', 6, DATE, 1.85, 17850, 'United Kingdom']


def book(path, first_rows, second_rows, second_header=None):
    wb = Workbook()
    first = wb.active
    first.title = 'Year 2009-2010'
    first.append(HEADER)
    for row in first_rows:
        first.append(row)
    second = wb.create_sheet('Year 2010-2011')
    second.append(second_header or HEADER)
    for row in second_rows:
        second.append(row)
    wb.save(path)
    return path


def test_identical_shared_invoices_are_dropped_from_the_second_sheet(tmp_path):
    path = book(tmp_path / 'a.xlsx', [LINE_A, LINE_B], [LINE_A, LINE_B, OTHER])
    lines = read_workbook(path)
    assert list(lines['invoice']) == ['536365', '536365', '536400']


def test_a_shared_invoice_with_extra_lines_stops_the_load(tmp_path):
    """The second sheet has a line the first does not: dropping it would lose data."""
    path = book(tmp_path / 'b.xlsx', [LINE_A], [LINE_A, LINE_B])
    with pytest.raises(PipelineError) as caught:
        read_workbook(path)
    message = str(caught.value)
    assert '1 invoices' in message and '1 lines' in message and '2 lines' in message


def test_a_shared_invoice_with_a_changed_value_stops_the_load(tmp_path):
    changed = [*LINE_A[:3], 7, *LINE_A[4:]]   # quantity 7 instead of 6
    path = book(tmp_path / 'c.xlsx', [LINE_A, OTHER], [changed])
    with pytest.raises(PipelineError, match='differ'):
        read_workbook(path)


def test_a_renamed_header_stops_the_load(tmp_path):
    header = ['Invoice', 'StockCode', 'Description', 'Qty', 'InvoiceDate', 'Price', 'Customer ID', 'Country']
    path = book(tmp_path / 'd.xlsx', [LINE_A], [OTHER], second_header=header)
    with pytest.raises(PipelineError, match='Qty|quantity'):
        read_workbook(path)


def test_an_extra_column_stops_the_load(tmp_path):
    path = book(tmp_path / 'e.xlsx', [LINE_A], [OTHER], second_header=[*HEADER[:-1], 'Country', 'Discount'])
    with pytest.raises(PipelineError, match='Discount'):
        read_workbook(path)


def test_the_same_lines_in_a_different_order_are_still_identical(tmp_path):
    """In the real file 7 shared invoices list their lines in another order on the second sheet."""
    path = book(tmp_path / 'f.xlsx', [LINE_A, LINE_B], [LINE_B, LINE_A, OTHER])
    lines = read_workbook(path)
    assert list(lines['stock_code']) == ['85123A', '71053', '22633']   # the first sheet's order is kept
