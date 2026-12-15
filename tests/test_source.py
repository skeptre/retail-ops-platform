import zipfile

import pytest

from src.errors import PipelineError
from src.source import online_retail
from src.source.online_retail import read_workbook


def test_reads_both_sheets_and_drops_the_overlap(workbook_path):
    lines = read_workbook(workbook_path)
    # 12 + 3 rows in the file, one of them repeated on the second sheet
    assert len(lines) == 14
    assert (lines['invoice'] == '536365').sum() == 1


def test_columns_are_renamed_and_everything_is_text(workbook_path):
    lines = read_workbook(workbook_path)
    assert list(lines.columns) == online_retail.COLUMNS
    first = lines.iloc[0]
    assert first['invoice'] == '489434'
    assert first['stock_code'] == '85048'
    assert first['quantity'] == '12'
    assert first['price'] == '6.95'
    assert first['invoice_date'] == '2009-12-01 07:45:00'
    assert first['customer_id'] in ('13085', '13085.0')
    assert first['country'] == 'United Kingdom'


def test_line_numbers_are_unique_and_stable(workbook_path):
    first_read = read_workbook(workbook_path)
    second_read = read_workbook(workbook_path)
    assert first_read['line_no'].is_unique
    assert first_read['line_no'].tolist() == [str(n) for n in range(1, 15)]
    assert first_read['line_no'].tolist() == second_read['line_no'].tolist()


def test_missing_values_stay_missing(workbook_path):
    lines = read_workbook(workbook_path)
    guest = lines[lines['invoice'] == '489435'].iloc[0]
    assert guest['customer_id'] is None or guest['customer_id'] != guest['customer_id']


def test_sha256_changes_with_content(tmp_path):
    a = tmp_path / 'a.bin'
    b = tmp_path / 'b.bin'
    a.write_bytes(b'one')
    b.write_bytes(b'two')
    assert online_retail.sha256_of(a) == online_retail.sha256_of(a)
    assert online_retail.sha256_of(a) != online_retail.sha256_of(b)


def test_download_unpacks_a_zip(workbook_path, tmp_path, monkeypatch):
    archive = tmp_path / 'dataset.zip'
    with zipfile.ZipFile(archive, 'w') as zf:
        zf.write(workbook_path, 'online_retail_II.xlsx')
    _serve(monkeypatch, archive.read_bytes())

    result = online_retail.download_workbook('https://example.test/data.zip', tmp_path / 'out')
    assert result.name == 'online_retail_II.xlsx'
    assert len(read_workbook(result)) == 14


def test_download_accepts_a_plain_xlsx(workbook_path, tmp_path, monkeypatch):
    _serve(monkeypatch, workbook_path.read_bytes())
    result = online_retail.download_workbook('https://example.test/data.xlsx', tmp_path / 'out')
    assert len(read_workbook(result)) == 14


def test_a_sheet_name_cannot_write_a_log_command_or_a_new_line(tmp_path, caplog):
    """The sheet name comes from the file, so it is shown quoted, with its special characters escaped."""
    from openpyxl import Workbook
    from tests.conftest import HEADER, SHEET_2009

    name = 'Year\n## <b>bold'
    book = Workbook()
    sheet = book.active
    sheet.title = name
    sheet.append(HEADER)
    sheet.append(SHEET_2009[0])
    wrong = book.create_sheet('Year 2')
    wrong.append(['Invoice', 'Surprise'])
    book.save(tmp_path / 'odd.xlsx')

    caplog.set_level('INFO')
    with pytest.raises(PipelineError) as caught:
        read_workbook(tmp_path / 'odd.xlsx')

    shown = [record.getMessage() for record in caplog.records] + [str(caught.value)]
    assert any(repr(name) in line for line in shown), shown
    assert not any('\n' in line for line in shown), shown


def test_a_workbook_that_unpacks_to_far_more_than_it_should_is_not_parsed(workbook_path, tmp_path, monkeypatch):
    """An .xlsx is a zip, and a few KB of zip can hold gigabytes of XML that parsing would load into memory."""
    bomb = tmp_path / 'bomb.xlsx'
    bomb.write_bytes(workbook_path.read_bytes())
    with zipfile.ZipFile(bomb, 'a', zipfile.ZIP_DEFLATED) as archive:
        archive.writestr('xl/worksheets/sheet9.xml', b'0' * 5_000_000)   # a few KB once zipped
    monkeypatch.setattr(online_retail, 'MAX_UNPACKED_BYTES', 1_000_000)

    assert len(read_workbook(workbook_path)) == 14   # the real fixture is far below the limit
    with pytest.raises(PipelineError, match='unpacks to more than'):
        read_workbook(bomb)


def _serve(monkeypatch, payload: bytes):
    """Replace the network call with a canned response."""
    class FakeResponse:
        headers = {}

        def raise_for_status(self):
            pass

        def iter_raw(self):
            yield payload

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    class FakeClient:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def stream(self, *args, **kwargs):
            return FakeResponse()

    monkeypatch.setattr(online_retail.httpx, 'Client', FakeClient)
