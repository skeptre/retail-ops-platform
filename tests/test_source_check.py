"""A bad download must never reach the archive, and must not stop the run.

The loaded file is archived by its hash. When a new download is a web page, a
cut zip or a short file, extract() has to fall back to that archived copy.
"""
import zipfile
from datetime import date

import pandas as pd
import pytest
from openpyxl import Workbook

from src.errors import PipelineError
from src.ingest import extract as extract_module
from src.ingest.extract import extract, parquet_key, raw_key
from src.source import online_retail
from src.storage.local import LocalStore
from tests.conftest import HEADER, SHEET_2009
from tests.test_source import _serve

pytestmark = pytest.mark.usefixtures('small_data_gate')


def lines_between(first: str, last: str, rows: int) -> pd.DataFrame:
    dates = [first] + [f'{first[:8]}15 10:00:00'] * (rows - 2) + [last]
    return pd.DataFrame({'invoice_date': dates})


# ---- check_complete ------------------------------------------------------

def test_a_complete_file_passes_the_check(monkeypatch):
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 5)
    online_retail.check_complete(lines_between('2009-12-01 09:00:00', '2010-12-01 09:00:00', 5))


def test_a_short_file_fails_the_check(monkeypatch):
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 5)
    with pytest.raises(PipelineError, match='rows'):
        online_retail.check_complete(lines_between('2009-12-01 09:00:00', '2010-12-01 09:00:00', 4))


def test_a_file_that_stops_early_fails_the_check(monkeypatch):
    """A cut file with enough rows but no dates in the last week."""
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 5)
    with pytest.raises(PipelineError, match='last week'):
        online_retail.check_complete(lines_between('2009-12-01 09:00:00', '2010-08-29 09:00:00', 5))


def test_a_file_that_starts_late_fails_the_check(monkeypatch):
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 5)
    with pytest.raises(PipelineError, match='first week'):
        online_retail.check_complete(lines_between('2009-12-20 09:00:00', '2010-12-01 09:00:00', 5))


def test_stray_bad_dates_do_not_hide_the_real_range(monkeypatch):
    """The real file has a few wrong years; only the first and last week count."""
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 5)
    lines = lines_between('2009-12-01 09:00:00', '2010-12-01 09:00:00', 5)
    lines.loc[2, 'invoice_date'] = '1909-01-01 00:00:00'
    lines.loc[3, 'invoice_date'] = 'not a date'
    online_retail.check_complete(lines)


def test_the_real_file_range_is_week_aligned(monkeypatch):
    monkeypatch.undo()  # drop the small-file settings of small_data_gate
    assert online_retail.FIRST_WEEK == date(2009, 11, 30)
    assert online_retail.LAST_WEEK == date(2011, 12, 5)
    assert online_retail.FIRST_WEEK.weekday() == online_retail.LAST_WEEK.weekday() == 0


# ---- extract falls back --------------------------------------------------

@pytest.fixture
def archived(workbook_path, tmp_path):
    """A store that already holds one good, loaded copy of the file."""
    store = LocalStore(tmp_path / 'landing')
    first = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work1')
    return store, first


def short_workbook(tmp_path) -> bytes:
    wb = Workbook()
    sheet = wb.active
    sheet.append(HEADER)
    for row in SHEET_2009[:3]:
        sheet.append(row)
    path = tmp_path / 'short.xlsx'
    wb.save(path)
    return path.read_bytes()


def cut_zip(workbook_path, tmp_path) -> bytes:
    archive = tmp_path / 'full.zip'
    with zipfile.ZipFile(archive, 'w') as zf:
        zf.write(workbook_path, 'online_retail_II.xlsx')
    data = archive.read_bytes()
    return data[: len(data) // 2]


@pytest.mark.parametrize('kind', ['html page', 'cut zip', 'short file'])
def test_a_bad_download_falls_back_to_the_loaded_copy(kind, archived, workbook_path, tmp_path, monkeypatch):
    store, first = archived
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 14)
    payloads = {
        'html page': b'<html><body>Service temporarily unavailable</body></html>',
        'cut zip': cut_zip(workbook_path, tmp_path),
        'short file': short_workbook(tmp_path),
    }
    _serve(monkeypatch, payloads[kind])

    result = extract(store, 'https://example.test/data.zip', work_dir=tmp_path / 'work2',
                     loaded_sha=first.sha256, refresh=True)

    assert result.origin == 'archive'
    assert result.sha256 == first.sha256
    assert len(result.lines) == 14


def test_a_bad_download_is_never_archived(archived, tmp_path, monkeypatch):
    store, first = archived
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 14)
    short = short_workbook(tmp_path)
    _serve(monkeypatch, short)
    short_sha = online_retail.sha256_of(_write(tmp_path / 'short_copy.xlsx', short))

    extract(store, 'https://example.test/data.xlsx', work_dir=tmp_path / 'work2',
            loaded_sha=first.sha256, refresh=True)

    assert not store.exists(raw_key(short_sha))
    assert not store.exists(parquet_key(short_sha))


def test_a_bad_download_without_a_loaded_copy_is_an_error(tmp_path, monkeypatch):
    _serve(monkeypatch, b'<html>nope</html>')
    with pytest.raises(PipelineError, match='zip'):
        extract(LocalStore(tmp_path / 'landing'), 'https://example.test/data.zip', work_dir=tmp_path / 'w')


def test_a_loaded_copy_missing_from_the_archive_says_so(tmp_path, monkeypatch):
    _serve(monkeypatch, b'<html>nope</html>')
    with pytest.raises(PipelineError, match='archived copy'):
        extract(LocalStore(tmp_path / 'landing'), 'https://example.test/data.zip',
                work_dir=tmp_path / 'w', loaded_sha='ab' * 32, refresh=True)


def test_a_missing_archive_is_replaced_by_a_download_of_the_same_file(workbook_path, tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    _serve(monkeypatch, workbook_path.read_bytes())

    result = extract(store, 'https://example.test/data.xlsx', work_dir=tmp_path / 'w',
                     loaded_sha=online_retail.sha256_of(workbook_path))

    assert (result.origin, len(result.lines)) == ('download', 14)
    assert store.exists(raw_key(result.sha256))   # the archive is whole again


@pytest.mark.parametrize('served', [short_workbook, lambda tmp_path: b'<html>down</html>'])
def test_a_missing_archive_and_a_download_of_another_file_stops_with_the_archive_message(
        served, workbook_path, tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 14)
    _serve(monkeypatch, served(tmp_path))

    with pytest.raises(PipelineError, match='No archived copy of the loaded source'):
        extract(store, 'https://example.test/data.xlsx', work_dir=tmp_path / 'w',
                loaded_sha=online_retail.sha256_of(workbook_path))
    assert not (tmp_path / 'landing' / 'raw').exists()


def test_a_normal_run_reads_the_archive_and_does_not_download(archived, tmp_path, monkeypatch):
    store, first = archived

    def no_download(*args, **kwargs):
        raise AssertionError('a normal run must not download')

    monkeypatch.setattr(online_retail, 'download_workbook', no_download)
    result = extract(store, work_dir=tmp_path / 'work2', loaded_sha=first.sha256)
    assert (result.origin, result.sha256) == ('archive', first.sha256)


def test_no_latest_pointer_is_written(archived):
    store, _ = archived
    assert store.read_text('raw/online_retail_ii/_latest.json') is None


def test_a_new_rules_version_parses_the_workbook_again(workbook_path, tmp_path, monkeypatch):
    """A parser fix must not be hidden by an old cached Parquet file."""
    store = LocalStore(tmp_path / 'landing')
    first = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work1')
    assert store.exists(parquet_key(first.sha256))

    monkeypatch.setattr(online_retail, 'RULES_VERSION', online_retail.RULES_VERSION + 1)
    parsed = []
    real = online_retail.read_workbook
    monkeypatch.setattr(extract_module.online_retail, 'read_workbook', lambda p: parsed.append(p) or real(p))
    extract(store, source_file=workbook_path, work_dir=tmp_path / 'work2')

    assert len(parsed) == 1
    assert store.exists(parquet_key(first.sha256))


# ---- atomic writes -------------------------------------------------------

def test_a_failed_upload_leaves_no_partial_file(tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    source = _write(tmp_path / 'big.bin', b'x' * 1000)

    def half_copy(src, dst):
        with open(dst, 'wb') as fh:
            fh.write(b'x' * 10)
        raise OSError('disk full')

    monkeypatch.setattr('src.storage.local.shutil.copyfile', half_copy)
    with pytest.raises(OSError):
        store.upload(source, 'landing/a/order_lines.parquet')

    assert not store.exists('landing/a/order_lines.parquet')
    assert [p for p in (tmp_path / 'landing').rglob('*') if p.is_file()] == []


def test_a_failed_upload_keeps_the_previous_file(tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    store.upload(_write(tmp_path / 'good.bin', b'good'), 'k/file.bin')

    def half_copy(src, dst):
        with open(dst, 'wb') as fh:
            fh.write(b'xx')
        raise OSError('disk full')

    monkeypatch.setattr('src.storage.local.shutil.copyfile', half_copy)
    with pytest.raises(OSError):
        store.upload(_write(tmp_path / 'new.bin', b'new'), 'k/file.bin')

    assert (tmp_path / 'landing' / 'k' / 'file.bin').read_bytes() == b'good'


def _write(path, data: bytes):
    path.write_bytes(data)
    return path


# ---- a damaged Parquet copy ----------------------------------------------

def damage_parquet(store, sha256):
    path = store.root / parquet_key(sha256)
    path.write_bytes(path.read_bytes()[:50])  # a copy cut short


def test_a_damaged_parquet_copy_is_rebuilt_from_the_workbook(archived, workbook_path, tmp_path):
    store, first = archived
    damage_parquet(store, first.sha256)

    again = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work2')

    assert again.lines.equals(first.lines)
    assert pd.read_parquet(store.root / parquet_key(first.sha256)).equals(first.lines)  # replaced


def test_a_damaged_parquet_copy_does_not_break_the_fallback(archived, tmp_path, monkeypatch):
    store, first = archived
    damage_parquet(store, first.sha256)
    _serve(monkeypatch, b'<html>down</html>')

    result = extract(store, 'https://example.test/d.zip', work_dir=tmp_path / 'work2',
                     loaded_sha=first.sha256, refresh=True)

    assert (result.origin, result.sha256) == ('archive', first.sha256)
    assert result.lines.equals(first.lines)
