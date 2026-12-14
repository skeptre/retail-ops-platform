import json

import pytest

from src.ingest import extract as extract_module
from src.ingest.extract import LATEST_KEY, extract, parquet_key, raw_key
from src.storage import get_store
from src.storage.local import LocalStore


def test_extract_archives_raw_and_parsed_copies(workbook_path, tmp_path):
    store = LocalStore(tmp_path / 'landing')
    result = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work')

    assert len(result.lines) == 14
    assert result.origin == 'file'
    assert store.exists(raw_key(result.sha256))
    assert store.exists(parquet_key(result.sha256))
    assert json.loads(store.read_text(LATEST_KEY))['sha256'] == result.sha256


def test_second_extract_reuses_the_parsed_copy(workbook_path, tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    first = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work1')

    def fail(_path):
        raise AssertionError('the workbook should not be parsed twice')

    monkeypatch.setattr(extract_module.online_retail, 'read_workbook', fail)
    second = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work2')

    assert second.sha256 == first.sha256
    assert second.lines.equals(first.lines)


def test_falls_back_to_the_archive_when_the_download_fails(workbook_path, tmp_path, monkeypatch):
    store = LocalStore(tmp_path / 'landing')
    first = extract(store, source_file=workbook_path, work_dir=tmp_path / 'work1')

    def broken_download(url, dest_dir, timeout=300.0):
        raise ConnectionError('source site is down')

    monkeypatch.setattr(extract_module.online_retail, 'download_workbook', broken_download)
    second = extract(store, work_dir=tmp_path / 'work2')

    assert second.origin == 'archive'
    assert second.sha256 == first.sha256


def test_download_failure_without_an_archive_is_an_error(tmp_path, monkeypatch):
    def broken_download(url, dest_dir, timeout=300.0):
        raise ConnectionError('source site is down')

    monkeypatch.setattr(extract_module.online_retail, 'download_workbook', broken_download)
    with pytest.raises(ConnectionError):
        extract(LocalStore(tmp_path / 'landing'), work_dir=tmp_path / 'work')


def test_get_store_picks_local_by_default(tmp_path, monkeypatch):
    monkeypatch.delenv('LANDING_MODE', raising=False)
    monkeypatch.setenv('LANDING_DIR', str(tmp_path / 'landing'))
    assert isinstance(get_store(), LocalStore)


def test_get_store_rejects_unknown_mode(monkeypatch):
    monkeypatch.setenv('LANDING_MODE', 's3')
    with pytest.raises(ValueError):
        get_store()


def test_azure_mode_needs_an_account_name(monkeypatch):
    monkeypatch.setenv('LANDING_MODE', 'azure')
    monkeypatch.delenv('AZURE_STORAGE_ACCOUNT', raising=False)
    with pytest.raises(ValueError):
        get_store()
