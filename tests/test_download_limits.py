"""The download is bounded in time and size, and picks the one real workbook."""
import io
import zipfile

import pytest

from src.errors import PipelineError
from src.source import online_retail
from src.source.online_retail import read_workbook
from tests.test_source import _serve


def make_zip(members: dict) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def test_a_download_over_the_size_limit_is_refused(workbook_path, tmp_path, monkeypatch):
    _serve(monkeypatch, workbook_path.read_bytes())
    with pytest.raises(PipelineError, match='larger than'):
        online_retail.download_workbook('https://example.test/d.xlsx', tmp_path / 'out', max_bytes=1000)


def test_a_workbook_that_unpacks_over_the_limit_is_refused(tmp_path, monkeypatch):
    _serve(monkeypatch, make_zip({'big.xlsx': b'0' * 50_000}))   # a few hundred bytes zipped
    with pytest.raises(PipelineError, match='unpacks to more than'):
        online_retail.download_workbook('https://example.test/d.zip', tmp_path / 'out', max_bytes=10_000)


def test_a_download_that_takes_too_long_is_stopped(workbook_path, tmp_path, monkeypatch):
    _serve(monkeypatch, workbook_path.read_bytes())
    with pytest.raises(PipelineError, match='took longer than'):
        online_retail.download_workbook('https://example.test/d.xlsx', tmp_path / 'out', deadline_s=-1)


def test_mac_resource_files_are_not_the_workbook(workbook_path, tmp_path, monkeypatch):
    junk = b'not a workbook'
    _serve(monkeypatch, make_zip({
        '__MACOSX/._online_retail_II.xlsx': junk,
        'online_retail_II.xlsx': workbook_path.read_bytes(),
        '._other.xlsx': junk,
    }))
    result = online_retail.download_workbook('https://example.test/d.zip', tmp_path / 'out')
    assert len(read_workbook(result)) == 14


@pytest.mark.parametrize('members', [
    {'__MACOSX/._a.xlsx': b'x'},                       # only a resource file: no workbook
    {'a.xlsx': b'x', 'b.xlsx': b'y'},                  # two workbooks: which one?
    {'readme.txt': b'x'},
])
def test_exactly_one_real_workbook_is_required(members, tmp_path, monkeypatch):
    _serve(monkeypatch, make_zip(members))
    with pytest.raises(PipelineError, match='exactly one'):
        online_retail.download_workbook('https://example.test/d.zip', tmp_path / 'out')
