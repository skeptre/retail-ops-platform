"""The download is bounded in time and size, and picks the one real workbook."""
import io
import threading
import time
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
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


def serve_redirects(monkeypatch, handler):
    """Run download_workbook against a handler instead of the network, keeping its redirect rules."""
    class ClientWithFakeServer(httpx.Client):
        def __init__(self, **kwargs):
            super().__init__(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(online_retail.httpx, 'Client', ClientWithFakeServer)


def test_a_redirect_from_https_to_http_is_refused_before_the_http_address_is_asked(workbook_path, tmp_path, monkeypatch):
    asked = []

    def handler(request):
        asked.append(str(request.url))
        if request.url.scheme == 'https':
            return httpx.Response(302, headers={'Location': 'http://mirror.example.test/file.xlsx'})
        return httpx.Response(200, content=workbook_path.read_bytes())

    serve_redirects(monkeypatch, handler)
    with pytest.raises(PipelineError, match='https to http'):
        online_retail.download_workbook('https://example.test/d.xlsx', tmp_path / 'out')
    assert asked == ['https://example.test/d.xlsx']


def test_a_redirect_from_https_to_another_https_address_is_followed(workbook_path, tmp_path, monkeypatch):
    def handler(request):
        if request.url.host == 'example.test':
            return httpx.Response(302, headers={'Location': 'https://mirror.example.test/file.xlsx'})
        return httpx.Response(200, stream=httpx.ByteStream(workbook_path.read_bytes()))   # streamed, like a real body

    serve_redirects(monkeypatch, handler)
    result = online_retail.download_workbook('https://example.test/d.xlsx', tmp_path / 'out')
    assert len(read_workbook(result)) == 14


class TrickleHandler(BaseHTTPRequestHandler):
    """Promises a big file and sends it one byte every 50 ms, for at most 8 seconds."""

    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Length', '1000000')
        self.end_headers()
        try:
            for _ in range(160):
                self.wfile.write(b'x')
                self.wfile.flush()
                time.sleep(0.05)
        except OSError:
            pass   # the client gave up, which is what the test wants

    def log_message(self, *args):
        pass


def test_a_server_that_trickles_bytes_cannot_hold_the_download_past_its_deadline(tmp_path):
    server = ThreadingHTTPServer(('127.0.0.1', 0), TrickleHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        started = time.monotonic()
        with pytest.raises(PipelineError, match='took longer than'):
            online_retail.download_workbook(f'http://127.0.0.1:{server.server_port}/file.xlsx',
                                            tmp_path / 'out', deadline_s=0.5)
        assert time.monotonic() - started < 3   # not after a full megabyte, which would take 20,000 seconds
    finally:
        server.shutdown()
        server.server_close()


class GzipHandler(BaseHTTPRequestHandler):
    """Answers with a compressed body: a few bytes that unpack to a lot, or to nothing."""

    def do_GET(self):
        import gzip

        body = gzip.compress(b'0' * 1_000_000)
        self.send_response(200)
        self.send_header('Content-Encoding', 'gzip')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def test_a_compressed_response_is_refused(tmp_path):
    """The file must arrive as it is: decoding is a second place for a bomb or an endless stream."""
    server = ThreadingHTTPServer(('127.0.0.1', 0), GzipHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(PipelineError, match='compressed'):
            online_retail.download_workbook(f'http://127.0.0.1:{server.server_port}/file.xlsx', tmp_path / 'out')
    finally:
        server.shutdown()
        server.server_close()
