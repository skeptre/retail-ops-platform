"""UCI Online Retail II: download and read the source workbook.

The workbook has two sheets ("Year 2009-2010" and "Year 2010-2011") with the
columns Invoice, StockCode, Description, Quantity, InvoiceDate, Price,
Customer ID and Country. The sheets overlap for the first days of December
2010, so the same invoices appear on both.

Everything is read as text. Typing happens later, in SQL, so the bronze layer
keeps exactly what the file said.

Dataset: Chen, D. (2012). Online Retail II. UCI Machine Learning Repository.
https://doi.org/10.24432/C5CG6D (CC BY 4.0)
"""
import hashlib
import logging
import re
import time
import zipfile
from datetime import date, timedelta
from pathlib import Path, PurePosixPath

import httpx
import pandas as pd

from src.errors import PipelineError

logger = logging.getLogger(__name__)

DEFAULT_SOURCE_URL = 'https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip'
WORKBOOK_NAME = 'online_retail_II.xlsx'

# Raise this number whenever read_workbook or a transform changes what it
# produces. The parsed Parquet copy is stored under it, so an old copy made by
# the old rules is never used again.
RULES_VERSION = 1

# The real file starts on Tue 1 Dec 2009 and ends on Fri 9 Dec 2011. These are
# the Mondays of those two weeks. They are fixed on purpose: a file that does
# not reach both of them is cut, whatever its own dates say.
FIRST_WEEK = date(2009, 11, 30)
LAST_WEEK = date(2011, 12, 5)
MIN_SOURCE_ROWS = 1_000_000

# The real file is 45 MB. These limits stop a wrong or hostile link from filling
# the disk or hanging the run.
MAX_FILE_BYTES = 200 * 1024 * 1024
DOWNLOAD_DEADLINE_S = 600

# The workbook is a zip too, and parsing it loads its XML into memory. The real
# file unpacks to 317 MB (two sheets of about 160 MB); this leaves room for
# three times that and no more.
MAX_UNPACKED_BYTES = 1024 * 1024 * 1024

# Normalised header (lowercase, letters and digits only) -> our column name.
# The older "Online Retail" file uses InvoiceNo / UnitPrice / CustomerID, so
# those spellings are accepted too.
HEADER_MAP = {
    'invoice': 'invoice',
    'invoiceno': 'invoice',
    'stockcode': 'stock_code',
    'description': 'description',
    'quantity': 'quantity',
    'invoicedate': 'invoice_date',
    'price': 'price',
    'unitprice': 'price',
    'customerid': 'customer_id',
    'country': 'country',
}

COLUMNS = [
    'source_sheet', 'line_no', 'invoice', 'stock_code', 'description',
    'quantity', 'invoice_date', 'price', 'customer_id', 'country',
]


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def download_workbook(
    url: str,
    dest_dir: Path,
    timeout: float = 60.0,
    max_bytes: int = MAX_FILE_BYTES,
    deadline_s: float = DOWNLOAD_DEADLINE_S,
) -> Path:
    """Download the dataset and return the path of the .xlsx file.

    The UCI link serves a zip with the workbook inside. A direct .xlsx link
    works too. The whole download must finish within deadline_s (httpx's own
    timeout only limits each wait, so a slow trickle could go on for ever). The
    clock is read after every piece of the body that arrives, however small,
    and the body is read as sent (a compressed response is refused). A server
    that trickles its headers is held only by httpx's timeout for each wait.
    Neither the download nor the unpacked workbook may pass max_bytes.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    download_path = dest_dir / 'download.bin'
    deadline = time.monotonic() + deadline_s

    logger.info(f'Downloading {url}')
    received = 0
    hooks = {'request': [_refuse_http_after_https(url)]}
    with httpx.Client(follow_redirects=True, timeout=timeout, event_hooks=hooks) as client:
        with client.stream('GET', url, headers={'Accept-Encoding': 'identity'}) as response:
            response.raise_for_status()
            if response.headers.get('content-encoding', 'identity').lower() != 'identity':
                raise PipelineError('The download is compressed on the way, which is not allowed')
            with open(download_path, 'wb') as fh:
                for chunk in response.iter_raw():
                    received += len(chunk)
                    if received > max_bytes:
                        raise PipelineError(f'The download is larger than {max_bytes // (1024 * 1024)} MB')
                    if time.monotonic() > deadline:
                        raise PipelineError(f'The download took longer than {deadline_s:.0f} seconds')
                    fh.write(chunk)

    # A web page, an error message or a cut zip are all answered with 200 by
    # some servers. A real zip or xlsx file always passes this test.
    if not zipfile.is_zipfile(download_path):
        raise PipelineError('The download is not a zip or Excel file (a web page or a cut file?)')

    workbook_path = dest_dir / WORKBOOK_NAME
    if not _is_xlsx(download_path):
        _unpack_workbook(download_path, workbook_path, max_bytes)
        download_path.unlink()
    else:
        download_path.replace(workbook_path)

    logger.info(f'Workbook saved to {workbook_path} ({workbook_path.stat().st_size:,} bytes)')
    return workbook_path


def _refuse_http_after_https(url: str):
    """A hook for httpx that stops a download which started on https from going to plain http.

    It runs before each request, redirects included, so the http address is
    never asked.
    """
    started_on_https = httpx.URL(url).scheme == 'https'

    def check(request: httpx.Request) -> None:
        if started_on_https and request.url.scheme != 'https':
            raise PipelineError('The download was redirected from https to http, which is not allowed')

    return check


def _unpack_workbook(zip_path: Path, workbook_path: Path, max_bytes: int) -> None:
    """Copy the one real .xlsx out of the zip, counting the bytes as they come out."""
    with zipfile.ZipFile(zip_path) as archive:
        members = [
            m for m in archive.infolist()
            if not m.is_dir()
            and m.filename.lower().endswith('.xlsx')
            and not m.filename.startswith('__MACOSX/')           # macOS resource copies
            and not PurePosixPath(m.filename).name.startswith('._')
        ]
        if len(members) != 1:
            raise PipelineError(f'The downloaded zip must hold exactly one .xlsx file, found {len(members)}')
        unpacked = 0
        with archive.open(members[0]) as src, open(workbook_path, 'wb') as dst:
            for chunk in iter(lambda: src.read(1024 * 1024), b''):
                unpacked += len(chunk)
                if unpacked > max_bytes:
                    raise PipelineError(f'The workbook unpacks to more than {max_bytes // (1024 * 1024)} MB')
                dst.write(chunk)


def _is_xlsx(path: Path) -> bool:
    """An .xlsx file is itself a zip, so look for the workbook part inside."""
    try:
        with zipfile.ZipFile(path) as archive:
            return 'xl/workbook.xml' in archive.namelist()
    except zipfile.BadZipFile:
        return False


def check_complete(lines: pd.DataFrame) -> None:
    """Refuse a file that is cut short, before anything is archived or loaded.

    A cut file can still be a valid workbook with 900,000 good rows, so the
    row count alone is not enough: the dates must also reach the first and the
    last week of the real file. A few wrong years inside the file do not matter.
    """
    if len(lines) < MIN_SOURCE_ROWS:
        raise PipelineError(f'The source has {len(lines):,} rows, expected at least {MIN_SOURCE_ROWS:,}')

    # ISO dates sort like text, so the first ten characters can be compared as they are.
    days = lines['invoice_date'].str[:10]
    for name, monday in (('first', FIRST_WEEK), ('last', LAST_WEEK)):
        sunday = monday + timedelta(days=6)
        if not days.between(monday.isoformat(), sunday.isoformat()).any():
            raise PipelineError(f'The source has no lines in its {name} week (from {monday})')


def _normalise_header(name: str) -> str:
    return re.sub(r'[^a-z0-9]', '', str(name).lower())


def _clean_sheet(sheet_name: str, frame: pd.DataFrame) -> pd.DataFrame:
    """Map the headers to our names and stop if the columns are not exactly the expected ones."""
    frame = frame.rename(columns={c: HEADER_MAP.get(_normalise_header(c), c) for c in frame.columns})
    expected = COLUMNS[2:]
    missing = [c for c in expected if c not in frame.columns]
    unexpected = [str(c) for c in frame.columns if c not in expected]
    if missing or unexpected:
        raise PipelineError(
            f'Sheet {sheet_name!r} does not have the expected columns: '
            f'missing {missing or "none"}, unexpected {unexpected or "none"}'
        )
    return frame[expected].dropna(how='all').copy()


def _drop_shared_invoices(earlier: pd.DataFrame, frame: pd.DataFrame, sheet_name: str) -> pd.DataFrame:
    """Drop the invoices this sheet repeats from an earlier one, if the copies are identical.

    The sheets overlap for a few days in December 2010. In the real file the
    shared invoices hold the same lines (a few in another order), so dropping
    them loses nothing. If a later file differs, dropping would hide real
    lines, so it stops instead.
    """
    shared = set(earlier['invoice'].dropna()) & set(frame['invoice'].dropna())
    if not shared:
        return frame

    def lines_by_invoice(data: pd.DataFrame) -> dict:
        grouped = {}
        for row in data[data['invoice'].isin(shared)][COLUMNS[2:]].fillna('').itertuples(index=False):
            grouped.setdefault(row[0], []).append(row)
        return {invoice: sorted(rows) for invoice, rows in grouped.items()}   # order does not matter

    before, now = lines_by_invoice(earlier), lines_by_invoice(frame)
    differing = [invoice for invoice in shared if before.get(invoice) != now.get(invoice)]
    if differing:
        raise PipelineError(
            f'{len(shared):,} invoices appear on two sheets and {len(differing):,} of them differ: '
            f'{sum(len(v) for v in before.values()):,} lines on the earlier sheets, '
            f'{sum(len(v) for v in now.values()):,} lines on {sheet_name!r}'
        )
    logger.info(f'Sheet {sheet_name!r}: dropped {sum(len(v) for v in now.values()):,} lines '
                f'of {len(shared):,} invoices that are identical on an earlier sheet')
    return frame[~frame['invoice'].isin(shared)]


def check_unpacked_size(path: Path) -> None:
    """Refuse a workbook whose contents are far larger than the real file's, before parsing it.

    The sizes come from the zip's own list. Python's zipfile will not hand out
    more bytes than a member says it has, so the list can be trusted.
    """
    with zipfile.ZipFile(path) as archive:
        total = sum(member.file_size for member in archive.infolist())
    if total > MAX_UNPACKED_BYTES:
        raise PipelineError(f'The workbook unpacks to more than {MAX_UNPACKED_BYTES // (1024 * 1024)} MB')


def read_workbook(path: Path) -> pd.DataFrame:
    """Read every sheet as text and return one frame of invoice lines.

    - Headers are mapped to snake_case names; any other set of columns stops the load.
    - Invoices that a later sheet repeats from an earlier one are dropped when
      the copies are identical (the December 2010 overlap), else the load stops.
    - line_no is the row's position in the combined file. The file is static,
      so the same line always gets the same number, which gives silver a
      stable primary key.
    """
    check_unpacked_size(path)
    sheets = pd.read_excel(path, sheet_name=None, dtype=str, engine='openpyxl')
    frames = []

    for sheet_name, frame in sheets.items():
        frame = _clean_sheet(sheet_name, frame)
        if frames:
            frame = _drop_shared_invoices(pd.concat(frames), frame, sheet_name)

        frame.insert(0, 'source_sheet', sheet_name)
        frames.append(frame)
        logger.info(f'Sheet {sheet_name!r}: {len(frame):,} rows kept')

    lines = pd.concat(frames, ignore_index=True)
    lines.insert(1, 'line_no', (lines.index + 1).astype(str))
    return lines[COLUMNS]
