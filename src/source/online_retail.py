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
import zipfile
from pathlib import Path

import httpx
import pandas as pd

logger = logging.getLogger(__name__)

DEFAULT_SOURCE_URL = 'https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip'
WORKBOOK_NAME = 'online_retail_II.xlsx'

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


def download_workbook(url: str, dest_dir: Path, timeout: float = 300.0) -> Path:
    """Download the dataset and return the path of the .xlsx file.

    The UCI link serves a zip with the workbook inside. A direct .xlsx link
    works too.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    download_path = dest_dir / 'download.bin'

    logger.info(f'Downloading {url}')
    with httpx.stream('GET', url, follow_redirects=True, timeout=timeout) as response:
        response.raise_for_status()
        with open(download_path, 'wb') as fh:
            for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                fh.write(chunk)

    workbook_path = dest_dir / WORKBOOK_NAME
    if zipfile.is_zipfile(download_path) and not _is_xlsx(download_path):
        with zipfile.ZipFile(download_path) as archive:
            members = [m for m in archive.namelist() if m.lower().endswith('.xlsx')]
            if not members:
                raise ValueError(f'No .xlsx file inside the archive from {url}')
            with archive.open(members[0]) as src, open(workbook_path, 'wb') as dst:
                for chunk in iter(lambda: src.read(1024 * 1024), b''):
                    dst.write(chunk)
        download_path.unlink()
    else:
        download_path.replace(workbook_path)

    logger.info(f'Workbook saved to {workbook_path} ({workbook_path.stat().st_size:,} bytes)')
    return workbook_path


def _is_xlsx(path: Path) -> bool:
    """An .xlsx file is itself a zip, so look for the workbook part inside."""
    try:
        with zipfile.ZipFile(path) as archive:
            return 'xl/workbook.xml' in archive.namelist()
    except zipfile.BadZipFile:
        return False


def _normalise_header(name: str) -> str:
    return re.sub(r'[^a-z0-9]', '', str(name).lower())


def read_workbook(path: Path) -> pd.DataFrame:
    """Read every sheet as text and return one frame of invoice lines.

    - Headers are mapped to snake_case names.
    - Rows of a later sheet whose invoice already appeared on an earlier sheet
      are dropped (the December 2010 overlap).
    - line_no is the row's position in the combined file. The file is static,
      so the same line always gets the same number, which gives silver a
      stable primary key.
    """
    sheets = pd.read_excel(path, sheet_name=None, dtype=str, engine='openpyxl')
    frames = []
    seen_invoices: set[str] = set()

    for sheet_name, frame in sheets.items():
        frame = frame.rename(columns={c: HEADER_MAP.get(_normalise_header(c), c) for c in frame.columns})
        missing = [c for c in COLUMNS[2:] if c not in frame.columns]
        if missing:
            raise ValueError(f'Sheet "{sheet_name}" is missing columns: {missing}')

        frame = frame[COLUMNS[2:]].copy()
        frame = frame.dropna(how='all')
        before = len(frame)
        frame = frame[~frame['invoice'].isin(seen_invoices)]
        dropped = before - len(frame)
        if dropped:
            logger.info(f'Sheet "{sheet_name}": dropped {dropped:,} rows already on an earlier sheet')
        seen_invoices.update(frame['invoice'].dropna().unique())

        frame.insert(0, 'source_sheet', sheet_name)
        frames.append(frame)
        logger.info(f'Sheet "{sheet_name}": {len(frame):,} rows kept')

    lines = pd.concat(frames, ignore_index=True)
    lines.insert(1, 'line_no', (lines.index + 1).astype(str))
    return lines[COLUMNS]
