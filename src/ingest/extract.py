"""Extract: get the source workbook, archive it, and return its invoice lines.

Files are stored by content hash:

    raw/online_retail_ii/sha256=<hash>/online_retail_II.xlsx                 the file as downloaded
    landing/online_retail_ii/sha256=<hash>/rules=<n>/order_lines.parquet     the parsed lines

Storing by hash means an unchanged source is archived once, not once a week,
and the slow Excel parse (minutes) is skipped when the Parquet copy for that
hash and rules version already exists (seconds).

Nothing reaches the archive before it has been parsed and checked, so a web
page, a cut zip or a short file can never replace a good copy. When the new
download is bad, the copy that is already loaded (loaded_sha) is used instead.
"""
import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import pandas as pd

from src.errors import PipelineError, safe_error
from src.source import online_retail
from src.storage.base import LandingStore

logger = logging.getLogger(__name__)

DATASET = 'online_retail_ii'


@dataclass
class Extract:
    lines: pd.DataFrame
    sha256: str
    origin: str  # 'download', 'file' or 'archive'


def raw_key(sha256: str) -> str:
    return f'raw/{DATASET}/sha256={sha256}/{online_retail.WORKBOOK_NAME}'


def parquet_key(sha256: str, rules_version: Optional[int] = None) -> str:
    """The rules version is part of the key: a parser fix must not reuse old Parquet."""
    if rules_version is None:
        rules_version = online_retail.RULES_VERSION
    return f'landing/{DATASET}/sha256={sha256}/rules={rules_version}/order_lines.parquet'


def extract(
    store: LandingStore,
    source_url: str = online_retail.DEFAULT_SOURCE_URL,
    source_file: Optional[Path] = None,
    work_dir: Optional[Path] = None,
    loaded_sha: Optional[str] = None,
    refresh: bool = False,
) -> Extract:
    """Return the invoice lines to load.

    source_file  use this workbook (checked like a download)
    refresh      download a fresh copy; if that fails, use the loaded copy
    otherwise    with a loaded_sha, read its archived copy; if the archive has
                 lost it, download once and go on if the file is the same
    """
    work_dir = Path(work_dir or tempfile.mkdtemp(prefix='retail-ops-'))
    work_dir.mkdir(parents=True, exist_ok=True)

    if source_file:
        return _from_workbook(store, Path(source_file), 'file', work_dir)
    if loaded_sha and not refresh:
        return _from_archive(store, loaded_sha, work_dir, source_url)

    try:
        workbook = online_retail.download_workbook(source_url, work_dir)
        return _from_workbook(store, workbook, 'download', work_dir)
    except Exception as exc:
        if not loaded_sha:
            raise
        # The source site being down, or sending something unusable, should
        # not fail the weekly run when we already hold the loaded copy.
        logger.warning(f'Download failed or was refused ({safe_error(exc)}). Using the archived copy')
        return _from_archive(store, loaded_sha, work_dir)


def _from_workbook(store, workbook: Path, origin: str, work_dir: Path) -> Extract:
    """Parse and check a workbook, and only then archive it."""
    sha256 = online_retail.sha256_of(workbook)
    logger.info(f'Source sha256 {sha256} (origin: {origin})')

    lines = _read_parquet(store, sha256, work_dir)
    if lines is None:
        lines = online_retail.read_workbook(workbook)
        online_retail.check_complete(lines)
        if not store.exists(raw_key(sha256)):
            store.upload(workbook, raw_key(sha256))
        parquet_path = work_dir / 'order_lines.parquet'
        lines.to_parquet(parquet_path, index=False)
        store.upload(parquet_path, parquet_key(sha256))
    else:
        online_retail.check_complete(lines)
        if not store.exists(raw_key(sha256)):
            store.upload(workbook, raw_key(sha256))

    logger.info(f'Extracted {len(lines):,} invoice lines')
    return Extract(lines=lines, sha256=sha256, origin=origin)


def _from_archive(store, sha256: str, work_dir: Path, source_url: Optional[str] = None) -> Extract:
    """The copy that is already loaded: its Parquet file, else its workbook.

    With a source_url, a copy that is gone from the archive is downloaded once
    more, and used if its hash is the loaded one.
    """
    lines = _read_parquet(store, sha256, work_dir)
    if lines is not None:
        online_retail.check_complete(lines)
        logger.info(f'Extracted {len(lines):,} invoice lines from the archive')
        return Extract(lines=lines, sha256=sha256, origin='archive')

    if store.exists(raw_key(sha256)):
        workbook = store.download(raw_key(sha256), work_dir / online_retail.WORKBOOK_NAME)
        return _from_workbook(store, workbook, 'archive', work_dir)

    workbook = _download_if_same(source_url, sha256, work_dir)
    if workbook is None:
        raise PipelineError(f'No archived copy of the loaded source ({sha256[:12]}) to use')
    return _from_workbook(store, workbook, 'download', work_dir)


def _download_if_same(source_url: Optional[str], sha256: str, work_dir: Path) -> Optional[Path]:
    """Download the file again and return it only if it is the one with this hash."""
    if not source_url:
        return None
    try:
        workbook = online_retail.download_workbook(source_url, work_dir)
    except Exception as exc:
        logger.warning(f'The archived copy is missing and the download failed ({safe_error(exc)})')
        return None
    return workbook if online_retail.sha256_of(workbook) == sha256 else None


def _read_parquet(store, sha256: str, work_dir: Path) -> Optional[pd.DataFrame]:
    key = parquet_key(sha256)
    if not store.exists(key):
        return None
    try:
        path = store.download(key, work_dir / 'order_lines.parquet')
        lines = pd.read_parquet(path)
    except Exception as exc:
        # A copy cut short or damaged must not stop every later run while the
        # good workbook sits beside it. Returning None makes the caller parse the
        # workbook again and write a new copy over this one.
        logger.warning(f'The parsed copy cannot be read ({type(exc).__name__}); parsing the workbook again')
        return None
    logger.info('Parsed copy found in landing, skipping the Excel parse')
    return lines
