"""Extract: get the source workbook, archive it, and return its invoice lines.

Files are stored by content hash:

    raw/online_retail_ii/sha256=<hash>/online_retail_II.xlsx     the file as downloaded
    landing/online_retail_ii/sha256=<hash>/order_lines.parquet   the parsed lines
    raw/online_retail_ii/_latest.json                            pointer to the newest hash

Storing by hash means an unchanged source is archived once, not once a week,
and the slow Excel parse (minutes) is skipped when the Parquet copy for that
hash already exists (seconds).
"""
import json
import logging
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

from src.source import online_retail
from src.storage.base import LandingStore

logger = logging.getLogger(__name__)

DATASET = 'online_retail_ii'
LATEST_KEY = f'raw/{DATASET}/_latest.json'


@dataclass
class Extract:
    lines: pd.DataFrame
    sha256: str
    origin: str  # 'download', 'file' or 'archive'


def raw_key(sha256: str) -> str:
    return f'raw/{DATASET}/sha256={sha256}/{online_retail.WORKBOOK_NAME}'


def parquet_key(sha256: str) -> str:
    return f'landing/{DATASET}/sha256={sha256}/order_lines.parquet'


def extract(
    store: LandingStore,
    source_url: str = online_retail.DEFAULT_SOURCE_URL,
    source_file: Optional[Path] = None,
    work_dir: Optional[Path] = None,
) -> Extract:
    work_dir = Path(work_dir or tempfile.mkdtemp(prefix='retail-ops-'))
    work_dir.mkdir(parents=True, exist_ok=True)

    workbook, origin = _get_workbook(store, source_url, source_file, work_dir)
    sha256 = online_retail.sha256_of(workbook)
    logger.info(f'Source sha256 {sha256} (origin: {origin})')

    if not store.exists(raw_key(sha256)):
        store.upload(workbook, raw_key(sha256))
    store.write_text(LATEST_KEY, json.dumps({
        'sha256': sha256,
        'key': raw_key(sha256),
        'updated_at': datetime.now(timezone.utc).isoformat(),
    }))

    parquet_path = work_dir / 'order_lines.parquet'
    if store.exists(parquet_key(sha256)):
        logger.info('Parsed copy found in landing, skipping the Excel parse')
        store.download(parquet_key(sha256), parquet_path)
        lines = pd.read_parquet(parquet_path)
    else:
        lines = online_retail.read_workbook(workbook)
        lines.to_parquet(parquet_path, index=False)
        store.upload(parquet_path, parquet_key(sha256))

    logger.info(f'Extracted {len(lines):,} invoice lines')
    return Extract(lines=lines, sha256=sha256, origin=origin)


def _get_workbook(store, source_url, source_file, work_dir) -> tuple[Path, str]:
    if source_file:
        return Path(source_file), 'file'

    try:
        return online_retail.download_workbook(source_url, work_dir), 'download'
    except Exception as exc:
        # The source site being down should not fail the weekly run when we
        # already hold a copy of the file.
        logger.warning(f'Download failed ({exc}). Looking for an archived copy')
        latest = store.read_text(LATEST_KEY)
        if not latest:
            raise
        key = json.loads(latest)['key']
        return store.download(key, work_dir / online_retail.WORKBOOK_NAME), 'archive'
