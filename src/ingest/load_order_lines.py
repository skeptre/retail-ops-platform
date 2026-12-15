"""Bronze load: bulk-copy invoice lines into bronze.raw_order_lines."""
import csv
import io
import logging

import pandas as pd

logger = logging.getLogger(__name__)

COPY_COLUMNS = [
    'source_sheet', 'line_no', 'invoice', 'stock_code', 'description',
    'quantity', 'invoice_date', 'price', 'customer_id', 'country', 'business_week',
]

COPY_SQL = f"""
COPY bronze.raw_order_lines ({', '.join(COPY_COLUMNS)}, _source_sha256)
FROM STDIN WITH (FORMAT csv, NULL '')
"""


def load(conn, lines: pd.DataFrame, source_sha256: str, chunk_rows: int = 200_000) -> int:
    """Load every line with COPY, inside the caller's transaction.

    The lines carry a business_week column (see replay.split_weeks).

    COPY streams rows over one statement, which is far faster than
    DataFrame.to_sql sending many INSERTs, and matters over the internet to
    Azure. Chunking keeps memory flat: only one chunk is held as CSV text.
    """
    cursor = conn.connection.cursor()
    total = 0
    for start in range(0, len(lines), chunk_rows):
        chunk = lines.iloc[start:start + chunk_rows][COPY_COLUMNS].copy()
        chunk['_source_sha256'] = source_sha256
        buffer = io.StringIO()
        chunk.to_csv(buffer, index=False, header=False, na_rep='', quoting=csv.QUOTE_MINIMAL)
        buffer.seek(0)
        cursor.copy_expert(COPY_SQL, buffer)
        total += len(chunk)
        logger.info(f'Bronze: {total:,} / {len(lines):,} rows copied')
    cursor.close()
    return total
