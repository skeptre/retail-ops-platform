"""Weekly full reload of UCI Online Retail II.

    extract (download -> Blob raw -> Parquet landing)
        -> one database transaction:
               clear bronze / silver / gold
               COPY into bronze
               build silver, then gold
               run the quality gate
        -> record the run in bronze.pipeline_runs

Everything that changes data happens in ONE transaction. Either the whole new
load becomes visible, or (on any error, including a failed quality check) it
rolls back and the previous load stays untouched. That is also what makes a
re-run idempotent: running twice leaves exactly the same rows as running once.
"""
import argparse
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from sqlalchemy import text

from src.db.connection import get_engine
from src.db.migrate import apply_schema
from src.ingest import load_order_lines
from src.ingest.extract import Extract, extract
from src.source.online_retail import DEFAULT_SOURCE_URL
from src.storage import get_store
from src.transform import (
    gold_daily_market_sales,
    gold_product_returns,
    silver_dimensions,
    silver_order_lines,
)
from src.validate.quality_checks import QualityGateError, run_checks

load_dotenv()

# Prefect installs its own console handler and leaves other loggers at
# WARNING. Raising the pipeline's loggers to INFO makes the row counts and
# each quality check show up in the run output.
logging.getLogger('src').setLevel(logging.INFO)

FLOW_NAME = 'retail-ops-pipeline'

# DELETE would also work, but TRUNCATE frees the space at once and is still
# transactional in PostgreSQL: a rollback brings every row back.
CLEAR_SQL = """
TRUNCATE TABLE
    gold.daily_market_sales,
    gold.product_returns,
    silver.order_lines,
    silver.markets,
    silver.products,
    bronze.raw_order_lines
RESTART IDENTITY;
"""


LOADED_SHA_SQL = """
SELECT source_sha256 FROM bronze.pipeline_runs
WHERE status = 'success' AND source_sha256 IS NOT NULL
ORDER BY started_at DESC LIMIT 1
"""


def loaded_sha(engine) -> Optional[str]:
    """The hash of the file the last successful run loaded, or None."""
    with engine.connect() as conn:
        return conn.execute(text(LOADED_SHA_SQL)).scalar()


@task(retries=2, retry_delay_seconds=30, name='extract', cache_policy=NO_CACHE)
def task_extract(source_url: str, source_file: Optional[str], loaded: Optional[str]) -> Extract:
    logger = get_run_logger()
    result = extract(
        get_store(),
        source_url=source_url,
        source_file=Path(source_file) if source_file else None,
        loaded_sha=loaded,
        refresh=True,  # every run is still a full reload, so it looks for a new file
    )
    logger.info(f'Extracted {len(result.lines):,} lines from {result.origin}')
    return result


def reload(engine, extracted: Extract) -> dict:
    """Replace bronze, silver and gold with the extracted lines, atomically."""
    started = time.monotonic()

    with engine.begin() as conn:
        conn.execute(text(CLEAR_SQL))
        source_rows = load_order_lines.load(conn, extracted.lines, extracted.sha256)
        loaded, quarantined = silver_order_lines.run(conn)
        silver_dimensions.run(conn)
        gold_daily_market_sales.run(conn)
        gold_product_returns.run(conn)
        run_checks(conn)

    return {
        'source_rows': source_rows,
        'records_loaded': loaded,
        'records_quarantined': quarantined,
        'load_seconds': round(time.monotonic() - started, 2),
    }


def _is_worth_retrying(task, task_run, state) -> bool:
    """Retry a dropped connection, not a failed quality gate.

    A network blip can succeed on a second attempt. The same file failing the
    same checks cannot, so retrying it only delays the red build.
    """
    error = state.result(raise_on_failure=False)
    return not isinstance(error, QualityGateError)


@task(
    retries=1,
    retry_delay_seconds=30,
    retry_condition_fn=_is_worth_retrying,
    name='load-transform-validate',
    cache_policy=NO_CACHE,
)
def task_load(engine, extracted: Extract) -> dict:
    logger = get_run_logger()
    stats = reload(engine, extracted)
    logger.info(f'Load committed: {stats}')
    return stats


@flow(name=FLOW_NAME)
def run_pipeline(source_url: Optional[str] = None, source_file: Optional[str] = None):
    engine = get_engine()
    apply_schema(engine)

    run_id = str(uuid.uuid4())
    source_url = source_url or os.getenv('SOURCE_URL') or DEFAULT_SOURCE_URL

    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (run_id, flow_name, status)
            VALUES (:run_id, :flow_name, 'running')
        """), {'run_id': run_id, 'flow_name': FLOW_NAME})

    try:
        extracted = task_extract(source_url, source_file, loaded_sha(engine))
        stats = task_load(engine, extracted)
    except Exception as exc:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE bronze.pipeline_runs
                SET status = 'failed', finished_at = NOW(), error_message = :err
                WHERE run_id = :run_id
            """), {'err': str(exc)[:2000], 'run_id': run_id})
        raise

    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE bronze.pipeline_runs
            SET status = 'success',
                finished_at = NOW(),
                source_rows = :source_rows,
                records_loaded = :records_loaded,
                records_quarantined = :records_quarantined,
                load_seconds = :load_seconds,
                source_sha256 = :sha256,
                source_origin = :origin
            WHERE run_id = :run_id
        """), {**stats, 'sha256': extracted.sha256, 'origin': extracted.origin, 'run_id': run_id})

    return stats


def main():
    parser = argparse.ArgumentParser(description='Run the retail ops pipeline (full reload).')
    parser.add_argument('--source-file', help='Use a local .xlsx instead of downloading it')
    parser.add_argument('--source-url', help='Override the dataset download URL')
    args = parser.parse_args()
    run_pipeline(source_url=args.source_url, source_file=args.source_file)


if __name__ == '__main__':
    main()
