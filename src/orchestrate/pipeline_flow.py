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
from src.db.runs import loaded_source, mark_dead_runs, run_lock
from src.errors import hide_database_errors, is_connection_error, safe_error
from src.ingest import load_order_lines
from src.ingest.extract import Extract, extract
from src.orchestrate import replay
from src.source import online_retail
from src.source.online_retail import DEFAULT_SOURCE_URL
from src.storage import get_store
from src.transform import (
    gold_daily_market_sales,
    gold_product_returns,
    silver_dimensions,
    silver_order_lines,
    silver_product_names,
)
from src.validate.quality_checks import run_checks

load_dotenv()

# Prefect installs its own console handler and leaves other loggers at
# WARNING. Raising the pipeline's loggers to INFO makes the row counts and
# each quality check show up in the run output.
logging.getLogger('src').setLevel(logging.INFO)

FLOW_NAME = 'retail-ops-pipeline'

# TRUNCATE keeps an ACCESS EXCLUSIVE lock until commit, so every reader of a
# truncated table would wait for the whole load. The API reads only the gold
# tables, so those (and the small silver tables) are cleared with DELETE, which
# lets readers keep seeing the old rows until the commit. The two big tables
# that nobody reads while we work are truncated: it is much faster for a million
# rows, and a rollback still brings every row back.
#
# The order is fixed. Only one run holds the run lock at a time, but a fixed
# order keeps any future second writer from locking the same tables the other
# way round.
CLEAR_STATEMENTS = [
    'DELETE FROM gold.daily_market_sales',
    'DELETE FROM gold.product_returns',
    'DELETE FROM bronze.loaded_weeks',
    'TRUNCATE TABLE silver.order_lines, bronze.raw_order_lines RESTART IDENTITY',
]


SUCCESS_SQL = """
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
"""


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


def load_weeks(conn, by_week: dict, weeks: list, sha256: str, run_id: Optional[str] = None) -> dict:
    """Add the given weeks to bronze, silver and gold, inside the caller's transaction.

    Silver and the small tables are rebuilt from what bronze now holds, gold
    only for the days and months these weeks touch. The quality gate runs last,
    so a failed check rolls the whole transaction back.
    """
    source_rows = sum(load_order_lines.load(conn, by_week[week], sha256) for week in weeks)
    loaded, quarantined = silver_order_lines.run(conn, weeks)
    silver_dimensions.run(conn)
    silver_product_names.run(conn)
    gold_daily_market_sales.run(conn, weeks)
    gold_product_returns.run(conn, weeks)
    run_checks(conn, weeks, source_rows)
    for week in weeks:
        conn.execute(text("""
            INSERT INTO bronze.loaded_weeks (week_start, source_sha256, rules_version, source_rows, run_id)
            VALUES (:week, :sha256, :rules, :rows, :run_id)
        """), {'week': week, 'sha256': sha256, 'rules': online_retail.RULES_VERSION,
               'rows': len(by_week[week]), 'run_id': run_id})
    return {'source_rows': source_rows, 'records_loaded': loaded, 'records_quarantined': quarantined}


def reload(engine, extracted: Extract, lock=None, run_id: Optional[str] = None) -> dict:
    """Replace bronze, silver and gold with the extracted lines, atomically.

    lock is the run lock. It is checked before the load starts and again just
    before the commit: a run that has lost its lock may have a second run
    working beside it, so it must not commit.

    run_id is the run's row in bronze.pipeline_runs. Its 'success' is written
    inside the same transaction as the data, so the data and the record of it
    become visible together, or not at all.
    """
    started = time.monotonic()
    if lock:
        # A retry after a network failure may find the lock gone. Stop now
        # rather than load a million rows and fail at the end.
        lock.check()

    with engine.begin() as conn:
        for statement in CLEAR_STATEMENTS:
            conn.execute(text(statement))
        by_week = replay.split_weeks(extracted.lines)
        stats = load_weeks(conn, by_week, list(by_week), extracted.sha256, run_id)
        stats['load_seconds'] = round(time.monotonic() - started, 2)
        if run_id:
            conn.execute(text(SUCCESS_SQL), {**stats, 'sha256': extracted.sha256, 'origin': extracted.origin,
                                             'run_id': run_id})
        if lock:
            lock.check()

    return stats


def _is_worth_retrying(task, task_run, state) -> bool:
    return is_connection_error(state.result(raise_on_failure=False))


@task(
    retries=1,
    retry_delay_seconds=30,
    retry_condition_fn=_is_worth_retrying,
    name='load-transform-validate',
    cache_policy=NO_CACHE,
)
def task_load(engine, extracted: Extract, lock, run_id: str) -> dict:
    logger = get_run_logger()
    with hide_database_errors():
        stats = reload(engine, extracted, lock, run_id)
    logger.info(f'Load committed: {stats}')
    return stats


def record_failure(engine, run_id: str, exc: BaseException) -> None:
    """Write the failure on the run row. Never raises.

    If the database is the thing that failed, this write fails too. That must
    not replace the original error, which is the one worth reading.
    """
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE bronze.pipeline_runs
                SET status = 'failed', finished_at = NOW(), error_message = :err
                WHERE run_id = :run_id
            """), {'err': safe_error(exc)[:2000], 'run_id': run_id})
    except Exception as write_error:
        logging.getLogger(__name__).warning(f'Could not record the failure ({type(write_error).__name__})')


def record_source(engine, run_id: str, extracted: Extract) -> None:
    """Save the file's hash and size as soon as it is known, so a failed run has them."""
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE bronze.pipeline_runs
            SET source_sha256 = :sha256, source_origin = :origin, source_rows = :rows
            WHERE run_id = :run_id
        """), {'sha256': extracted.sha256, 'origin': extracted.origin,
               'rows': len(extracted.lines), 'run_id': run_id})


@flow(name=FLOW_NAME)
def run_pipeline(source_url: Optional[str] = None, source_file: Optional[str] = None):
    # Everything, including connecting, runs inside this block: a database
    # error must reach Prefect's log and the command line only as a DatabaseError.
    with hide_database_errors():
        engine = get_engine()
        source_url = source_url or os.getenv('SOURCE_URL') or DEFAULT_SOURCE_URL

        with run_lock(engine) as lock:
            apply_schema(engine)
            run_id = str(uuid.uuid4())

            with engine.begin() as conn:
                mark_dead_runs(conn)
                conn.execute(text("""
                    INSERT INTO bronze.pipeline_runs (run_id, flow_name, status)
                    VALUES (:run_id, :flow_name, 'running')
                """), {'run_id': run_id, 'flow_name': FLOW_NAME})

            try:
                loaded = loaded_source(engine)
                extracted = task_extract(source_url, source_file, loaded[0] if loaded else None)
                record_source(engine, run_id, extracted)
                stats = task_load(engine, extracted, lock, run_id)
            except Exception as exc:
                record_failure(engine, run_id, exc)
                raise

        return stats


def main():
    parser = argparse.ArgumentParser(description='Run the retail ops pipeline (full reload).')
    parser.add_argument('--source-file', help='Use a local .xlsx instead of downloading it')
    parser.add_argument('--source-url', help='Override the dataset download URL')
    args = parser.parse_args()
    run_pipeline(source_url=args.source_url, source_file=args.source_file)


if __name__ == '__main__':
    main()
