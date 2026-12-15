"""Load the weeks into bronze, silver and gold.

replay() loads the weeks that are due, one transaction each. reload() clears
everything and loads all due weeks in ONE transaction. Both end each
transaction with the quality gate, so a failed check rolls that transaction
back, and both write the run's success row in the transaction of their last
load.
"""
import logging
import time
from datetime import date
from typing import Optional

from sqlalchemy import text

from src.db import runs
from src.errors import PipelineError
from src.ingest import load_order_lines
from src.ingest.extract import Extract
from src.source import online_retail
from src.transform import (
    gold_daily_market_sales,
    gold_product_returns,
    silver_dimensions,
    silver_order_lines,
    silver_product_names,
)
from src.validate.quality_checks import QualityGateError, run_checks
from src.weeks import split_weeks, weeks_due

logger = logging.getLogger(__name__)

# TRUNCATE keeps an ACCESS EXCLUSIVE lock until commit, so every reader of a
# truncated table would wait for the whole load. The API reads the gold tables,
# silver.product_names and bronze.pipeline_runs, so those (and the small silver
# tables) are never truncated: DELETE lets readers keep seeing the old rows until
# the commit. The two big tables that nobody reads while we work are truncated:
# it is much faster for a million rows, and a rollback still brings every row back.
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


def replay(engine, extracted: Extract, business_date: Optional[date], run_id: Optional[str] = None,
           lock=None) -> dict:
    """Load every week that is due and not loaded yet, one transaction per week.

    business_date None means every week of the file. lock is the run lock: it
    is checked before each week and again just before each commit, because a
    run that has lost its lock may have a second run working beside it.

    run_id is the run's row in bronze.pipeline_runs. Its 'success' is written
    inside the transaction of the last week, so the data and the record of it
    become visible together. A run with nothing due still writes it.
    """
    started = time.monotonic()
    by_week = split_weeks(extracted.lines)
    due = weeks_due(business_date, _loaded_weeks(engine))
    stats = {'source_rows': 0, 'records_loaded': 0, 'records_quarantined': 0}

    for position, week in enumerate(due):
        if lock:
            lock.check()
        week_started = time.monotonic()
        with engine.begin() as conn:
            # The list was made before the lock check and the wait for the
            # transaction, so look again: a loaded week must never load twice.
            if not _is_loaded(conn, week):
                week_stats = _load_one_week(conn, by_week, week, extracted.sha256, run_id)
                for key, value in week_stats.items():
                    stats[key] += value
            if run_id and position == len(due) - 1:
                runs.record_success(conn, run_id, extracted, started, 'loaded')
            elif run_id:
                runs.record_progress(conn, run_id)
            if lock:
                lock.check()
        logger.info(f'Week {week}: committed in {time.monotonic() - week_started:.2f}s')

    if run_id and not due:
        with engine.begin() as conn:
            runs.record_success(conn, run_id, extracted, started, 'loaded')
    if run_id:
        # After a retry the lines of the first attempt count too, as in the run row.
        with engine.connect() as conn:
            stats.update(runs.run_counts(conn, run_id))
    stats['load_seconds'] = round(time.monotonic() - started, 2)
    return stats


def _load_one_week(conn, by_week: dict, week: date, sha256: str, run_id: Optional[str]) -> dict:
    """Load one week, and say which week it was if the quality gate refuses it."""
    try:
        return load_weeks(conn, by_week, [week], sha256, run_id)
    except QualityGateError as exc:
        raise QualityGateError(f'The week of {week} failed. {exc}') from None


def _loaded_weeks(engine) -> list:
    with engine.connect() as conn:
        return [row[0] for row in conn.execute(text('SELECT week_start FROM bronze.loaded_weeks'))]


def _is_loaded(conn, week: date) -> bool:
    return conn.execute(text('SELECT EXISTS (SELECT 1 FROM bronze.loaded_weeks WHERE week_start = :week)'),
                        {'week': week}).scalar()


def reload(engine, extracted: Extract, business_date: Optional[date], run_id: Optional[str] = None,
           lock=None) -> dict:
    """Replace bronze, silver and gold with every due week, in ONE transaction.

    The API sees the old rows until the commit and the new ones after it,
    never less. If anything fails the old data stays untouched.
    """
    started = time.monotonic()
    if lock:
        # A retry after a network failure may find the lock gone. Stop now
        # rather than load a million rows and fail at the end.
        lock.check()

    by_week = split_weeks(extracted.lines)
    weeks = weeks_due(business_date, [])
    if not weeks:
        # Clearing the tables and loading nothing would empty the database
        # and still report success.
        raise PipelineError(
            f'A full reload with business date {business_date} would load nothing, because no week has ended '
            'before it. Choose a later --business-date or use --all-weeks'
        )
    with engine.begin() as conn:
        for statement in CLEAR_STATEMENTS:
            conn.execute(text(statement))
        stats = load_weeks(conn, by_week, weeks, extracted.sha256, run_id)
        if run_id:
            runs.record_success(conn, run_id, extracted, started, 'reloaded')
        if lock:
            lock.check()

    stats['load_seconds'] = round(time.monotonic() - started, 2)
    return stats
