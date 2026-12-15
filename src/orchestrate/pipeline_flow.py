"""Weekly replay of UCI Online Retail II.

    extract (download -> Blob raw -> Parquet landing, or the archive of the loaded file)
        -> for each business week that is due, one database transaction:
               add the week to bronze
               rebuild silver, then the slice of gold the week touches
               run the quality gate
               record the week as loaded
        -> the last transaction also records the run as a success

The file is static, so each run behaves as if the data were arriving week by
week: it loads the weeks whose business date has come and skips the weeks that
are already loaded. A full reload (--full-reload) clears everything and loads
all due weeks in ONE transaction.

Everything that changes data happens inside a transaction. A week that fails
the gate rolls back alone: the weeks before it stay, it and the ones after are
not loaded, and the next run starts with it again. Running the same business
date twice loads nothing the second time.
"""
import argparse
import logging
import os
import time
import uuid
from datetime import date
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from sqlalchemy import text

from src.db.connection import get_engine
from src.db.migrate import apply_schema
from src.db.runs import holds_rows, loaded_source, mark_dead_runs, run_lock
from src.errors import PipelineError, hide_database_errors, is_connection_error, safe_error
from src.ingest import load_order_lines
from src.ingest.extract import Extract, extract, raw_key
from src.orchestrate import replay as schedule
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
from src.validate.quality_checks import QualityGateError, run_checks

load_dotenv()

# Prefect installs its own console handler and leaves other loggers at
# WARNING. Raising the pipeline's loggers to INFO makes the row counts and
# each quality check show up in the run output.
logging.getLogger('src').setLevel(logging.INFO)
logger = logging.getLogger('src.orchestrate.pipeline_flow')   # not __name__: the command line runs this file as __main__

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
    source_origin = :origin,
    covered_from = :covered_from,
    covered_to = :covered_to,
    note = :note
WHERE run_id = :run_id
"""

PROGRESS_SQL = """
UPDATE bronze.pipeline_runs SET covered_from = :covered_from, covered_to = :covered_to WHERE run_id = :run_id
"""

# What the run has loaded so far: the weeks recorded under its id, and their lines.
RUN_TOTALS_SQL = """
SELECT (SELECT COUNT(*) FROM bronze.loaded_weeks WHERE run_id = :run_id) AS weeks_loaded,
       COUNT(*) AS source_rows,
       COUNT(*) FILTER (WHERE NOT b._is_quarantined) AS records_loaded,
       COUNT(*) FILTER (WHERE b._is_quarantined) AS records_quarantined
FROM bronze.raw_order_lines b
JOIN bronze.loaded_weeks w ON w.week_start = b.business_week
WHERE w.run_id = :run_id
"""

# The days the database holds: the first loaded Monday to the last loaded Sunday.
COVERED_SQL = 'SELECT MIN(week_start), MAX(week_start) + 6 FROM bronze.loaded_weeks'


def _is_not_a_pipeline_error(task, task_run, state) -> bool:
    """A bad file or a changed source fails the same way again; only network trouble is worth a retry."""
    return not isinstance(state.result(raise_on_failure=False), PipelineError)


@task(retries=2, retry_delay_seconds=30, retry_condition_fn=_is_not_a_pipeline_error,
      name='extract', cache_policy=NO_CACHE)
def task_extract(source_url: str, source_file: Optional[str], loaded: Optional[str], refresh: bool) -> Extract:
    logger = get_run_logger()
    result = extract(
        get_store(),
        source_url=source_url,
        source_file=Path(source_file) if source_file else None,
        loaded_sha=loaded,
        refresh=refresh,
    )
    logger.info(f'Extracted {len(result.lines):,} lines from {result.origin}')
    return result


def load_weeks(conn, by_week: dict, weeks: list, sha256: str, run_id: Optional[str] = None) -> dict:
    """Add the given weeks to bronze, silver and gold, inside the caller's transaction.

    Silver and the small tables are rebuilt from what bronze now holds, gold
    only for the days and months these weeks touch. The quality gate runs last,
    so a failed check rolls the whole transaction back.
    """
    if not weeks:
        return {'source_rows': 0, 'records_loaded': 0, 'records_quarantined': 0}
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


def _run_note(conn, weeks_loaded: int, verb: str) -> str:
    done = conn.execute(text('SELECT EXISTS (SELECT 1 FROM bronze.loaded_weeks WHERE week_start = :last)'),
                        {'last': online_retail.LAST_WEEK}).scalar()
    if not weeks_loaded:
        return 'replay complete' if done else 'nothing new to load'
    note = f'{verb} {weeks_loaded} week{"" if weeks_loaded == 1 else "s"}'
    return f'{note}; replay complete' if done else note


def _record_success(conn, run_id: str, extracted: Extract, started: float, verb: str) -> None:
    """Write the success row. Called inside the transaction of the run's last load.

    The counts come from the weeks recorded under this run id, not from the
    last attempt, so a run that was retried after a lost connection still
    counts the weeks its first attempt committed.
    """
    totals = conn.execute(text(RUN_TOTALS_SQL), {'run_id': run_id}).fetchone()
    covered_from, covered_to = conn.execute(text(COVERED_SQL)).fetchone()
    conn.execute(text(SUCCESS_SQL), {
        'source_rows': totals.source_rows, 'records_loaded': totals.records_loaded,
        'records_quarantined': totals.records_quarantined,
        'load_seconds': round(time.monotonic() - started, 2),
        'sha256': extracted.sha256, 'origin': extracted.origin, 'run_id': run_id,
        'covered_from': covered_from, 'covered_to': covered_to,
        'note': _run_note(conn, totals.weeks_loaded, verb),
    })


def _record_progress(conn, run_id: str) -> None:
    """After each week of a longer run, show how far the database has got."""
    covered_from, covered_to = conn.execute(text(COVERED_SQL)).fetchone()
    conn.execute(text(PROGRESS_SQL), {'covered_from': covered_from, 'covered_to': covered_to, 'run_id': run_id})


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
    by_week = schedule.split_weeks(extracted.lines)
    due = schedule.weeks_due(business_date, _loaded_weeks(engine))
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
                _record_success(conn, run_id, extracted, started, 'loaded')
            elif run_id:
                _record_progress(conn, run_id)
            if lock:
                lock.check()
        logger.info(f'Week {week}: committed in {time.monotonic() - week_started:.2f}s')

    if run_id and not due:
        with engine.begin() as conn:
            _record_success(conn, run_id, extracted, started, 'loaded')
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

    by_week = schedule.split_weeks(extracted.lines)
    weeks = schedule.weeks_due(business_date, [])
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
            _record_success(conn, run_id, extracted, started, 'reloaded')
        if lock:
            lock.check()

    stats['load_seconds'] = round(time.monotonic() - started, 2)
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
def task_load(engine, extracted: Extract, mode: str, business_date: Optional[date], lock, run_id: str) -> dict:
    logger = get_run_logger()
    with hide_database_errors():
        if mode == 'reload':
            stats = reload(engine, extracted, business_date, run_id=run_id, lock=lock)
        else:
            stats = replay(engine, extracted, business_date, run_id=run_id, lock=lock)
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


def record_run_plan(engine, run_id: str, extracted: Extract, mode: str, business_date: Optional[date]) -> None:
    """Save the file's hash and size and what the run set out to do, so a failed run has them."""
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE bronze.pipeline_runs
            SET source_sha256 = :sha256, source_origin = :origin, source_rows = :rows,
                mode = :mode, business_date = :business_date
            WHERE run_id = :run_id
        """), {'sha256': extracted.sha256, 'origin': extracted.origin, 'rows': len(extracted.lines),
               'mode': mode, 'business_date': business_date, 'run_id': run_id})


def check_older_data(engine, loaded: Optional[tuple], full_reload: bool) -> None:
    """Stop before anything changes if the rows were loaded by an older version.

    That version recorded no loaded weeks, so there is no way to tell which
    weeks the rows hold. A full reload replaces them all in one transaction.
    """
    if loaded is None and not full_reload and holds_rows(engine):
        raise PipelineError(
            'This database was filled by an older version of the pipeline. Run once with --full-reload'
        )


def check_rules(loaded: Optional[tuple], mode: str) -> None:
    """Stop before anything is read or changed if the loaded weeks were built by other rules."""
    if mode == 'replay' and loaded and loaded[1] != online_retail.RULES_VERSION:
        raise PipelineError(
            f'The loaded weeks were built with rules version {loaded[1]}, this code has version '
            f'{online_retail.RULES_VERSION}. Run with --full-reload to rebuild them'
        )


def check_source(loaded: Optional[tuple], extracted: Extract, accept_new_source: bool) -> None:
    """Stop if the file is not the one that is loaded, unless a full reload was told to take it."""
    if loaded and loaded[0] and loaded[0] != extracted.sha256 and not accept_new_source:
        raise PipelineError(
            f'The source file ({extracted.sha256[:12]}) is not the one loaded ({loaded[0][:12]}). '
            'To load the new file, run with --full-reload --accept-new-source. To rebuild the loaded file '
            f'instead, pass its archived workbook with --source-file (in the landing store: {raw_key(loaded[0])})'
        )


@flow(name=FLOW_NAME)
def run_pipeline(
    source_url: Optional[str] = None,
    source_file: Optional[str] = None,
    business_date: Optional[date] = None,
    all_weeks: bool = False,
    full_reload: bool = False,
    accept_new_source: bool = False,
):
    # Everything, including connecting, runs inside this block: a database
    # error must reach Prefect's log and the command line only as a DatabaseError.
    with hide_database_errors():
        engine = get_engine()
        source_url = source_url or os.getenv('SOURCE_URL') or DEFAULT_SOURCE_URL
        if business_date is not None and not all_weeks:
            schedule.check_business_date(business_date)
        if not all_weeks and business_date is None:
            business_date = schedule.business_date_for(date.today())
        business_date = None if all_weeks else business_date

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
                check_older_data(engine, loaded, full_reload)
                mode = 'reload' if full_reload else 'replay'
                check_rules(loaded, mode)
                # A normal run reads the archived copy of the loaded file and
                # downloads nothing. Only a full reload looks for a new file.
                extracted = task_extract(source_url, source_file, loaded[0] if loaded else None, full_reload)
                record_run_plan(engine, run_id, extracted, mode, business_date)
                check_source(loaded, extracted, full_reload and accept_new_source)
                stats = task_load(engine, extracted, mode, business_date, lock, run_id)
            except Exception as exc:
                record_failure(engine, run_id, exc)
                raise

        return stats


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='Run the retail ops pipeline: load the next business weeks.')
    when = parser.add_mutually_exclusive_group()
    when.add_argument('--business-date', type=date.fromisoformat, metavar='YYYY-MM-DD',
                      help='Load the weeks that ended before this date (default: today minus 835 weeks)')
    when.add_argument('--all-weeks', action='store_true', help='Load every week of the file')
    parser.add_argument('--full-reload', action='store_true',
                        help='Clear everything and load all due weeks in one transaction')
    parser.add_argument('--accept-new-source', action='store_true',
                        help='With --full-reload: load a source file that differs from the loaded one')
    parser.add_argument('--source-file', help='Use a local .xlsx instead of downloading it')
    parser.add_argument('--source-url', help='Override the dataset download URL')
    args = parser.parse_args(argv)
    if args.accept_new_source and not args.full_reload:
        parser.error('--accept-new-source only works together with --full-reload')
    return args


def main():
    args = parse_args()
    run_pipeline(
        source_url=args.source_url, source_file=args.source_file, business_date=args.business_date,
        all_weeks=args.all_weeks, full_reload=args.full_reload, accept_new_source=args.accept_new_source,
    )


if __name__ == '__main__':
    main()
