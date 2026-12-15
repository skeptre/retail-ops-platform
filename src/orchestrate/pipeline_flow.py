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
from src.db.runs import holds_rows, loaded_source, mark_dead_runs, record_failure, record_run_plan, run_lock
from src.errors import PipelineError, hide_database_errors, is_connection_error
from src.ingest.extract import Extract, extract, raw_key
from src.orchestrate import replay as schedule
from src.orchestrate.loading import reload, replay
from src.source import online_retail
from src.source.online_retail import DEFAULT_SOURCE_URL
from src.storage import get_store

load_dotenv()

# Prefect installs its own console handler and leaves other loggers at
# WARNING. Raising the pipeline's loggers to INFO makes the row counts and
# each quality check show up in the run output.
logging.getLogger('src').setLevel(logging.INFO)
logger = logging.getLogger('src.orchestrate.pipeline_flow')   # not __name__: the command line runs this file as __main__

FLOW_NAME = 'retail-ops-pipeline'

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
