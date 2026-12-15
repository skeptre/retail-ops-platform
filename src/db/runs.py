"""Who is running, which run really ended, and what each run did.

One pipeline run at a time holds an advisory lock on its own database
connection. The lock disappears the moment that connection does, whether the
run finished, crashed or was killed with kill -9. That makes the lock a
reliable "is it still alive" signal, which a status column cannot be.
"""
import logging
import time
from contextlib import contextmanager
from datetime import date
from typing import Optional

from sqlalchemy import text

from src.errors import PipelineError, safe_error
from src.source import online_retail

logger = logging.getLogger(__name__)

# Any number will do, as long as every run of this code uses the same one.
RUN_LOCK_ID = 7_300_002

# pg_locks lists the locks of the whole server, and the lock id is the same in
# every database. Only a lock taken in THIS database is ours.
THIS_DATABASE = "database = (SELECT oid FROM pg_database WHERE datname = current_database())"

# A status column that says 'running' is only true while the lock is held.
# Without the lock the run was killed, so it is shown as 'interrupted'.
RUN_STATUS_SQL = f"""
CASE
    WHEN status = 'running' AND NOT EXISTS (
        SELECT 1 FROM pg_locks
        WHERE locktype = 'advisory' AND classid = 0 AND objid = {RUN_LOCK_ID} AND granted
          AND {THIS_DATABASE}
    ) THEN 'interrupted'
    ELSE status
END
"""

HOLDS_LOCK_SQL = f"""
SELECT EXISTS (
    SELECT 1 FROM pg_locks
    WHERE locktype = 'advisory' AND classid = 0 AND objid = {RUN_LOCK_ID}
      AND pid = pg_backend_pid() AND granted AND {THIS_DATABASE}
)
"""

# The newest loaded week tells which file and which rules built the data.
LOADED_WEEK_SQL = """
SELECT source_sha256, rules_version FROM bronze.loaded_weeks ORDER BY week_start DESC LIMIT 1
"""

# Rows with no loaded week behind them were put there by an older version.
ROWS_SQL = 'SELECT EXISTS (SELECT 1 FROM bronze.raw_order_lines) OR EXISTS (SELECT 1 FROM silver.order_lines)'


class RunLock:
    """The held lock. check() proves it is still ours."""

    def __init__(self, raw_connection):
        self.raw = raw_connection

    def check(self) -> None:
        try:
            cursor = self.raw.cursor()
            cursor.execute(HOLDS_LOCK_SQL)
            held = cursor.fetchone()[0]
            cursor.close()
        except Exception:
            raise PipelineError('The run lock was lost: its database connection is gone') from None
        if not held:
            raise PipelineError('The run lock was lost')


@contextmanager
def run_lock(engine):
    """Hold the run lock for the length of the with block.

    The connection is detached from the pool: it stays open and idle for the
    whole run and is closed (so the lock is freed) when the block ends.
    """
    fairy = engine.raw_connection()
    raw = fairy.driver_connection  # the plain psycopg2 connection
    fairy.detach()
    raw.autocommit = True
    try:
        cursor = raw.cursor()
        cursor.execute('SELECT pg_try_advisory_lock(%s)', (RUN_LOCK_ID,))
        got_it = cursor.fetchone()[0]
        cursor.close()
        if not got_it:
            raise PipelineError('Another pipeline run is already in progress')
        yield RunLock(raw)
    finally:
        try:
            raw.close()
        except Exception:
            logger.warning('Could not close the run lock connection')


def mark_dead_runs(conn) -> int:
    """Close every run still marked 'running'. Call it while holding the lock.

    We hold the only lock, so any run still marked 'running' is a dead one.
    """
    return conn.execute(text("""
        UPDATE bronze.pipeline_runs
        SET status = 'interrupted', finished_at = NOW(),
            error_message = 'The process ended before the run finished'
        WHERE status = 'running'
    """)).rowcount


def loaded_source(engine) -> Optional[tuple]:
    """(sha256, rules_version) of the newest loaded week, or None when no week is loaded."""
    with engine.connect() as conn:
        week = conn.execute(text(LOADED_WEEK_SQL)).fetchone()
    return (week.source_sha256, week.rules_version) if week else None


def holds_rows(engine) -> bool:
    """True when bronze or silver has rows, whether or not any week is recorded as loaded."""
    with engine.connect() as conn:
        return conn.execute(text(ROWS_SQL)).scalar()


# ---- what a run did ----------------------------------------------------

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


def _run_note(conn, weeks_loaded: int, verb: str) -> str:
    done = conn.execute(text('SELECT EXISTS (SELECT 1 FROM bronze.loaded_weeks WHERE week_start = :last)'),
                        {'last': online_retail.LAST_WEEK}).scalar()
    if not weeks_loaded:
        return 'replay complete' if done else 'nothing new to load'
    note = f'{verb} {weeks_loaded} week{"" if weeks_loaded == 1 else "s"}'
    return f'{note}; replay complete' if done else note


def record_success(conn, run_id: str, extracted, started: float, verb: str) -> None:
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


def run_counts(conn, run_id: str) -> dict:
    """The lines the run has loaded so far, over all its attempts."""
    totals = conn.execute(text(RUN_TOTALS_SQL), {'run_id': run_id}).fetchone()
    return {'source_rows': totals.source_rows, 'records_loaded': totals.records_loaded,
            'records_quarantined': totals.records_quarantined}


def record_progress(conn, run_id: str) -> None:
    """After each week of a longer run, show how far the database has got."""
    covered_from, covered_to = conn.execute(text(COVERED_SQL)).fetchone()
    conn.execute(text(PROGRESS_SQL), {'covered_from': covered_from, 'covered_to': covered_to, 'run_id': run_id})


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


def record_run_plan(engine, run_id: str, extracted, mode: str, business_date: Optional[date]) -> None:
    """Save the file's hash and size and what the run set out to do, so a failed run has them."""
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE bronze.pipeline_runs
            SET source_sha256 = :sha256, source_origin = :origin, source_rows = :rows,
                mode = :mode, business_date = :business_date
            WHERE run_id = :run_id
        """), {'sha256': extracted.sha256, 'origin': extracted.origin, 'rows': len(extracted.lines),
               'mode': mode, 'business_date': business_date, 'run_id': run_id})
