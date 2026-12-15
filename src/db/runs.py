"""Who is running, and which run really ended.

One pipeline run at a time holds an advisory lock on its own database
connection. The lock disappears the moment that connection does, whether the
run finished, crashed or was killed with kill -9. That makes the lock a
reliable "is it still alive" signal, which a status column cannot be.
"""
import logging
from contextlib import contextmanager
from typing import Optional

from sqlalchemy import text

from src.errors import PipelineError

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

# Data loaded by older code has no loaded_weeks. The last successful run still
# knows the file, and silver is not empty.
LAST_SUCCESS_SQL = """
SELECT source_sha256 FROM bronze.pipeline_runs
WHERE status = 'success' AND source_sha256 IS NOT NULL
ORDER BY started_at DESC LIMIT 1
"""

OLD_ROWS_SQL = 'SELECT EXISTS (SELECT 1 FROM silver.order_lines)'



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
    """(sha256, rules_version) of the data in the database, or None for an empty one.

    Weeks loaded by this code say it exactly. Data loaded by older code has no
    loaded weeks: its file is the last successful run's (the sha can be None
    for the oldest code) and its rules version is None, which means "upgrade".
    """
    with engine.connect() as conn:
        week = conn.execute(text(LOADED_WEEK_SQL)).fetchone()
        if week:
            return week.source_sha256, week.rules_version
        sha = conn.execute(text(LAST_SUCCESS_SQL)).scalar()
        has_old_rows = conn.execute(text(OLD_ROWS_SQL)).scalar()
    return (sha, None) if sha or has_old_rows else None
