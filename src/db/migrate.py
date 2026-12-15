"""Create the schema and apply numbered migrations, each one exactly once.

    docker/postgres/init.sql          version 1, safe to run any number of times
    src/db/migrations/V002__name.sql  version 2, applied once, then recorded
    src/db/migrations/V003__name.sql  ...

Applied versions are listed in bronze.schema_migrations. A migration never
deletes pipeline data rows (V002 only clears old error texts).
"""
import logging
import re
from pathlib import Path

from src.errors import PipelineError

logger = logging.getLogger(__name__)

SCHEMA_FILE = Path(__file__).resolve().parents[2] / 'docker' / 'postgres' / 'init.sql'
MIGRATIONS_DIR = Path(__file__).resolve().parent / 'migrations'
FILE_NAME = re.compile(r'^V(\d+)__(\w+)\.sql$')

# Any number will do, as long as every run of this code uses the same one.
MIGRATION_LOCK_ID = 7_300_001

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS bronze.schema_migrations (
    version    INT PRIMARY KEY,
    name       TEXT NOT NULL,
    applied_at TIMESTAMPTZ DEFAULT NOW()
)
"""


def migration_files() -> list:
    """Return (version, name, path) for every migration file, in order."""
    found = []
    for path in MIGRATIONS_DIR.glob('V*.sql'):
        match = FILE_NAME.match(path.name)
        if not match:
            raise PipelineError(f'Migration file name is not V<number>__<name>.sql: {path.name}')
        found.append((int(match.group(1)), match.group(2), path))
    found.sort()
    versions = [version for version, _, _ in found]
    if len(set(versions)) != len(versions):
        raise PipelineError('Two migration files have the same version number')
    return found


def run_script(conn, sql: str) -> None:
    """Run SQL text exactly as written.

    exec_driver_sql treats a % in the text as a parameter marker, so a script
    with 'LIKE 100%' or a modulo would crash. A plain cursor call, with no
    parameters at all, leaves every % alone.
    """
    cursor = conn.connection.cursor()
    cursor.execute(sql)
    cursor.close()


def apply_schema(engine) -> list:
    """Bring the database up to date and return the versions applied just now.

    One transaction does it all, under an advisory lock, so two runs that start
    together cannot apply the same migration twice, and a failed migration
    leaves nothing half done.
    """
    applied_now = []
    with engine.begin() as conn:
        conn.exec_driver_sql('SELECT pg_advisory_xact_lock(%s)', (MIGRATION_LOCK_ID,))
        run_script(conn, SCHEMA_FILE.read_text(encoding='utf-8'))
        run_script(conn, CREATE_TABLE_SQL)
        conn.exec_driver_sql(
            "INSERT INTO bronze.schema_migrations (version, name) VALUES (1, 'init') "
            'ON CONFLICT DO NOTHING'
        )
        done = {row[0] for row in conn.exec_driver_sql('SELECT version FROM bronze.schema_migrations')}
        for version, name, path in migration_files():
            if version in done:
                continue
            run_script(conn, path.read_text(encoding='utf-8'))
            conn.exec_driver_sql(
                'INSERT INTO bronze.schema_migrations (version, name) VALUES (%s, %s)',
                (version, name),
            )
            applied_now.append(version)
            logger.info(f'Applied migration {version} ({name})')
    logger.info('Schema is up to date')
    return applied_now
