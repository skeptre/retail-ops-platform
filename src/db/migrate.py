import logging
from pathlib import Path

logger = logging.getLogger(__name__)

SCHEMA_FILE = Path(__file__).resolve().parents[2] / 'docker' / 'postgres' / 'init.sql'


def apply_schema(engine) -> None:
    """Create schemas and tables if they are missing.

    init.sql only uses IF NOT EXISTS statements, so running it on every
    pipeline start is safe and means a fresh database needs no manual setup.
    """
    sql = SCHEMA_FILE.read_text(encoding='utf-8')
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)
    logger.info('Schema is up to date')
