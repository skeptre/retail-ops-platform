import logging

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy import text

from src.db.connection import API_TIMEOUT_S, get_engine
from src.db.runs import RUN_STATUS_SQL
from src.errors import describe_database_error

router = APIRouter()
logger = logging.getLogger(__name__)

# UndefinedTable and InvalidSchemaName: the database answers, the pipeline has not made its tables yet.
NO_TABLES_YET = ('42P01', '3F000')

# status is the run's real state: a 'running' row without the run lock is shown
# as 'interrupted'. finished_at is NULL while a run is in progress.
RUNS_SQL = f"""
SELECT {RUN_STATUS_SQL} AS status, started_at, finished_at
FROM bronze.pipeline_runs
ORDER BY started_at DESC
"""


@router.get('/health')
def health_check():
    """Is the database up, and how did the last finished run end?

    status follows the last run that is no longer in progress: healthy if it
    succeeded, degraded otherwise. A run in progress changes only
    pipeline_status. Only an unreachable database gives 503.
    """
    try:
        with get_engine(API_TIMEOUT_S).connect() as conn:
            runs = conn.execute(text(RUNS_SQL)).fetchall()
    except Exception as exc:
        if getattr(getattr(exc, 'orig', None), 'pgcode', None) in NO_TABLES_YET:
            return {'status': 'degraded', 'db_connected': True,
                    'pipeline_status': 'never_run', 'last_pipeline_run': None}
        # The error text can hold the host, port and user, so only its type is logged.
        logger.error(f'Health check could not read the database: {describe_database_error(exc)}')
        return JSONResponse(
            status_code=503,
            content={'status': 'unhealthy', 'db_connected': False},
        )

    last_finished = next((run for run in runs if run.status != 'running'), None)
    return {
        'status': 'healthy' if last_finished and last_finished.status == 'success' else 'degraded',
        'db_connected': True,
        'pipeline_status': runs[0].status if runs else 'never_run',
        'last_pipeline_run': (
            last_finished.finished_at.isoformat()
            if last_finished and last_finished.finished_at else None
        ),
    }
