from fastapi import APIRouter, Query
from sqlalchemy import text
from src.db.connection import API_TIMEOUT_S, get_engine
from src.db.runs import RUN_STATUS_SQL

router = APIRouter()

@router.get('/runs')
def pipeline_runs(limit: int = Query(10, ge=1, le=100)):
    sql = f"""
        SELECT
            run_id,
            flow_name,
            {RUN_STATUS_SQL} AS status,
            started_at,
            finished_at,
            source_rows,
            records_loaded,
            records_quarantined,
            load_seconds,
            source_origin,
            source_sha256,
            mode,
            business_date,
            covered_from,
            covered_to,
            note,
            error_message
        FROM bronze.pipeline_runs
        ORDER BY started_at DESC
        LIMIT :limit
    """
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(text(sql), {'limit': limit}).fetchall()
    return [dict(row._mapping) for row in rows]