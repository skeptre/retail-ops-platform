from datetime import date
from typing import Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import text

from src.db.connection import API_TIMEOUT_S, get_engine

router = APIRouter()

PERIOD_DAYS = {'7d': 7, '30d': 30, '90d': 90}


@router.get('/daily')
def daily_sales(
    # A NUL character cannot be stored in or sent to PostgreSQL text, so it is refused here.
    country: Optional[str] = Query(None, max_length=100, pattern=r'^[^\x00]*$'),
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit: int = Query(100, ge=1, le=1000),
):
    if start_date and end_date and start_date > end_date:
        raise HTTPException(status_code=422, detail='start_date must not be after end_date')

    sql = 'SELECT * FROM gold.daily_market_sales WHERE 1=1'
    params = {'limit': limit}
    if country:
        sql += ' AND country = :country'
        params['country'] = country
    if start_date:
        sql += ' AND report_date >= :start_date'
        params['start_date'] = start_date
    if end_date:
        sql += ' AND report_date <= :end_date'
        params['end_date'] = end_date
    sql += ' ORDER BY report_date DESC, net_revenue DESC LIMIT :limit'

    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).fetchall()
    return [dict(row._mapping) for row in rows]


@router.get('/summary')
def sales_summary(period: Literal['7d', '30d', '90d'] = '7d'):
    """Totals for the last N days of data.

    The dataset ends in December 2011, so the window is counted back from the
    latest date that has sales, not from today.
    """
    days = PERIOD_DAYS[period]
    sql = """
        WITH bounds AS (
            SELECT MAX(report_date) AS last_date FROM gold.daily_market_sales
        ),
        window_rows AS (
            SELECT s.*
            FROM gold.daily_market_sales s, bounds b
            WHERE s.report_date > b.last_date - :days
        )
        SELECT
            (SELECT last_date FROM bounds)                       AS period_end,
            COALESCE(SUM(order_count), 0)                        AS order_count,
            ROUND(COALESCE(SUM(gross_revenue), 0), 2)            AS gross_revenue,
            ROUND(COALESCE(SUM(returns_value), 0), 2)            AS returns_value,
            ROUND(COALESCE(SUM(net_revenue), 0), 2)              AS net_revenue,
            ROUND(SUM(gross_revenue) / NULLIF(SUM(order_count), 0), 2) AS avg_order_value,
            (
                SELECT country FROM window_rows
                GROUP BY country ORDER BY SUM(net_revenue) DESC LIMIT 1
            )                                                    AS top_market
        FROM window_rows
    """
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        row = conn.execute(text(sql), {'days': days}).fetchone()
    return dict(row._mapping) if row is not None else {}
