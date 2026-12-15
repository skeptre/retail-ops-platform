from datetime import date
from typing import Optional

from fastapi import APIRouter, Query
from sqlalchemy import text

from src.db.connection import API_TIMEOUT_S, get_engine

router = APIRouter()


@router.get('/top')
def top_returned_products(
    month: Optional[date] = None,
    min_units_sold: int = Query(50, ge=0),
    limit: int = Query(20, ge=1, le=200),
):
    """Products with the highest return rate in a month (default: latest month).

    min_units_sold filters out products that sold a handful of units, where
    one return would look like a huge rate.
    """
    sql = """
        SELECT report_month, stock_code, description,
               units_sold, units_returned, returns_value, return_rate
        FROM gold.product_returns
        WHERE report_month = COALESCE(
                  DATE_TRUNC('month', CAST(:month AS DATE))::DATE,
                  (SELECT MAX(report_month) FROM gold.product_returns)
              )
          AND units_sold >= :min_units_sold
          AND units_returned > 0
        ORDER BY return_rate DESC NULLS LAST, units_returned DESC
        LIMIT :limit
    """
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(
            text(sql), {'month': month, 'min_units_sold': min_units_sold, 'limit': limit}
        ).fetchall()
    return [dict(row._mapping) for row in rows]


@router.get('/monthly')
def monthly_returns():
    sql = """
        SELECT report_month,
               SUM(units_sold)     AS units_sold,
               SUM(units_returned) AS units_returned,
               ROUND(SUM(returns_value), 2) AS returns_value,
               ROUND(SUM(units_returned) * 100.0 / NULLIF(SUM(units_sold), 0), 2) AS return_rate
        FROM gold.product_returns
        GROUP BY report_month
        ORDER BY report_month DESC
    """
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(text(sql)).fetchall()
    return [dict(row._mapping) for row in rows]
