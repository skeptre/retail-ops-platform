"""Gold: units sold and returned per product per month.

This replaces the old inventory-health table. The real dataset has no stock
levels, but it does have cancellations, so the returns rate is the honest
operational metric to serve.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

SQL = """
INSERT INTO gold.product_returns (
    report_month, stock_code, description,
    units_sold, units_returned, returns_value, return_rate
)
SELECT
    DATE_TRUNC('month', o.invoice_date)::DATE,
    o.stock_code,
    p.description,
    COALESCE(SUM(o.quantity) FILTER (WHERE o.line_type = 'sale'), 0),
    COALESCE(-SUM(o.quantity) FILTER (WHERE o.line_type = 'cancellation'), 0),
    COALESCE(-SUM(o.line_amount) FILTER (WHERE o.line_type = 'cancellation'), 0),
    ROUND(
        -SUM(o.quantity) FILTER (WHERE o.line_type = 'cancellation') * 100.0
        / NULLIF(SUM(o.quantity) FILTER (WHERE o.line_type = 'sale'), 0),
        2
    )
FROM silver.order_lines o
LEFT JOIN silver.products p ON p.stock_code = o.stock_code
WHERE o.is_product
  AND o.line_type IN ('sale', 'cancellation')
GROUP BY 1, 2, 3;
"""


def run(conn) -> int:
    rows = conn.execute(text(SQL)).rowcount
    logger.info(f'Gold product returns: {rows:,} rows')
    return rows
