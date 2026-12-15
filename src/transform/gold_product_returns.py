"""Gold: units sold and returned per product per month.

This replaces the old inventory-health table. The real dataset has no stock
levels, but it does have cancellations, so the returns rate is the honest
operational metric to serve.

description is the product's name in that month: the period in
silver.product_names that covers the month. If no period covers it (a return
before the product's first sale) the most used description on that month's own
cancellation lines is used, a tie going to the alphabetically first.

A week load rebuilds every month its weeks touch: delete those months, insert
them again from silver.
"""
import logging

from sqlalchemy import text

from src.orchestrate.replay import month_range

logger = logging.getLogger(__name__)

DELETE_SQL = 'DELETE FROM gold.product_returns WHERE report_month >= :month_from AND report_month < :month_to'

SQL = """
WITH slice AS (
    SELECT * FROM silver.order_lines
    WHERE invoice_date >= :month_from AND invoice_date < :month_to
),
totals AS (
    SELECT
        DATE_TRUNC('month', invoice_date)::DATE AS report_month,
        stock_code,
        COALESCE(SUM(quantity) FILTER (WHERE line_type = 'sale'), 0) AS units_sold,
        COALESCE(-SUM(quantity) FILTER (WHERE line_type = 'cancellation'), 0) AS units_returned,
        COALESCE(-SUM(line_amount) FILTER (WHERE line_type = 'cancellation'), 0) AS returns_value,
        ROUND(
            -SUM(quantity) FILTER (WHERE line_type = 'cancellation') * 100.0
            / NULLIF(SUM(quantity) FILTER (WHERE line_type = 'sale'), 0),
            2
        ) AS return_rate
    FROM slice
    WHERE is_product AND line_type IN ('sale', 'cancellation')
    GROUP BY 1, 2
),
cancellation_names AS (
    SELECT DISTINCT ON (stock_code, month) stock_code, month, name
    FROM (
        SELECT stock_code, DATE_TRUNC('month', invoice_date)::DATE AS month, description AS name, COUNT(*) AS lines
        FROM slice
        WHERE line_type = 'cancellation' AND description IS NOT NULL
        GROUP BY 1, 2, 3
    ) counted
    ORDER BY stock_code, month, lines DESC, name COLLATE "C"
)
INSERT INTO gold.product_returns (
    report_month, stock_code, description,
    units_sold, units_returned, returns_value, return_rate
)
SELECT t.report_month, t.stock_code, COALESCE(n.name, c.name),
       t.units_sold, t.units_returned, t.returns_value, t.return_rate
FROM totals t
LEFT JOIN silver.product_names n
       ON n.stock_code = t.stock_code
      AND n.valid_from <= t.report_month
      AND (n.valid_to IS NULL OR n.valid_to >= t.report_month)
LEFT JOIN cancellation_names c ON c.stock_code = t.stock_code AND c.month = t.report_month;
"""


def run(conn, weeks) -> int:
    month_from, month_to = month_range(weeks)
    params = {'month_from': month_from, 'month_to': month_to}
    conn.execute(text(DELETE_SQL), params)
    rows = conn.execute(text(SQL), params).rowcount
    logger.info(f'Gold product returns: {rows:,} rows')
    return rows
