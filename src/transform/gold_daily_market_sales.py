"""Gold: revenue per day per country.

Only product lines count. Postage, fees and manual entries are left out, and
so are adjustments. A cancellation has a negative quantity, so its
line_amount is negative: returns_value shows it as a positive number and
net_revenue = gross_revenue - returns_value.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

SQL = """
INSERT INTO gold.daily_market_sales (
    report_date, country, gross_revenue, returns_value, net_revenue,
    order_count, units_sold, avg_order_value
)
SELECT
    invoice_date,
    country,
    COALESCE(SUM(line_amount) FILTER (WHERE line_type = 'sale'), 0),
    COALESCE(-SUM(line_amount) FILTER (WHERE line_type = 'cancellation'), 0),
    SUM(line_amount),
    COUNT(DISTINCT invoice_no) FILTER (WHERE line_type = 'sale'),
    COALESCE(SUM(quantity) FILTER (WHERE line_type = 'sale'), 0),
    ROUND(
        SUM(line_amount) FILTER (WHERE line_type = 'sale')
        / NULLIF(COUNT(DISTINCT invoice_no) FILTER (WHERE line_type = 'sale'), 0),
        2
    )
FROM silver.order_lines
WHERE is_product
  AND line_type IN ('sale', 'cancellation')
GROUP BY invoice_date, country;
"""


def run(conn) -> int:
    rows = conn.execute(text(SQL)).rowcount
    logger.info(f'Gold daily market sales: {rows:,} rows')
    return rows
