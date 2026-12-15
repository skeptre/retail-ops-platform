"""Silver: the name of each product over time, one row per period.

The rule, in three steps:
1. Only sale lines count (a price above zero, a quantity above zero). Returns,
   free lines and write-offs cannot rename a product.
2. A product's name in a month is the description used on most of its sale
   lines that month. A tie goes to the alphabetically first name (byte order,
   so every database gives the same answer).
3. A period starts in the first month whose name differs from the month before
   it that had a sale. It ends on the last day before the next period starts;
   the last one has valid_to NULL. A month without a sale keeps the period
   before it.

The table is small, so every load rebuilds it in full from silver.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

SQL = """
WITH counted AS (
    SELECT stock_code, DATE_TRUNC('month', invoice_date)::DATE AS month, description AS name, COUNT(*) AS lines
    FROM silver.order_lines
    WHERE line_type = 'sale' AND description IS NOT NULL
    GROUP BY 1, 2, 3
),
monthly AS (
    SELECT DISTINCT ON (stock_code, month) stock_code, month, name
    FROM counted
    ORDER BY stock_code, month, lines DESC, name COLLATE "C"
),
marked AS (
    SELECT stock_code, month, name,
           name IS DISTINCT FROM LAG(name) OVER (PARTITION BY stock_code ORDER BY month) AS starts_period
    FROM monthly
),
starts AS (
    SELECT stock_code, month AS valid_from, name FROM marked WHERE starts_period
)
INSERT INTO silver.product_names (stock_code, name, valid_from, valid_to)
SELECT stock_code, name, valid_from,
       LEAD(valid_from) OVER (PARTITION BY stock_code ORDER BY valid_from) - 1
FROM starts;
"""


def run(conn) -> int:
    conn.execute(text('DELETE FROM silver.product_names'))
    rows = conn.execute(text(SQL)).rowcount
    logger.info(f'Silver product names: {rows:,} periods')
    return rows
