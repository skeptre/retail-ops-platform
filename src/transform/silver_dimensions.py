"""Silver dimensions built from the order lines: markets and products.

Both are small, so every load rebuilds them in full from silver. DELETE (not
TRUNCATE) lets a reader keep seeing the old rows until the commit.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

MARKETS_SQL = """
INSERT INTO silver.markets (country, is_domestic, first_order_date, last_order_date)
SELECT
    country,
    country = 'United Kingdom',
    MIN(invoice_date),
    MAX(invoice_date)
FROM silver.order_lines
GROUP BY country;
"""

# One stock code can carry several descriptions over two years (renames,
# typos, notes typed by staff). The description used most often on sale lines
# wins; a tie goes to the most recent one. Lines without a description are
# ignored unless the code never had one.
PRODUCTS_SQL = """
WITH described AS (
    SELECT stock_code, description, line_type, invoice_date, is_product
    FROM silver.order_lines
),
ranked AS (
    SELECT
        stock_code,
        description,
        ROW_NUMBER() OVER (
            PARTITION BY stock_code
            ORDER BY (description IS NULL),
                     COUNT(*) FILTER (WHERE line_type = 'sale') DESC,
                     MAX(invoice_date) DESC,
                     description
        ) AS position
    FROM described
    GROUP BY stock_code, description
)
INSERT INTO silver.products (
    stock_code, description, description_variants, is_product, first_seen, last_seen
)
SELECT
    d.stock_code,
    r.description,
    COUNT(DISTINCT d.description),
    BOOL_OR(d.is_product),
    MIN(d.invoice_date),
    MAX(d.invoice_date)
FROM described d
JOIN ranked r ON r.stock_code = d.stock_code AND r.position = 1
GROUP BY d.stock_code, r.description;
"""


def run(conn) -> tuple[int, int]:
    """Returns (markets, products)."""
    conn.execute(text('DELETE FROM silver.markets'))
    conn.execute(text('DELETE FROM silver.products'))
    markets = conn.execute(text(MARKETS_SQL)).rowcount
    products = conn.execute(text(PRODUCTS_SQL)).rowcount
    logger.info(f'Silver dimensions: {markets} markets, {products:,} products')
    return markets, products
