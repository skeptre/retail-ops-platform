"""Quality gate.

The checks run inside the load transaction, after bronze, silver and gold are
rebuilt. If an error-severity check fails, run_checks raises, the transaction
rolls back, and the database keeps the last good load. A bad file can never
replace good data.
"""
import logging
import os

from sqlalchemy import text

from src.errors import PipelineError

logger = logging.getLogger(__name__)


class QualityGateError(PipelineError):
    """An error-severity check failed. Retrying the same data cannot fix it.

    The message holds only check names and counts, so it is safe to store.
    """


# Silver lines that count in gold: products only, sales and cancellations only.
DAILY_MATCH_SQL = """
WITH expected AS (
    SELECT invoice_date AS report_date, country,
           SUM(CASE WHEN line_type = 'sale' THEN line_amount ELSE 0 END)          AS gross,
           -SUM(CASE WHEN line_type = 'cancellation' THEN line_amount ELSE 0 END) AS returned,
           SUM(line_amount)                                                       AS net,
           COUNT(DISTINCT CASE WHEN line_type = 'sale' THEN invoice_no END)       AS orders,
           SUM(CASE WHEN line_type = 'sale' THEN quantity ELSE 0 END)             AS units
    FROM silver.order_lines
    WHERE is_product AND line_type IN ('sale', 'cancellation')
    GROUP BY invoice_date, country
)
SELECT COUNT(*)
FROM expected e
FULL JOIN gold.daily_market_sales g USING (report_date, country)
WHERE e.gross IS NULL OR g.gross_revenue IS NULL
   OR g.gross_revenue  <> e.gross
   OR g.returns_value  <> e.returned
   OR g.net_revenue    <> e.net
   OR g.order_count    <> e.orders
   OR g.units_sold     <> e.units
   OR g.avg_order_value IS DISTINCT FROM ROUND(e.gross / NULLIF(e.orders, 0), 2)
"""

RETURNS_MATCH_SQL = """
WITH expected AS (
    SELECT DATE_TRUNC('month', invoice_date)::DATE AS report_month, stock_code,
           SUM(CASE WHEN line_type = 'sale' THEN quantity ELSE 0 END)             AS sold,
           -SUM(CASE WHEN line_type = 'cancellation' THEN quantity ELSE 0 END)    AS returned,
           -SUM(CASE WHEN line_type = 'cancellation' THEN line_amount ELSE 0 END) AS returned_value,
           -SUM(CASE WHEN line_type = 'cancellation' THEN quantity END)           AS returned_or_null
    FROM silver.order_lines
    WHERE is_product AND line_type IN ('sale', 'cancellation')
    GROUP BY 1, stock_code
)
SELECT COUNT(*)
FROM expected e
FULL JOIN gold.product_returns g USING (report_month, stock_code)
WHERE e.sold IS NULL OR g.units_sold IS NULL
   OR g.units_sold      <> e.sold
   OR g.units_returned  <> e.returned
   OR g.returns_value   <> e.returned_value
   OR g.return_rate IS DISTINCT FROM ROUND(e.returned_or_null * 100.0 / NULLIF(e.sold, 0), 2)
"""


def build_checks() -> list[dict]:
    # A truncated download would still parse, so a row-count floor guards
    # against loading half a file. The real file has about 1.04M lines after
    # the sheet overlap is removed.
    min_rows = int(os.getenv('MIN_EXPECTED_ROWS', '900000'))
    max_quarantine_pct = float(os.getenv('MAX_QUARANTINE_PCT', '5'))
    max_cancellation_pct = float(os.getenv('MAX_CANCELLATION_PCT', '5'))

    return [
        {
            'name': 'bronze_row_count_at_least_expected',
            'sql': 'SELECT COUNT(*) FROM bronze.raw_order_lines',
            'min_value': min_rows,
            'severity': 'error',
        },
        {
            'name': 'silver_order_lines_not_empty',
            'sql': 'SELECT COUNT(*) FROM silver.order_lines',
            'min_value': 1,
            'severity': 'error',
        },
        {
            'name': 'quarantine_rate_within_limit',
            'sql': """
                SELECT ROUND(
                    COUNT(*) FILTER (WHERE _is_quarantined) * 100.0 / NULLIF(COUNT(*), 0), 2
                )
                FROM bronze.raw_order_lines
            """,
            'max_value': max_quarantine_pct,
            'severity': 'error',
        },
        {
            'name': 'gold_revenue_matches_silver',
            'sql': """
                SELECT ABS(
                    (SELECT COALESCE(SUM(net_revenue), 0) FROM gold.daily_market_sales)
                  - (SELECT COALESCE(SUM(line_amount), 0) FROM silver.order_lines
                     WHERE is_product AND line_type IN ('sale', 'cancellation'))
                )
            """,
            'max_value': 0.01,
            'severity': 'error',
        },
        {
            # Recomputes every gold daily number from silver, in a different
            # way than the transform, and counts the rows that differ, are
            # missing or are extra.
            'name': 'daily_sales_match_silver',
            'sql': DAILY_MATCH_SQL,
            'expected_value': 0,
            'severity': 'error',
        },
        {
            'name': 'product_returns_match_silver',
            'sql': RETURNS_MATCH_SQL,
            'expected_value': 0,
            'severity': 'error',
        },
        {
            'name': 'cancellation_rate_within_limit',
            'sql': """
                SELECT ROUND(
                    COUNT(*) FILTER (WHERE line_type = 'cancellation') * 100.0 / NULLIF(COUNT(*), 0), 2
                )
                FROM silver.order_lines
            """,
            'max_value': max_cancellation_pct,
            'severity': 'warning',
        },
        {
            'name': 'gold_product_returns_not_empty',
            'sql': 'SELECT COUNT(*) FROM gold.product_returns',
            'min_value': 1,
            'severity': 'warning',
        },
    ]


def evaluate(check: dict, result) -> bool:
    """True when the result satisfies the check's rule."""
    if 'expected_value' in check and result != check['expected_value']:
        return False
    if 'max_value' in check and float(result or 0) > check['max_value']:
        return False
    if 'min_value' in check and (result is None or result < check['min_value']):
        return False
    return True


def run_checks(conn) -> None:
    checks = build_checks()
    logger.info(f'Running {len(checks)} quality checks')
    failures = []

    for check in checks:
        result = conn.execute(text(check['sql'])).scalar()
        if evaluate(check, result):
            logger.info(f'PASS | {check["name"]} | result: {result}')
        else:
            msg = f'FAIL [{check["severity"].upper()}] | {check["name"]} | result: {result}'
            logger.warning(msg)
            if check['severity'] == 'error':
                failures.append(msg)

    if failures:
        raise QualityGateError('Quality checks failed:\n' + '\n'.join(failures))

    logger.info('All error-severity quality checks passed')
