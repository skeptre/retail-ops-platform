"""Quality gate.

The checks run inside the load transaction, after the weeks being loaded have
been added to bronze, silver and gold. If an error-severity check fails,
run_checks raises, the transaction rolls back, and the database keeps what it
had. A bad week can never replace good data.

Rate checks look at each loaded week on its own and judge the worst one, so a
bad week cannot hide among good ones. The gold checks look only at the days and
months those weeks touch.
"""
import logging
import os

from sqlalchemy import text

from src.errors import PipelineError
from src.orchestrate.replay import day_range, month_range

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
      AND invoice_date >= :day_from AND invoice_date < :day_to
    GROUP BY invoice_date, country
)
SELECT COUNT(*)
FROM expected e
FULL JOIN (SELECT * FROM gold.daily_market_sales WHERE report_date >= :day_from AND report_date < :day_to) g
     USING (report_date, country)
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
      AND invoice_date >= :month_from AND invoice_date < :month_to
    GROUP BY 1, stock_code
)
SELECT COUNT(*)
FROM expected e
FULL JOIN (SELECT * FROM gold.product_returns WHERE report_month >= :month_from AND report_month < :month_to) g
     USING (report_month, stock_code)
WHERE e.sold IS NULL OR g.units_sold IS NULL
   OR g.units_sold      <> e.sold
   OR g.units_returned  <> e.returned
   OR g.returns_value   <> e.returned_value
   OR g.return_rate IS DISTINCT FROM ROUND(e.returned_or_null * 100.0 / NULLIF(e.sold, 0), 2)
"""


def build_checks(weeks, source_rows: int) -> list[dict]:
    """The checks for a load of these weeks, which held source_rows lines in the file."""
    # A file that is too short is refused before it is archived (see
    # online_retail.check_source), so there is no row-count floor here.
    max_quarantine_pct = float(os.getenv('MAX_QUARANTINE_PCT', '5'))
    max_cancellation_pct = float(os.getenv('MAX_CANCELLATION_PCT', '5'))

    day_from, day_to = day_range(weeks)
    month_from, month_to = month_range(weeks)
    params = {
        'weeks': list(weeks), 'day_from': day_from, 'day_to': day_to,
        'month_from': month_from, 'month_to': month_to,
    }

    checks = [
        {
            # The worst week counts, not the average of all of them.
            'name': 'quarantine_rate_within_limit',
            'sql': """
                SELECT MAX(rate) FROM (
                    SELECT ROUND(COUNT(*) FILTER (WHERE _is_quarantined) * 100.0 / COUNT(*), 2) AS rate
                    FROM bronze.raw_order_lines
                    WHERE business_week = ANY(CAST(:weeks AS DATE[]))
                    GROUP BY business_week
                ) per_week
            """,
            'max_value': max_quarantine_pct,
            'severity': 'error',
        },
        {
            # Every line of the loaded weeks is either in silver or quarantined.
            'name': 'source_rows_equal_silver_plus_quarantined',
            'sql': """
                SELECT
                    (SELECT COUNT(*) FROM bronze.raw_order_lines b
                     JOIN silver.order_lines s ON s._bronze_id = b._id
                     WHERE b.business_week = ANY(CAST(:weeks AS DATE[])))
                  + (SELECT COUNT(*) FROM bronze.raw_order_lines
                     WHERE _is_quarantined AND business_week = ANY(CAST(:weeks AS DATE[])))
            """,
            'expected_value': source_rows,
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
                SELECT MAX(rate) FROM (
                    SELECT ROUND(COUNT(*) FILTER (WHERE line_type = 'cancellation') * 100.0 / COUNT(*), 2) AS rate
                    FROM silver.order_lines
                    WHERE invoice_date >= :day_from AND invoice_date < :day_to
                    GROUP BY DATE_TRUNC('week', invoice_date)
                ) per_week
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
    for check in checks:
        check['params'] = params
    return checks


def evaluate(check: dict, result) -> bool:
    """True when the result satisfies the check's rule."""
    if 'expected_value' in check and result != check['expected_value']:
        return False
    if 'max_value' in check and float(result or 0) > check['max_value']:
        return False
    if 'min_value' in check and (result is None or result < check['min_value']):
        return False
    return True


def run_checks(conn, weeks, source_rows: int) -> None:
    checks = build_checks(weeks, source_rows)
    logger.info(f'Running {len(checks)} quality checks')
    failures = []

    for check in checks:
        result = conn.execute(text(check['sql']), check['params']).scalar()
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
