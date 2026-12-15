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
            'name': 'every_bronze_row_accounted_for',
            'sql': """
                SELECT (SELECT COUNT(*) FROM bronze.raw_order_lines)
                     - (SELECT COUNT(*) FROM bronze.raw_order_lines WHERE _is_quarantined)
                     - (SELECT COUNT(*) FROM silver.order_lines)
            """,
            'expected_value': 0,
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
            'name': 'sales_have_positive_quantity',
            'sql': "SELECT COUNT(*) FROM silver.order_lines WHERE line_type = 'sale' AND quantity <= 0",
            'expected_value': 0,
            'severity': 'error',
        },
        {
            'name': 'no_future_invoices',
            'sql': """
                SELECT COUNT(*) FROM silver.order_lines
                WHERE invoice_ts > (NOW() AT TIME ZONE 'Europe/London')
            """,
            'expected_value': 0,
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
