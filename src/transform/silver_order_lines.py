"""Silver order lines: type, classify and quarantine the bronze rows.

Two decisions live here.

1. What is bad data (quarantined, kept in bronze with a reason, never in silver):
   a missing invoice or stock code, a quantity or price that is not a number,
   a zero quantity, a date that cannot be read or lies in the future, a
   customer id that is not a number, a missing country.

2. What is a real business event (kept in silver and labelled with line_type):
   - cancellation: the invoice number starts with C
   - adjustment:   not a cancellation, and the quantity is negative (stock
                   written off), the price is negative (bad-debt entries) or
                   the invoice number is not all digits
   - sale:         everything else

Cancellations are returns, not errors, so they must not count towards the
quarantine rate.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

# CASE checks its branches in order and stops at the first match, so the
# casts in later branches only run on values the earlier branches proved safe.
QUARANTINE_SQL = r"""
UPDATE bronze.raw_order_lines b
SET _is_quarantined = TRUE,
    _quarantine_reason = r.reason
FROM (
    SELECT _id,
        CASE
            WHEN invoice IS NULL OR btrim(invoice) = ''              THEN 'missing invoice'
            WHEN stock_code IS NULL OR btrim(stock_code) = ''        THEN 'missing stock code'
            WHEN line_no IS NULL OR line_no !~ '^[0-9]+$'            THEN 'missing line number'
            WHEN quantity IS NULL OR quantity !~ '^-?[0-9]+(\.0+)?$' THEN 'quantity is not a whole number'
            WHEN quantity::NUMERIC = 0                               THEN 'zero quantity'
            WHEN price IS NULL OR price !~ '^-?[0-9]+(\.[0-9]+)?$'   THEN 'price is not a number'
            WHEN invoice_date IS NULL
              OR invoice_date !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?$'
                                                                     THEN 'invoice date cannot be read'
            WHEN invoice_date::TIMESTAMP > (NOW() AT TIME ZONE 'Europe/London')
                                                                     THEN 'invoice date is in the future'
            WHEN customer_id IS NOT NULL AND customer_id !~ '^[0-9]+(\.0+)?$'
                                                                     THEN 'customer id is not a number'
            WHEN country IS NULL OR btrim(country) = ''              THEN 'missing country'
        END AS reason
    FROM bronze.raw_order_lines
) r
WHERE b._id = r._id
  AND r.reason IS NOT NULL;
"""

INSERT_SQL = r"""
INSERT INTO silver.order_lines (
    line_no, invoice_no, stock_code, quantity, unit_price, line_amount,
    invoice_ts, invoice_date, customer_id, country, line_type, is_product, _bronze_id
)
SELECT
    line_no::BIGINT,
    upper(btrim(invoice)),
    upper(btrim(stock_code)),
    quantity::NUMERIC::INT,
    price::NUMERIC(12,3),
    ROUND(quantity::NUMERIC * price::NUMERIC, 2),
    invoice_date::TIMESTAMP,
    invoice_date::TIMESTAMP::DATE,
    customer_id::NUMERIC::INT,
    btrim(country),
    CASE
        WHEN btrim(invoice) ~* '^C'           THEN 'cancellation'
        WHEN quantity::NUMERIC < 0
          OR price::NUMERIC < 0
          OR btrim(invoice) !~ '^[0-9]+$'     THEN 'adjustment'
        ELSE 'sale'
    END,
    -- Real products have a five-digit code, sometimes with a letter suffix
    -- (85123A). Postage, fees, samples and manual entries do not (POST, M, D).
    btrim(stock_code) ~ '^[0-9]{5}[A-Za-z]*$',
    _id
FROM bronze.raw_order_lines
WHERE NOT _is_quarantined;
"""


def run(conn) -> tuple[int, int]:
    """Returns (rows inserted into silver, rows quarantined)."""
    quarantined = conn.execute(text(QUARANTINE_SQL)).rowcount
    inserted = conn.execute(text(INSERT_SQL)).rowcount
    logger.info(f'Silver order lines: {inserted:,} inserted, {quarantined:,} quarantined')
    return inserted, quarantined
