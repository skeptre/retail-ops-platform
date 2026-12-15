"""Silver order lines: type, classify and quarantine the bronze rows.

Two decisions live here.

1. What is bad data (quarantined, kept in bronze with a reason, never in silver):
   a missing invoice or stock code, an invoice, stock code or country that
   is too long, a quantity or price that is not a number,
   a zero quantity, a quantity, price or customer id too big for its silver
   column, a date that cannot be read (shape or calendar, e.g. 30 February),
   lies in the future or lies outside the business week the line was loaded
   in, a customer id that is not a number, a missing country.

2. What is a real business event (kept in silver and labelled with line_type):
   - sale:         an all-digit invoice with a quantity and a price above zero
   - cancellation: the invoice number starts with C, the quantity is negative
                   and the price is above zero
   - adjustment:   everything else: stock written off, bad-debt entries, free
                   lines, a C invoice that does not look like a return

Cancellations are returns, not errors, so they must not count towards the
quarantine rate.
"""
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)

# Largest values silver can hold. 1,000,000 x 1,000,000 is still below the
# 10^12 limit of line_amount NUMERIC(14,2), and a customer id must fit INT.
MAX_QUANTITY = 1_000_000
MAX_PRICE = 1_000_000
MAX_CUSTOMER_ID = 2_147_483_647

# Real codes are a few characters. A very long value can break an index, so
# anything past these limits is bad data.
MAX_INVOICE_LENGTH = 20
MAX_STOCK_CODE_LENGTH = 20
MAX_COUNTRY_LENGTH = 60

# CASE checks its branches in order and stops at the first match, so the
# casts in later branches only run on values the earlier branches proved safe.
QUARANTINE_SQL = rf"""
UPDATE bronze.raw_order_lines b
SET _is_quarantined = TRUE,
    _quarantine_reason = r.reason
FROM (
    SELECT _id,
        CASE
            WHEN invoice IS NULL OR btrim(invoice) = ''              THEN 'missing invoice'
            WHEN stock_code IS NULL OR btrim(stock_code) = ''        THEN 'missing stock code'
            WHEN length(btrim(invoice)) > {MAX_INVOICE_LENGTH}       THEN 'invoice number too long'
            WHEN length(btrim(stock_code)) > {MAX_STOCK_CODE_LENGTH} THEN 'stock code too long'
            WHEN length(btrim(country)) > {MAX_COUNTRY_LENGTH}       THEN 'country too long'
            WHEN line_no IS NULL OR line_no !~ '^[0-9]+$'            THEN 'missing line number'
            WHEN quantity IS NULL OR quantity !~ '^-?[0-9]+(\.0+)?$' THEN 'quantity is not a whole number'
            WHEN quantity::NUMERIC = 0                               THEN 'zero quantity'
            WHEN ABS(quantity::NUMERIC) > {MAX_QUANTITY}             THEN 'quantity out of range'
            WHEN price IS NULL OR price !~ '^-?[0-9]+(\.[0-9]+)?$'   THEN 'price is not a number'
            WHEN ABS(price::NUMERIC) >= {MAX_PRICE}                  THEN 'price out of range'
            WHEN invoice_date IS NULL
              OR invoice_date !~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}[ T][0-9]{{2}}:[0-9]{{2}}(:[0-9]{{2}}(\.[0-9]+)?)?$'
              OR NOT pg_input_is_valid(invoice_date, 'timestamp')    THEN 'invoice date cannot be read'
            WHEN invoice_date::TIMESTAMP > (NOW() AT TIME ZONE 'Europe/London')
                                                                     THEN 'invoice date is in the future'
            WHEN invoice_date::TIMESTAMP::DATE NOT BETWEEN business_week AND business_week + 6
                                                                     THEN 'invoice date is outside its week'
            WHEN customer_id IS NOT NULL AND customer_id !~ '^[0-9]+(\.0+)?$'
                                                                     THEN 'customer id is not a number'
            WHEN customer_id::NUMERIC > {MAX_CUSTOMER_ID}            THEN 'customer id out of range'
            WHEN country IS NULL OR btrim(country) = ''              THEN 'missing country'
        END AS reason
    FROM bronze.raw_order_lines
    WHERE business_week = ANY(CAST(:weeks AS DATE[]))
) r
WHERE b._id = r._id
  AND r.reason IS NOT NULL;
"""

INSERT_SQL = r"""
INSERT INTO silver.order_lines (
    line_no, invoice_no, stock_code, quantity, unit_price, line_amount,
    invoice_ts, invoice_date, customer_id, country, line_type, is_product, description, _bronze_id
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
        WHEN btrim(invoice) ~ '^[0-9]+$'
         AND quantity::NUMERIC > 0 AND price::NUMERIC > 0    THEN 'sale'
        WHEN btrim(invoice) ~* '^C'
         AND quantity::NUMERIC < 0 AND price::NUMERIC > 0    THEN 'cancellation'
        ELSE 'adjustment'
    END,
    -- Real products have a five-digit code, sometimes with a letter suffix
    -- (85123A). Postage, fees, samples and manual entries do not (POST, M, D).
    btrim(stock_code) ~ '^[0-9]{5}[A-Za-z]*$',
    NULLIF(btrim(description), ''),
    _id
FROM bronze.raw_order_lines
WHERE NOT _is_quarantined
  AND business_week = ANY(CAST(:weeks AS DATE[]));
"""


def run(conn, weeks) -> tuple[int, int]:
    """Quarantine and type the bronze rows of the given weeks.

    Returns (rows inserted into silver, rows quarantined).
    """
    params = {'weeks': list(weeks)}
    quarantined = conn.execute(text(QUARANTINE_SQL), params).rowcount
    inserted = conn.execute(text(INSERT_SQL), params).rowcount
    logger.info(f'Silver order lines: {inserted:,} inserted, {quarantined:,} quarantined')
    return inserted, quarantined
