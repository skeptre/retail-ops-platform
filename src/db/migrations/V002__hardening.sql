-- Gold columns hold sums of many silver lines. One line can be worth almost
-- 10^12 and a rate can be 100000.00 (1 sold, 1,000 returned), so a fixed
-- precision can always overflow and abort the whole load. Sums and rates have
-- no precision limit, and counts are BIGINT.
ALTER TABLE gold.daily_market_sales
    ALTER COLUMN gross_revenue   TYPE NUMERIC,
    ALTER COLUMN returns_value   TYPE NUMERIC,
    ALTER COLUMN net_revenue     TYPE NUMERIC,
    ALTER COLUMN order_count     TYPE BIGINT,
    ALTER COLUMN units_sold      TYPE BIGINT,
    ALTER COLUMN avg_order_value TYPE NUMERIC;

ALTER TABLE gold.product_returns
    ALTER COLUMN units_sold     TYPE BIGINT,
    ALTER COLUMN units_returned TYPE BIGINT,
    ALTER COLUMN returns_value  TYPE NUMERIC,
    ALTER COLUMN return_rate    TYPE NUMERIC;

-- Old failed runs stored raw database errors, which can name the host, the
-- user and the SQL. From now on only a safe short text is stored.
UPDATE bronze.pipeline_runs SET error_message = NULL;
