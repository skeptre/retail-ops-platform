-- A return rate can be far above 100: 1 unit sold and 1,000 returned is
-- 100000.00, which did not fit NUMERIC(7,2) and aborted the whole load.
ALTER TABLE gold.product_returns ALTER COLUMN return_rate TYPE NUMERIC(14,2);

-- Old failed runs stored raw database errors, which can name the host, the
-- user and the SQL. From now on only a safe short text is stored.
UPDATE bronze.pipeline_runs SET error_message = NULL;
