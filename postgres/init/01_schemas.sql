-- raw: exact copy of the Olist CSV files
CREATE SCHEMA IF NOT EXISTS raw;
-- staging: data transformed by Spark, not validated yet
CREATE SCHEMA IF NOT EXISTS staging;
-- marts: validated data, ready for business use
CREATE SCHEMA IF NOT EXISTS marts;