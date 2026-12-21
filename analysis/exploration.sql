-- Olist raw data checks. Run in psql connected to olist.
-- For SQL-only clients, skip the three psql commands below.

-- List schemas to verify database initialization.
\dn
-- Confirm that all nine raw tables exist.
\dt raw.*
-- Inspect order column types and the ingested_at default.
\d raw.orders

-- 1. Reproduce the loader's row counts in one read-only result.
-- The loader executed COUNT(*) separately for each table.
SELECT 'customers' AS table_name, COUNT(*) AS rows_loaded FROM raw.customers
UNION ALL SELECT 'geolocation', COUNT(*) FROM raw.geolocation
UNION ALL SELECT 'order_items', COUNT(*) FROM raw.order_items
UNION ALL SELECT 'order_payments', COUNT(*) FROM raw.order_payments
UNION ALL SELECT 'order_reviews', COUNT(*) FROM raw.order_reviews
UNION ALL SELECT 'orders', COUNT(*) FROM raw.orders
UNION ALL SELECT 'products', COUNT(*) FROM raw.products
UNION ALL SELECT 'sellers', COUNT(*) FROM raw.sellers
UNION ALL SELECT 'category_translation', COUNT(*) FROM raw.category_translation;

-- 2. Check whether order_id is unique and non-null.
SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT order_id) AS unique_orders,
    COUNT(*) - COUNT(order_id) AS null_ids
FROM raw.orders;

-- 3. Compare the order join key with the customer identifier across orders.
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT customer_id) AS unique_customer_ids,
    COUNT(DISTINCT customer_unique_id) AS unique_customers
FROM raw.customers;

-- 4. Count orders without a matching customer.
SELECT COUNT(*) AS orphan_orders
FROM raw.orders o
LEFT JOIN raw.customers c
    ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- 5. Compare item rows with the number of distinct orders represented.
SELECT
    COUNT(*) AS total_items,
    COUNT(DISTINCT order_id) AS distinct_orders
FROM raw.order_items;

-- 6. Identify orders without items and group them by status.
-- A left join preserves orders that an inner join would drop.
SELECT
    o.order_status,
    COUNT(*) AS orders_without_items
FROM raw.orders o
LEFT JOIN raw.order_items i
    ON o.order_id = i.order_id
WHERE i.order_id IS NULL
GROUP BY o.order_status;

-- 7. Compare payment rows with distinct non-null order IDs.
SELECT
    COUNT(*) AS total_payments,
    COUNT(DISTINCT order_id) AS distinct_orders
FROM raw.order_payments;

-- 8. Find orders without a matching payment and inspect their status.
SELECT o.order_id, o.order_status
FROM raw.orders o
LEFT JOIN raw.order_payments p ON o.order_id = p.order_id
WHERE p.order_id IS NULL;

-- 9. Check existing payment amounts for nulls, negatives and zeros.
SELECT
    COUNT(*) FILTER (WHERE payment_value IS NULL) AS null_payments,
    COUNT(*) FILTER (WHERE payment_value::numeric < 0) AS negative_payments,
    COUNT(*) FILTER (WHERE payment_value::numeric = 0) AS zero_payments
FROM raw.order_payments;

-- 10. Identify payment methods among zero-value records.
SELECT payment_type, COUNT(*) AS zero_payments
FROM raw.order_payments
WHERE payment_value::numeric = 0
GROUP BY payment_type;

-- 11. Sum all payments before selecting orders with a zero payment.
-- MIN works here because check 9 found no negative amounts.
SELECT order_id, COUNT(*) AS payment_count,
       SUM(payment_value::numeric) AS total_paid
FROM raw.order_payments
GROUP BY order_id
HAVING MIN(payment_value::numeric) = 0;

-- 12. Check statuses for orders whose recorded payments total zero.
SELECT o.order_id, o.order_status, SUM(p.payment_value::numeric) AS total_paid
FROM raw.orders o
JOIN raw.order_payments p ON o.order_id = p.order_id
GROUP BY o.order_id, o.order_status
HAVING SUM(p.payment_value::numeric) = 0;

-- 13. Find repeated payment sequence numbers within the same order.
SELECT order_id, payment_sequential, COUNT(*) AS occurrences
FROM raw.order_payments
GROUP BY order_id, payment_sequential
HAVING COUNT(*) > 1;

-- 14. Check both parts of the payment key for missing values.
SELECT COUNT(*) - COUNT(order_id) AS null_order_ids,
       COUNT(*) - COUNT(payment_sequential) AS null_sequences
FROM raw.order_payments;

-- 15. Check order item key uniqueness and nulls before aggregation.
SELECT COUNT(*) AS total_rows,
       COUNT(DISTINCT (order_id, order_item_id)) AS unique_pairs,
       COUNT(*) - COUNT(order_id) AS null_orders,
       COUNT(*) - COUNT(order_item_id) AS null_items
FROM raw.order_items;

-- 16. Check item prices and shipping costs before summing by order.
SELECT COUNT(*) FILTER (WHERE price IS NULL) AS null_prices,
       COUNT(*) FILTER (WHERE price::numeric < 0) AS negative_prices,
       COUNT(*) FILTER (WHERE freight_value IS NULL) AS null_freight,
       COUNT(*) FILTER (WHERE freight_value::numeric < 0) AS negative_freight
FROM raw.order_items;

-- 17. Check customer delivery date completeness by order status.
SELECT order_status, COUNT(*) AS total_orders,
       COUNT(*) FILTER (WHERE order_delivered_customer_date IS NULL) AS missing_delivery_dates
FROM raw.orders
GROUP BY order_status;

-- 18. Find deliveries before purchase. NULL dates do not match this comparison.
SELECT COUNT(*) AS invalid_delivery_dates
FROM raw.orders
WHERE order_delivered_customer_date::timestamp < order_purchase_timestamp::timestamp;

-- 19. Check purchase timestamp completeness and the historical date range.
SELECT COUNT(*) - COUNT(order_purchase_timestamp) AS missing_dates,
       MIN(order_purchase_timestamp::timestamp) AS first_order,
       MAX(order_purchase_timestamp::timestamp) AS last_order
FROM raw.orders;

-- 20. Measure hours since the latest recorded orders ingestion.
SELECT MAX(ingested_at) AS last_ingestion,
       NOW() AS current_time_db,
       ROUND(EXTRACT(EPOCH FROM (NOW() - MAX(ingested_at))) / 3600, 2) AS freshness_hours
FROM raw.orders;

-- 21. Compare ingestion time ranges across the four core tables.
SELECT 'orders' AS table_name, MIN(ingested_at), MAX(ingested_at) FROM raw.orders
UNION ALL SELECT 'customers', MIN(ingested_at), MAX(ingested_at) FROM raw.customers
UNION ALL SELECT 'order_items', MIN(ingested_at), MAX(ingested_at) FROM raw.order_items
UNION ALL SELECT 'order_payments', MIN(ingested_at), MAX(ingested_at) FROM raw.order_payments;

-- 22. Compare the remaining five tables with the timestamp from check 21.
SELECT 'products' AS table_name, MIN(ingested_at), MAX(ingested_at) FROM raw.products
UNION ALL SELECT 'sellers', MIN(ingested_at), MAX(ingested_at) FROM raw.sellers
UNION ALL SELECT 'geolocation', MIN(ingested_at), MAX(ingested_at) FROM raw.geolocation
UNION ALL SELECT 'order_reviews', MIN(ingested_at), MAX(ingested_at) FROM raw.order_reviews
UNION ALL SELECT 'category_translation', MIN(ingested_at), MAX(ingested_at) FROM raw.category_translation;

-- 23. Compare the raw payment total with Spark's cleaned decimal sum.
SELECT SUM(payment_value::numeric) AS total_payments
FROM raw.order_payments;

-- 24. Compare raw item counts and monetary totals with cleaned Spark data.
SELECT COUNT(*) AS total_rows,
       SUM(price::numeric) AS total_price,
       SUM(freight_value::numeric) AS total_freight
FROM raw.order_items;

-- 25. Reconcile Spark daily revenue totals against raw delivered orders.
SELECT COUNT(DISTINCT o.order_purchase_timestamp::date) AS total_days,
       COUNT(DISTINCT o.order_id) AS delivered_orders,
       SUM(p.payment_value::numeric) AS total_revenue,
       COUNT(*) FILTER (WHERE p.order_id IS NULL) AS missing_payments
FROM raw.orders o
LEFT JOIN raw.order_payments p ON o.order_id = p.order_id
WHERE o.order_status = 'delivered';

-- 26. Verify the three persisted staging row counts against Spark.
SELECT 'fct_orders' AS table_name, COUNT(*) AS total_rows FROM staging.fct_orders
UNION ALL SELECT 'revenue_daily', COUNT(*) FROM staging.revenue_daily
UNION ALL SELECT 'customers', COUNT(*) FROM staging.customers;

-- 27. GX requires zero staged orders without a matching raw customer.
SELECT o.order_id
FROM staging.fct_orders o
LEFT JOIN raw.customers c ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- 28. GX expects zero missing, stale or future ingestion timestamps.
SELECT order_id
FROM staging.fct_orders
WHERE ingested_at IS NULL
   OR ingested_at < NOW() - INTERVAL '24 hours'
   OR ingested_at > NOW();

-- 29. Verify committed business table counts from a separate connection.
SELECT 'fct_orders' AS table_name, COUNT(*) AS total_rows FROM marts.fct_orders
UNION ALL SELECT 'revenue_daily', COUNT(*) FROM marts.revenue_daily
UNION ALL SELECT 'customers', COUNT(*) FROM marts.customers;
