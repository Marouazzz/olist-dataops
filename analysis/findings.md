# Olist raw data exploration

Results from Hajar's ingestion logs and psql output. Numbers refer to
[exploration.sql](exploration.sql). Update each section as checks are completed.

## Verified findings

The schema check returned `raw`, `staging`, `marts` and `public`. PostgreSQL 16.16
listed all nine raw tables. The displayed order date columns were text.
`ingested_at` was a non-null timestamp with time zone defaulting to `now()`.

**Planned checks.** Parse order dates in PySpark and flag nonempty values that
fail conversion. Measure load freshness using `ingested_at` because the orders
are historical. See check 20 for the orders snapshot.

### 1. Ingestion

Both consecutive runs completed with identical row counts. This checks for
row accumulation. It does not prove that every value was identical.

| Raw table | Rows per run |
|---|---:|
| customers | 99,441 |
| geolocation | 1,000,163 |
| order_items | 112,650 |
| order_payments | 103,886 |
| order_reviews | 99,224 |
| orders | 99,441 |
| products | 32,951 |
| sellers | 3,095 |
| category_translation | 71 |

### 2–5. Keys and relationships

| Check | Observed result | Implication for PySpark and quality checks |
|---|---|---|
| 2. Orders | 99,441 rows, 99,441 distinct order IDs, 0 null IDs | Keep one row per order in `fct_orders`. Test uniqueness and non-null IDs after joins. |
| 3. Customers | 99,441 rows, 99,441 distinct `customer_id`, 96,096 distinct non-null `customer_unique_id` | Join on `customer_id`. Check nulls and reuse of `customer_unique_id` before grouping customers across orders. |
| 4. Orders to customers | 0 unmatched orders | Each order matched exactly one customer row. Require a matching customer for every order. |
| 5. Items | 112,650 rows, 98,666 distinct non-null order IDs | Aggregate items by order before joining. Check item keys and nulls before classifying repeated IDs as duplicates. |

### 6. Orders without items — 775 confirmed

| Order status | Orders without items |
|---|---:|
| canceled | 164 |
| created | 5 |
| invoiced | 2 |
| shipped | 1 |
| unavailable | 603 |
| **Total** | **775** |

The left join found 775 orders without items. That leaves 98,666 orders with
items, matching the distinct order ID count in check 5. An inner join would
drop 775 orders, including one marked `shipped`.

**PySpark plan.** Aggregate items by order, then left join to orders. Keep a
missing-items flag and report counts by status before setting failure rules.

### 7. Payment coverage

103,886 payment rows contain 99,440 distinct non-null order IDs.
Check 14 confirms 4,446 additional payment rows beyond the first per order.

### 8. One delivered order without a payment record

Only order `bfbd0f9bdef84302105ad712db648a6c` had no matching payment row.
Its status is `delivered`. Whether the customer paid is unknown.

**Proposed rule.** Left join aggregated payments to orders. Preserve the missing
amount as null and flag delivered orders without payment records for review.

### 9. Payment amounts

Of 103,886 payment rows, 0 had null amounts, 0 had negative amounts and 9
had zero amounts. Zero passes the planned GX rule `payment_value >= 0`.
Keep these rows in PySpark. Check 8 covers absent rows separately.

### 10. Zero-value payments by method

Six zero-value rows were labeled `voucher` and three were labeled `not_defined`.

### 11. Order totals for the nine zero-value payments

Eight orders had at least one zero payment. Five had positive totals
(457.99, 74.16, 71.14, 171.57 and 122.04). Three had a single payment of 0.00.
One order had 29 payment rows totaling 457.99, confirming multiple payments per order.

**PySpark plan.** Sum all payments by order before joining to aggregated items.
Reconcile totals after the join. Distinguish zero totals from missing payments.

### 12. All three zero-total orders were canceled

Each had a recorded payment of 0.00. The inner join excludes orders without
payment records, including the delivered order in check 8.

**Proposed rule.** Allow zero totals for canceled orders. Flag delivered orders
with zero totals or missing payments separately for review.

### 13. Payment key uniqueness

No repeated `(order_id, payment_sequential)` pairs were found across 103,886
payment rows.
Keep distinct payments for each order when summing amounts in PySpark.

### 14. Payment key completeness

Both `order_id` and `payment_sequential` had zero nulls. Together with check 13,
this makes the pair a candidate key in this snapshot. Test both columns for
nulls and the pair for uniqueness before aggregation.

### 15. Order item key

All 112,650 rows had distinct `(order_id, order_item_id)` pairs. Neither column
contained nulls. Keep every item when grouping by order in PySpark. Validate
pair uniqueness and both non-null columns before aggregation on future loads.

### 16. Prices and freight

Across 112,650 items, both price and freight had 0 nulls and 0 negative values.
Zero values were allowed and not counted separately. In PySpark, cast both
fields to decimal, validate non-null and non-negative amounts, then sum each
separately by order.

### 17. Customer delivery dates by status

| Status | Orders | Missing delivery date |
|---|---:|---:|
| delivered | 96,478 | 8 |
| canceled | 625 | 619 |
| shipped | 1,107 | 1,107 |
| unavailable | 609 | 609 |
| invoiced | 314 | 314 |
| processing | 301 | 301 |
| created | 5 | 5 |
| approved | 2 | 2 |

Eight delivered orders lacked a date and six canceled orders had one.
Flag both cases for review. In PySpark, retain the orders but calculate
delivery duration only for delivered orders with valid purchase and delivery
timestamps. Never substitute the estimated delivery date for a missing actual date.

### 18. Delivery chronology

Zero recorded deliveries preceded purchase where both timestamps were present.
In PySpark, check that delivery is at or after purchase before calculating
duration. Check missing timestamps separately because SQL comparisons skip nulls.

### 19. Purchase dates

All 99,441 orders had a purchase timestamp. Purchases ranged from
2016-09-04 21:15:19 to 2018-10-17 17:30:18. Use the purchase day to group
orders for `revenue_daily` and `ingested_at` to measure time since loading.

### 20. Orders ingestion freshness

On 2026-12-20 at 14:30:08 UTC, the latest `raw.orders.ingested_at` was
12:38:20 UTC that day. The measured age was **1.86 hours**. This is a sample
for `data_freshness_hours`. No pass/fail threshold has been agreed.

### 21. Ingestion timestamps across four core tables

Both MIN and MAX were `2026-12-20 12:38:20.391208+00` in `orders`, `customers`,
`order_items` and `order_payments`. This matches the expected transaction start
time. Rollback on failure remains untested.

### 22. Ingestion timestamps across all nine tables

The minimum and maximum in `products`, `sellers`, `geolocation`, `order_reviews`
and `category_translation` also matched `2026-12-20 12:38:20.391208+00`.
All nine raw tables share one recorded ingestion time.

## Verified Spark JDBC read

PySpark 3.5.10 read `raw.orders` through PostgreSQL JDBC 42.7.4. The DataFrame
count matched SQL check 2 at 99,441 rows. Spark reported all eight CSV columns
as strings and `ingested_at` as a timestamp. Parse the five order date fields
before calculating durations. Spark's nullable flag allows nulls in the schema
and does not measure how many values are missing.

## Verified Spark timestamp conversion

All five fields changed from string to timestamp. Non-null counts matched
before and after `clean_orders()` across 99,441 orders.

| Field | Before | After |
|---|---:|---:|
| order_purchase_timestamp | 99,441 | 99,441 |
| order_approved_at | 99,281 | 99,281 |
| order_delivered_carrier_date | 97,658 | 97,658 |
| order_delivered_customer_date | 96,476 | 96,476 |
| order_estimated_delivery_date | 99,441 | 99,441 |

Check 17 explains the 96,476 delivery dates. Of 96,478 delivered orders,
8 lacked dates, while 6 canceled orders had dates. This check detects new
nulls but does not verify exact timestamp values.

## Spark payment conversion

`clean_payments()` returned 103,886 rows, matching the raw count.
`payment_sequential` and `payment_installments` became integers.
`payment_value` became decimal(12,2) and summed to **16,008,872.12**.
PostgreSQL check 23 returned **16,008,872.12**, an exact match (difference
0.00). Each of the three converted columns had 103,886 non-null values
before and after cleaning. No new nulls were introduced.

## Spark order item conversion

`clean_order_items()` returned 112,650 rows, matching the raw count.
Spark reported an integer item sequence, a timestamp shipping deadline
and decimal(12,2) amounts. Product prices totaled **13,591,643.70** and
freight totaled **2,251,909.54**. PostgreSQL check 24 matched the row count
and both totals exactly. Each of `order_item_id`, `shipping_limit_date`,
`price` and `freight_value` had 112,650 non-null values before and after
conversion. No new nulls were introduced.

## Verified Spark payment aggregation

`aggregate_payments()` returned 99,440 rows with 99,440 distinct order IDs.
Payment counts summed to 103,886 and amounts summed to 16,008,872.12,
matching the raw data. Left join these results to orders to retain the
delivered order without a payment record from check 8.

## Verified Spark order item aggregation

Spark grouped 112,650 items into 98,666 rows with 98,666 distinct order IDs.
Product prices totaled 13,591,643.70 and freight totaled 2,251,909.54.
Both sums and the item count matched check 24. A left join from orders
should retain the 775 orders without items identified in check 6.

## Verified Spark joins

After the three left joins, the in-memory `fct_orders` DataFrame contained
99,441 rows and 99,441 distinct order IDs. Payments (16,008,872.12), product
prices (13,591,643.70) and freight (2,251,909.54) matched the pre-join totals.
This run did not write to staging. Check missing payments separately from
zero totals and flag inconsistent delivery dates.

## Spark daily revenue

Spark grouped 96,478 delivered orders into 612 purchase dates. Recorded
payments totaled 15,422,461.77. PostgreSQL check 25 matched all three totals
and the one missing payment. Individual daily amounts and averages were
not compared day by day.
The only delivered order purchased on 2016-09-15 had no payment record.
Daily revenue and average payment were both null that day. Keep the date
and flag the missing payment rather than reporting zero revenue.

## Spark customer totals

The customer DataFrame had 93,358 rows and 93,358 distinct non-null
`customer_unique_id` values. Its 96,478 delivered orders and 15,422,461.77
in recorded payments matched daily revenue totals. The missing payment
remains unknown. These checks ran in Spark before writing to staging.

## First staging write

On 2026-12-21, the Spark runner reported successful writes to
`staging.fct_orders`, `staging.revenue_daily` and `staging.customers`.
PostgreSQL check 26 confirmed all three Spark row counts after writing:
99,441 orders, 612 daily revenue rows and 93,358 customers.

## First GX run on staging orders

All six checks passed on `staging.fct_orders`: unique order IDs, non-null
order IDs, customer IDs and purchase timestamps, non-negative recorded payments,
and 90,000–110,000 rows. This run did not check customer references or freshness.
The payment range check passed despite the missing payment in check 8.

## GX referential integrity

The second run passed all seven checks. No staged order referenced a
customer ID missing from raw.customers. Freshness was not tested in this run.

## GX freshness

All eight checks passed on the third run. At validation time, every staged
order had an ingestion timestamp within the previous 24 hours. This run
did not test failure handling or publish data to marts.

## Controlled GX failure

Raising the minimum from 90,000 to 100,000 for 99,441 staged orders caused
only the volume check to fail. GX reported 7/8 passed (87.50%) and the gate
failed. The test changed the rule, left the data intact and did not exercise
publication or rollback.

## First successful publication

The publisher reported a successful commit after all eight order checks passed.
It inserted 99,441 rows into `marts.fct_orders`, 612 into `marts.revenue_daily`
and 93,358 into `marts.customers`. Check 29 confirmed all three counts from
a separate PostgreSQL connection after commit.

## Rejected publication

An in-memory test required exactly one order. The eight normal checks passed,
the extra check failed, and the publisher stopped before writing to marts.
The numeric exit code was not captured in the log. Rollback after a write
failure remains untested.

## Hypotheses and next checks

1. Canceled and unavailable orders account for 767 cases. Their status may explain the missing items. Investigate the shipped order before classifying it as a data error.
2. Test rollback on disposable data by failing a load and checking that the previous rows remain intact.
