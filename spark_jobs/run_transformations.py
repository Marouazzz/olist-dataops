"""Build the three Olist business tables and save them for validation."""

from spark_jobs.aggregations import aggregate_order_items, aggregate_payments
from spark_jobs.cleaning import clean_order_items, clean_orders, clean_payments
from spark_jobs.read_postgres import read_table
from spark_jobs.spark_session import create_spark_session
from spark_jobs.transformations import (
    build_customers,
    build_fct_orders,
    build_revenue_daily,
)
from spark_jobs.write_postgres import write_staging


def main():
    spark = create_spark_session()
    try:
        orders = clean_orders(read_table(spark, "raw.orders"))
        customers = read_table(spark, "raw.customers")
        payments = clean_payments(read_table(spark, "raw.order_payments"))
        items = clean_order_items(read_table(spark, "raw.order_items"))

        # Group each source before joining so multiple items cannot multiply payments.
        payments_by_order = aggregate_payments(payments)
        items_by_order = aggregate_order_items(items)

        # All three outputs reuse the same order-level data.
        facts = build_fct_orders(
            orders, customers, payments_by_order, items_by_order
        ).cache()
        revenue = build_revenue_daily(facts)
        customer_metrics = build_customers(facts)

        write_staging(facts, "fct_orders")
        write_staging(revenue, "revenue_daily")
        write_staging(customer_metrics, "customers")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
