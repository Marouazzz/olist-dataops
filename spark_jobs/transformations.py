"""Build business DataFrames for the Olist pipeline."""

from pyspark.sql import functions as F


def build_fct_orders(orders, customers, payments, items):
    """Combine orders with customers and aggregated payments and items."""

    # Select customer information needed for business analysis
    customers = customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state"
    )

    # Preserve all orders, including those without payments or items
    return (
        orders
        .join(customers, on="customer_id", how="left")
        .join(payments, on="order_id", how="left")
        .join(items, on="order_id", how="left")
    )


def build_revenue_daily(fct_orders):
    """Calculate daily revenue metrics for delivered orders."""

    return (
        fct_orders

        # Keep only delivered orders
        .filter(F.col("order_status") == "delivered")

        # Extract the purchase date without the time
        .withColumn(
            "order_date",
            F.to_date("order_purchase_timestamp")
        )

        # Group orders by purchase date
        .groupBy("order_date")

        # Calculate daily business metrics
        .agg(
            F.count("*").alias("total_orders"),
            F.sum("total_payment").alias("daily_revenue"),
            F.round(F.avg("total_payment"), 2).alias("avg_order_value"),

            # Track delivered orders with missing payment amounts
            (F.count("*") - F.count("total_payment")).alias("missing_payments")
        )
    )


def build_customers(fct_orders):
    """Calculate purchase metrics for each unique customer."""

    return (
        fct_orders

        # Keep delivered orders for customer purchase analysis
        .filter(F.col("order_status") == "delivered")

        # Group orders belonging to the same customer
        .groupBy("customer_unique_id")

        # Calculate customer-level business metrics
        .agg(
            F.count("*").alias("total_orders"),
            F.sum("total_payment").alias("total_spent"),
            F.round(F.avg("total_payment"), 2).alias("avg_order_value"),
            F.min("order_purchase_timestamp").alias("first_purchase"),
            F.max("order_purchase_timestamp").alias("last_purchase")
        )
    )