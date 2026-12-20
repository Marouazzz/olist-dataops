"""Build business DataFrames for the Olist pipeline."""


def build_fct_orders(orders, customers, payments, items):
    """Combine orders with customers and aggregated payments and items."""

    # Select customer information needed for analysis
    customers = customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state"
    )

    # Preserve all orders using left joins
    return (
        orders
        .join(customers, on="customer_id", how="left")
        .join(payments, on="order_id", how="left")
        .join(items, on="order_id", how="left")
    )