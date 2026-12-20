"""Aggregate payments and order items at the order level."""

from pyspark.sql import functions as F


def aggregate_payments(df):
    """Calculate total payment and payment count per order."""

    return df.groupBy("order_id").agg(
        F.sum("payment_value").alias("total_payment"),
        F.count("*").alias("payment_count")
    )

def aggregate_order_items(df):
    """Calculate product totals, shipping costs and item count per order."""

    return df.groupBy("order_id").agg(
        F.sum("price").alias("total_price"),
        F.sum("freight_value").alias("total_freight"),
        F.count("*").alias("item_count")
    )