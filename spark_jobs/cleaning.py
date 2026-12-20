"""Clean and convert raw Olist data using PySpark."""

from pyspark.sql import functions as F


def clean_orders(df):
    """Convert order date columns to timestamps."""

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for column in date_columns:
        df = df.withColumn(column, F.to_timestamp(F.col(column)))

    return df


def clean_payments(df):
    """Convert payment amounts and numeric fields."""

    return (
        df.withColumn(
            "payment_value",
            F.col("payment_value").cast("decimal(12,2)")
        )
        .withColumn(
            "payment_sequential",
            F.col("payment_sequential").cast("integer")
        )
        .withColumn(
            "payment_installments",
            F.col("payment_installments").cast("integer")
        )
    )

def clean_order_items(df):
    """Convert order item quantities, dates and monetary values."""

    return (
        df.withColumn(
            "order_item_id",
            F.col("order_item_id").cast("integer")
        )
        .withColumn(
            "shipping_limit_date",
            F.to_timestamp(F.col("shipping_limit_date"))
        )
        .withColumn(
            "price",
            F.col("price").cast("decimal(12,2)")
        )
        .withColumn(
            "freight_value",
            F.col("freight_value").cast("decimal(12,2)")
        )
    )