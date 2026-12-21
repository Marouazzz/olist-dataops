"""Test Spark data cleaning functions."""

from pyspark.sql.types import DecimalType, IntegerType, TimestampType

from spark_jobs.cleaning import (
    clean_order_items,
    clean_orders,
    clean_payments,
)


def test_clean_orders(spark):
    """Verify timestamp conversion and preservation of missing dates."""

    # Arrange
    raw = spark.read.csv("data/fixtures/orders.csv", header=True)

    # Act
    cleaned = clean_orders(raw)

    # Assert
    assert isinstance(
        cleaned.schema["order_purchase_timestamp"].dataType,
        TimestampType
    )

    assert cleaned.count() == 3

    # Canceled order must preserve its missing delivery date
    canceled = cleaned.filter("order_id = 'O003'").first()
    assert canceled.order_delivered_customer_date is None


def test_clean_payments(spark):
    """Verify payment data types and values."""

    raw = spark.read.csv("data/fixtures/payments.csv", header=True)

    cleaned = clean_payments(raw)

    assert cleaned.schema["payment_value"].dataType == DecimalType(12, 2)

    assert isinstance(
        cleaned.schema["payment_installments"].dataType,
        IntegerType
    )

    assert isinstance(
        cleaned.schema["payment_sequential"].dataType,
        IntegerType
    )

    assert cleaned.count() == 3


def test_clean_order_items(spark):
    """Verify item prices, shipping costs and dates."""

    raw = spark.read.csv("data/fixtures/order_items.csv", header=True)

    cleaned = clean_order_items(raw)

    assert cleaned.schema["price"].dataType == DecimalType(12, 2)
    assert cleaned.schema["freight_value"].dataType == DecimalType(12, 2)

    assert isinstance(
        cleaned.schema["shipping_limit_date"].dataType,
        TimestampType
    )

    assert isinstance(
        cleaned.schema["order_item_id"].dataType,
        IntegerType
    )

    assert cleaned.count() == 3