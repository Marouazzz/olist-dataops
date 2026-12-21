"""Test Spark aggregation functions."""

from decimal import Decimal

from chispa import assert_df_equality

from spark_jobs.aggregations import aggregate_order_items, aggregate_payments
from spark_jobs.cleaning import clean_order_items, clean_payments


def test_aggregate_payments(spark):
    """Verify payment totals and payment counts per order."""

    # Arrange: load test data
    raw = spark.read.csv(
        "data/fixtures/payments.csv",
        header=True
    )

    # Act: execute our existing functions
    cleaned = clean_payments(raw)
    actual = aggregate_payments(cleaned)

    # Define the expected result
    expected = spark.createDataFrame(
        [
            ("O001", Decimal("150.00"), 2),
            ("O002", Decimal("200.00"), 1),
        ],
        schema="order_id string, total_payment decimal(22,2), payment_count long"
    )

    # Assert: compare actual and expected DataFrames
    assert_df_equality(
        actual,
        expected,
        ignore_row_order=True,
        ignore_nullable=True
    )

def test_aggregate_order_items(spark):
    """Verify product prices, shipping costs and item counts."""

    # Arrange: load test data
    raw = spark.read.csv(
        "data/fixtures/order_items.csv",
        header=True
    )

    # Act: clean and aggregate items
    cleaned = clean_order_items(raw)
    actual = aggregate_order_items(cleaned)

    # Define the expected result
    expected = spark.createDataFrame(
        [
            ("O001", Decimal("130.00"), Decimal("20.00"), 2),
            ("O002", Decimal("180.00"), Decimal("20.00"), 1),
        ],
        schema=(
            "order_id string, total_price decimal(22,2), "
            "total_freight decimal(22,2), item_count long"
        )
    )

    # Assert: compare both DataFrames
    assert_df_equality(
        actual,
        expected,
        ignore_row_order=True,
        ignore_nullable=True
    )
