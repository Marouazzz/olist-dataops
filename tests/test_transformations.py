"""Test business transformations and joins."""

from decimal import Decimal

import pytest

from spark_jobs.aggregations import (
    aggregate_order_items,
    aggregate_payments,
)
from spark_jobs.cleaning import (
    clean_order_items,
    clean_orders,
    clean_payments,
)
from spark_jobs.transformations import (
    build_customers,
    build_fct_orders,
    build_revenue_daily,
)


@pytest.fixture(scope="module")
def facts(spark):
    """Build a shared fact DataFrame using test fixtures."""

    orders = clean_orders(
        spark.read.csv("data/fixtures/orders.csv", header=True)
    )

    payments = aggregate_payments(
        clean_payments(
            spark.read.csv("data/fixtures/payments.csv", header=True)
        )
    )

    items = aggregate_order_items(
        clean_order_items(
            spark.read.csv("data/fixtures/order_items.csv", header=True)
        )
    )

    # Create sample customers
    customers = spark.createDataFrame(
        [
            ("C001", "U001", "City A", "SP"),
            ("C002", "U002", "City B", "RJ"),
            ("C003", "U003", "City C", "MG"),
        ],
        [
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
        ],
    )

    result = build_fct_orders(
        orders, customers, payments, items
    ).cache()

    yield result

    result.unpersist()


def test_build_fct_orders(facts):
    """Verify that joins preserve orders without duplicates."""

    assert facts.count() == 3
    assert facts.select("order_id").distinct().count() == 3

    # Verify aggregated values
    order = facts.filter("order_id = 'O001'").first()

    assert order.total_payment == Decimal("150.00")
    assert order.total_price == Decimal("130.00")
    assert order.item_count == 2

    # Preserve canceled orders without payments or items
    canceled = facts.filter("order_id = 'O003'").first()

    assert canceled.total_payment is None
    assert canceled.item_count is None


def test_build_revenue_daily(facts):
    """Verify that only delivered orders generate revenue."""

    revenue = build_revenue_daily(facts)

    assert revenue.count() == 2

    total = revenue.groupBy().sum("daily_revenue").first()[0]

    assert total == Decimal("350.00")


def test_build_customers(facts):
    """Verify customer metrics for delivered orders."""

    customers = build_customers(facts)

    assert customers.count() == 2

    customer = customers.filter(
        "customer_unique_id = 'U001'"
    ).first()

    assert customer.total_orders == 1
    assert customer.total_spent == Decimal("150.00")