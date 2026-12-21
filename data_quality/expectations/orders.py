"""Define data quality expectations for the orders fact table."""

import great_expectations as gx


def get_order_expectations():
    """Return quality rules for staging.fct_orders."""

    return [
        # Every order must have a unique identifier
        gx.expectations.ExpectColumnValuesToBeUnique(
            column="order_id"
        ),

        # Order identifiers must never be null
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="order_id"
        ),

        # Every order must reference a customer
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="customer_id"
        ),

        # Purchase timestamps must be available
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="order_purchase_timestamp"
        ),

        # Recorded payment amounts must be non-negative
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="total_payment",
            min_value=0
        ),

        # Detect unexpected changes in data volume
        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=90000,
            max_value=110000
        ),
    ]