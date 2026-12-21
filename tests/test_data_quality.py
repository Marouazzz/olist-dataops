"""Test Great Expectations rules using controlled datasets."""

import great_expectations as gx
import pandas as pd
import pytest

from data_quality.expectations.orders import get_order_expectations


@pytest.fixture(scope="module")
def batch_definition():
    """Create an in-memory GX environment for testing."""

    context = gx.get_context(mode="ephemeral")

    datasource = context.data_sources.add_pandas(
        name="test_datasource"
    )

    asset = datasource.add_dataframe_asset(
        name="test_orders"
    )

    return asset.add_batch_definition_whole_dataframe(
        name="test_batch"
    )


def test_unique_orders(batch_definition):
    """Valid order IDs must pass the uniqueness rule."""

    df = pd.DataFrame({
        "order_id": ["O001", "O002", "O003"]
    })

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df}
    )

    expectation = get_order_expectations()[0]
    result = batch.validate(expectation)

    assert result.success


def test_duplicate_orders(batch_definition):
    """Duplicate order IDs must be detected."""

    df = pd.DataFrame({
        "order_id": ["O001", "O001", "O003"]
    })

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df}
    )

    expectation = get_order_expectations()[0]
    result = batch.validate(expectation)

    assert not result.success


def test_negative_payment(batch_definition):
    """Negative payment amounts must be rejected."""

    df = pd.DataFrame({
        "total_payment": [100.00, -50.00, 200.00]
    })

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df}
    )

    expectation = get_order_expectations()[4]
    result = batch.validate(expectation)

    assert not result.success


def test_null_order_id(batch_definition):
    """Missing order IDs must be rejected."""

    df = pd.DataFrame({
        "order_id": ["O001", None, "O003"]
    })

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df}
    )

    expectation = get_order_expectations()[1]
    result = batch.validate(expectation)

    assert not result.success