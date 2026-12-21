"""Test CSV header reading and ingestion idempotency."""

import os
from pathlib import Path
from uuid import uuid4

import psycopg

from ingestion.load_olist import load_table, read_header


def test_read_header():
    """Verify that CSV column names are correctly extracted."""

    path = Path("data/fixtures/payments.csv")

    columns = read_header(path)

    assert columns == [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ]


def test_read_header_with_bom(tmp_path):
    """Verify that UTF-8 BOM is correctly handled."""

    path = tmp_path / "sample.csv"

    path.write_text(
        "order_id,customer_id\nO001,C001\n",
        encoding="utf-8-sig",
    )

    assert read_header(path) == ["order_id", "customer_id"]


def test_ingestion_idempotency():
    """Verify that repeated ingestion does not duplicate rows."""

    path = Path("data/fixtures/payments.csv")

    # Generate a separate table name for testing
    table = f"test_payments_{uuid4().hex}"

    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    ) as conn:
        try:
            with conn.cursor() as cur:
                first_count = load_table(cur, table, path)
                second_count = load_table(cur, table, path)

                assert first_count == 3
                assert second_count == 3

        finally:
            # Remove all database changes made by this test
            conn.rollback()