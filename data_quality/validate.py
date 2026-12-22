"""Validate staging orders using Great Expectations."""
import json
import os

import great_expectations as gx
from sqlalchemy import URL

from data_quality.expectations.orders import get_order_expectations


def main():
    # Initialize Great Expectations in memory
    context = gx.get_context(mode="ephemeral")

    # Build PostgreSQL connection URL
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        database=os.environ["POSTGRES_DB"],
    )

    # Connect GX to PostgreSQL
    datasource = context.data_sources.add_postgres(
        name="olist_postgres",
        connection_string=url.render_as_string(hide_password=False),
    )

    # Select staging orders
    asset = datasource.add_table_asset(
        name="staging_orders",
        table_name="fct_orders",
        schema_name="staging",
    )

    batch = asset.add_batch_definition_whole_table(
        name="all_orders"
    ).get_batch()

    # Load and execute basic expectations
    expectations = get_order_expectations()
    failed = 0

    for expectation in expectations:
        result = batch.validate(expectation)

        name = expectation.__class__.__name__
        column = getattr(expectation, "column", "table")

        if result.success:
            print(f"PASS: {name} - {column}")
        else:
            print(f"FAIL: {name} - {column}")
            failed += 1

    # Check 7: Referential integrity
    orphan_asset = datasource.add_query_asset(
        name="orphan_orders",
        query="""
            SELECT o.order_id
            FROM staging.fct_orders o
            LEFT JOIN raw.customers c
                ON o.customer_id = c.customer_id
            WHERE c.customer_id IS NULL
        """.strip(),
    )

    orphan_batch = orphan_asset.add_batch_definition_whole_table(
        name="all_orphans"
    ).get_batch()

    integrity_result = orphan_batch.validate(
        gx.expectations.ExpectTableRowCountToEqual(value=0)
    )

    if integrity_result.success:
        print("PASS: Referential integrity")
    else:
        print("FAIL: Referential integrity")
        failed += 1

    # Check 8: Data freshness
    freshness_asset = datasource.add_query_asset(
        name="stale_orders",
        query="""
            SELECT order_id
            FROM staging.fct_orders
            WHERE ingested_at IS NULL
               OR ingested_at < NOW() - INTERVAL '24 hours'
               OR ingested_at > NOW()
        """.strip(),
    )

    freshness_batch = freshness_asset.add_batch_definition_whole_table(
        name="all_stale_orders"
    ).get_batch()

    freshness_result = freshness_batch.validate(
        gx.expectations.ExpectTableRowCountToEqual(value=0)
    )

    if freshness_result.success:
        print("PASS: Data freshness")
    else:
        print("FAIL: Data freshness")
        failed += 1

    # Calculate quality metrics
    total = len(expectations) + 2
    success_rate = ((total - failed) / total) * 100

    # Display validation report
    print("\n========== DATA QUALITY REPORT ==========")
    print(f"Total expectations: {total}")
    print(f"Passed expectations: {total - failed}")
    print(f"Failed expectations: {failed}")
    print(f"Success rate: {success_rate:.2f}%")
    print("=========================================")

        # Save quality results for the monitoring task
    report_path = os.getenv("DQ_REPORT_PATH")

    if report_path:
        report = {
            "success_rate": success_rate,
            "failed_expectations": failed,
            "total_expectations": total,
        }

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)
    
    # Block publication if any expectation fails
    if failed > 0:
        print("QUALITY GATE FAILED")
        raise SystemExit(1)

    print("QUALITY GATE PASSED")


if __name__ == "__main__":
    main()