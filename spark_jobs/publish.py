"""Validate and atomically publish staging tables into marts."""

import os

import psycopg
from psycopg import sql

from data_quality.validate import main as validate_data


TABLES = [
    "fct_orders",
    "revenue_daily",
    "customers",
]


def main():
    # Connect to PostgreSQL
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    ) as conn, conn.cursor() as cur:

        # Prevent staging data from changing during publication
        for table in TABLES:
            source = sql.Identifier("staging", table)

            cur.execute(
                sql.SQL("LOCK TABLE {} IN SHARE MODE").format(source)
            )

        # Stop publication if the quality gate fails
        validate_data()

        # Publish all three tables within one transaction
        for table in TABLES:
            source = sql.Identifier("staging", table)
            target = sql.Identifier("marts", table)

            # Create the destination table if missing
            cur.execute(
                sql.SQL(
                    "CREATE TABLE IF NOT EXISTS {} (LIKE {})"
                ).format(target, source)
            )

            # Remove previous business data
            cur.execute(
                sql.SQL("DELETE FROM {}").format(target)
            )

            # Copy validated staging data into marts
            cur.execute(
                sql.SQL(
                    "INSERT INTO {} SELECT * FROM {}"
                ).format(target, source)
            )

            print(f"Prepared marts.{table}: {cur.rowcount} rows")

    # Reached only after a successful commit
    print("Publication committed successfully")


if __name__ == "__main__":
    main()