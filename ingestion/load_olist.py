"""Load the 9 Olist CSV files into the PostgreSQL raw schema."""

import csv
import os
from pathlib import Path

import psycopg
from psycopg import sql

DATA_DIR = Path("data/raw")

TABLES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

def read_header(path):
    """Return the column names from a CSV file."""
    with path.open(encoding="utf-8-sig", newline="") as file:
        return next(csv.reader(file))

def load_table(cur, table, path):
    """Replace the content of a raw table and return its row count."""
     # Read column names from the CSV header
    columns = read_header(path)
     # Safely construct the schema and table name
    target = sql.Identifier("raw", table)
    # Build the list of column names for the COPY command
    names = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    # Define all raw columns as text to preserve original values
    definitions = sql.SQL(", ").join(
        sql.SQL("{} text").format(sql.Identifier(c)) for c in columns
    )
    # Create the table if missing and add a timestamp for data freshness
    cur.execute(
        sql.SQL(
            "CREATE TABLE IF NOT EXISTS {} "
            "({}, ingested_at timestamptz NOT NULL DEFAULT now())"
        ).format(target, definitions)
    )
    # Remove existing rows to prevent duplicates on repeated runs
    cur.execute(sql.SQL("TRUNCATE TABLE {}").format(target)) 

    # Prepare the PostgreSQL COPY command and skip the CSV header
    copy_query = sql.SQL(
        "COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)"
    ).format(target, names)

    # Stream the CSV in 64 KB chunks to limit memory usage
    with path.open("rb") as file, cur.copy(copy_query) as copy:
        while chunk := file.read(65536):
            copy.write(chunk)

    # Count and return the number of loaded rows        
    cur.execute(sql.SQL("SELECT count(*) FROM {}").format(target))
    return cur.fetchone()[0]

def main():
    # Connect to PostgreSQL using environment variables
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    ) as conn, conn.cursor() as cur:

        # Load all nine CSV files within a single transaction
        for table, filename in TABLES.items():
            rows = load_table(cur, table, DATA_DIR / filename)
            print(f"raw.{table}: {rows} rows")

    # Confirm that the transaction was committed successfully
    print("Ingestion complete")


# Run ingestion only when this script is executed directly
if __name__ == "__main__":
    main()
    