"""Write transformed Spark DataFrames to PostgreSQL staging."""

import os


def write_staging(df, table):
    """Replace one staging table, leaving raw and marts untouched."""
    if table not in {"fct_orders", "revenue_daily", "customers"}:
        raise ValueError(f"Unknown staging table: {table}")

    url = (
        f"jdbc:postgresql://{os.environ['POSTGRES_HOST']}:"
        f"{os.environ['POSTGRES_PORT']}/{os.environ['POSTGRES_DB']}"
    )

    (
        df.write
        .format("jdbc")
        .option("url", url)
        .option("dbtable", f"staging.{table}")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )
    print(f"Saved staging.{table}")
