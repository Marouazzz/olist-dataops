"""Read PostgreSQL tables into Spark DataFrames."""

import os


def read_table(spark, table):
    """Load a PostgreSQL table as a Spark DataFrame."""

    # Build the JDBC connection URL
    url = (
        f"jdbc:postgresql://{os.environ['POSTGRES_HOST']}:"
        f"{os.environ['POSTGRES_PORT']}/{os.environ['POSTGRES_DB']}"
    )

    # Read the table using the PostgreSQL JDBC driver
    return (
        spark.read
        .format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .load()
    )