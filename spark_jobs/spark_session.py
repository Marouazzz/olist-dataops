"""Create a reusable SparkSession for the Olist pipeline."""

from pyspark.sql import SparkSession


def create_spark_session():
    """Initialize Spark in local mode."""
    return (
        SparkSession.builder
        .appName("OlistDataOps")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
        .getOrCreate()
    )