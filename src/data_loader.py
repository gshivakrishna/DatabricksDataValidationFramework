"""Data loading utilities for CSV and JSON sources."""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


def get_spark_session() -> SparkSession:
    """Get or create Spark session."""
    return SparkSession.builder.getOrCreate()


def get_data_path(base_path: str = None) -> str:
    """Resolve data path from env or default."""
    import os
    return os.environ.get("DATA_PATH", base_path or "data")


def load_csv(spark: SparkSession, path: str, base_path: str = None) -> "DataFrame":
    """Load CSV file into DataFrame with header and inferred schema."""
    full_path = path if path.startswith("/") else f"{get_data_path(base_path)}/{path}"
    return spark.read.option("header", True).option("inferSchema", True).csv(full_path)


def load_json(spark: SparkSession, path: str, base_path: str = None) -> "DataFrame":
    """Load JSON file into DataFrame."""
    full_path = path if path.startswith("/") else f"{get_data_path(base_path)}/{path}"
    return spark.read.json(full_path)


def get_expected_schema() -> StructType:
    """Return expected schema for validation (id, name, salary)."""
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("salary", IntegerType(), True),
    ])


def register_views(spark: SparkSession, csv_df: "DataFrame", json_df: "DataFrame") -> None:
    """Register DataFrames as temporary views for Spark SQL."""
    csv_df.createOrReplaceTempView("csv_table")
    json_df.createOrReplaceTempView("json_table")
