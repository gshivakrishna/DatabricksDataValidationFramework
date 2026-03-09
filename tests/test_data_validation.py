"""Pytest data validation tests for Spark logic."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql import Row

# Add src to path
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.validation_utils import compare_row_counts, validate_schema, compare_data_except_all, normalize_columns_for_comparison
from src.hash_validation import add_row_hash, get_hash_columns, find_mismatched_rows_by_hash


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.master("local[2]").appName("test").getOrCreate()


@pytest.fixture
def schema():
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("salary", IntegerType(), True),
    ])


@pytest.fixture
def sample_df(spark, schema):
    data = [
        Row(id=1, name="Alice", salary=75000),
        Row(id=2, name="Bob", salary=82000),
        Row(id=3, name="Charlie", salary=68000),
    ]
    return spark.createDataFrame(data, schema)


def test_row_count_validation(spark, sample_df, schema):
    """Test 1 – Row count validation."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=2, name="Bob", salary=82000),
        Row(id=3, name="Charlie", salary=68000),
    ], schema)
    count1, count2, match = compare_row_counts(sample_df, df2)
    assert count1 == 3 and count2 == 3 and match


def test_row_count_mismatch(spark, sample_df, schema):
    """Test 1b – Row count validation (mismatch)."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
    ], schema)
    count1, count2, match = compare_row_counts(sample_df, df2)
    assert count1 == 3 and count2 == 1 and not match


def test_schema_validation(spark, sample_df, schema):
    """Test 2 – Schema validation."""
    df2 = spark.createDataFrame([
        Row(id=1, name="A", salary=100),
    ], schema)
    valid, msg = validate_schema(sample_df, df2)
    assert valid
    assert "match" in msg.lower() or "Schemas match" in msg


def test_schema_mismatch(spark, sample_df):
    """Test 2b – Schema validation (mismatch)."""
    from pyspark.sql.types import DoubleType
    schema2 = StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("salary", DoubleType(), True),  # different type
    ])
    df2 = spark.createDataFrame([Row(id=1, name="A", salary=100.0)], schema2)
    valid, msg = validate_schema(sample_df, df2)
    assert not valid


def test_data_comparison(spark, sample_df, schema):
    """Test 3 – Data comparison using exceptAll."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=2, name="Bob", salary=82000),
        Row(id=3, name="Charlie", salary=68000),
    ], schema)
    csv_norm = normalize_columns_for_comparison(sample_df)
    json_norm = normalize_columns_for_comparison(df2)
    only_in_csv, only_in_json = compare_data_except_all(csv_norm, json_norm)
    assert only_in_csv.count() == 0 and only_in_json.count() == 0


def test_data_comparison_mismatch(spark, sample_df, schema):
    """Test 3b – Data comparison (mismatch)."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=99, name="Extra", salary=50000),
    ], schema)
    csv_norm = normalize_columns_for_comparison(sample_df)
    json_norm = normalize_columns_for_comparison(df2)
    only_in_csv, only_in_json = compare_data_except_all(csv_norm, json_norm)
    assert only_in_csv.count() == 2  # Bob, Charlie
    assert only_in_json.count() == 1  # Extra


def test_hash_validation(spark, sample_df, schema):
    """Test 4 – Hash validation."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=2, name="Bob", salary=82000),
        Row(id=3, name="Charlie", salary=68000),
    ], schema)
    cols = ["id", "name", "salary"]
    only_in_1, only_in_2 = find_mismatched_rows_by_hash(sample_df, df2, cols)
    assert only_in_1.count() == 0 and only_in_2.count() == 0


def test_hash_validation_mismatch(spark, sample_df, schema):
    """Test 4b – Hash validation (mismatch)."""
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=99, name="Mismatch", salary=50000),
    ], schema)
    cols = ["id", "name", "salary"]
    only_in_1, only_in_2 = find_mismatched_rows_by_hash(sample_df, df2, cols)
    assert only_in_1.count() == 2
    assert only_in_2.count() == 1


def test_spark_sql_validation(spark, sample_df, schema):
    """Test 5 – Spark SQL validation (EXCEPT)."""
    sample_df.createOrReplaceTempView("csv_table")
    df2 = spark.createDataFrame([
        Row(id=1, name="Alice", salary=75000),
        Row(id=2, name="Bob", salary=82000),
        Row(id=3, name="Charlie", salary=68000),
    ], schema)
    df2.createOrReplaceTempView("json_table")

    diff = spark.sql("""
        SELECT * FROM csv_table
        EXCEPT
        SELECT * FROM json_table
    """)
    assert diff.count() == 0
