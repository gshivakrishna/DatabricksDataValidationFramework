"""Validation utilities for dataset comparison."""

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType


def compare_row_counts(df1: DataFrame, df2: DataFrame):
    """Compare row counts. Returns (count1, count2, is_match)."""
    count1 = df1.count()
    count2 = df2.count()
    return count1, count2, count1 == count2


def validate_schema(df1: DataFrame, df2: DataFrame):
    # Returns (is_valid, message)
    """
    Validate schemas match. Returns (is_valid, message).
    """
    schema1 = df1.schema
    schema2 = df2.schema

    if len(schema1) != len(schema2):
        return False, f"Column count mismatch: {len(schema1)} vs {len(schema2)}"

    for f1, f2 in zip(schema1, schema2):
        if f1.name != f2.name or f1.dataType != f2.dataType:
            return False, f"Schema mismatch: {f1} vs {f2}"

    return True, "Schemas match"


def compare_data_except_all(df1: DataFrame, df2: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Compare data using exceptAll. Returns (only_in_df1, only_in_df2).
    """
    only_in_df1 = df1.exceptAll(df2)
    only_in_df2 = df2.exceptAll(df1)
    return only_in_df1, only_in_df2


def normalize_columns_for_comparison(df: DataFrame) -> DataFrame:
    """Ensure column order for comparison. Returns DataFrame with sorted columns."""
    cols = sorted(df.columns)
    return df.select(cols)
