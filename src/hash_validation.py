"""Hash-based validation for large-scale dataset comparison."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import sha2, concat_ws, col


def add_row_hash(df: DataFrame, columns: list = None) -> DataFrame:
    """
    Add SHA256 hash of concatenated columns for each row.
    Uses concat_ws('||', *columns) and sha2(..., 256).
    """
    cols = columns or df.columns
    concat_expr = concat_ws("||", *[col(c) for c in cols])
    return df.withColumn("_row_hash", sha2(concat_expr, 256))


def get_hash_columns(df: DataFrame) -> list:
    """Return sorted list of data columns (excludes _row_hash)."""
    return sorted([c for c in df.columns if c != "_row_hash"])


def find_mismatched_rows_by_hash(
    df1: DataFrame, df2: DataFrame, key_cols: list = None
):
    """
    Find rows that exist in one dataset but not the other using hash comparison.
    Returns (only_in_df1, only_in_df2). Uses left_anti join for scalability.
    """
    cols = key_cols or get_hash_columns(df1)
    hash_df1 = add_row_hash(df1.select(cols), cols).withColumnRenamed("_row_hash", "_h1")
    hash_df2 = add_row_hash(df2.select(cols), cols).withColumnRenamed("_row_hash", "_h2")

    h2 = hash_df2.select("_h2")
    h1 = hash_df1.select("_h1")
    only_in_1 = hash_df1.join(h2, hash_df1["_h1"] == h2["_h2"], "left_anti").select(cols)
    only_in_2 = hash_df2.join(h1, hash_df2["_h2"] == h1["_h1"], "left_anti").select(cols)

    return only_in_1, only_in_2
