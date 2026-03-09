# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Validation Framework
# MAGIC Core validations: row count, schema, and data comparison using exceptAll.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException
import os
import sys
import os
try:
    _repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
except NameError:
    _repo_root = os.getcwd()
sys.path.insert(0, _repo_root)
from src.validation_utils import compare_row_counts, validate_schema, compare_data_except_all, normalize_columns_for_comparison

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data from Views

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
csv_df = spark.table("csv_table")
json_df = spark.table("json_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Row Count Comparison

# COMMAND ----------

count1, count2, match = compare_row_counts(csv_df, json_df)
row_count_result = {"csv_count": count1, "json_count": count2, "match": match}
print(f"CSV rows: {count1}, JSON rows: {count2}, Match: {match}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Schema Validation

# COMMAND ----------

schema_valid, schema_msg = validate_schema(csv_df, json_df)
schema_result = {"valid": schema_valid, "message": schema_msg}
print(f"Schema validation: {schema_msg}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data Comparison (exceptAll)

# COMMAND ----------

# Normalize column order for comparison
csv_norm = normalize_columns_for_comparison(csv_df)
json_norm = normalize_columns_for_comparison(json_df)

only_in_csv, only_in_json = compare_data_except_all(csv_norm, json_norm)
mismatch_csv_count = only_in_csv.count()
mismatch_json_count = only_in_json.count()

print(f"Rows only in CSV: {mismatch_csv_count}")
print(f"Rows only in JSON: {mismatch_json_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store Validation Results

# COMMAND ----------

results_path = os.environ.get("VALIDATION_RESULTS_PATH", "/tmp/validation_results")
results_df = spark.createDataFrame([
    ("row_count", str(row_count_result), str(match)),
    ("schema", schema_msg, str(schema_valid)),
    ("only_in_csv", str(mismatch_csv_count), "data_diff"),
    ("only_in_json", str(mismatch_json_count), "data_diff"),
], ["validation_type", "result", "status"])

results_df.write.mode("overwrite").parquet(f"{results_path}/validation_framework")
spark.conf.set("validation.results.path", results_path)
