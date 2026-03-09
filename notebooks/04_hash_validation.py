# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Hash-Based Validation
# MAGIC Scalable validation for large datasets using SHA256 row hashes.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import sha2, concat_ws, col
import os
import sys
import os
try:
    _repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
except NameError:
    _repo_root = os.getcwd()
sys.path.insert(0, _repo_root)
from src.hash_validation import add_row_hash, get_hash_columns, find_mismatched_rows_by_hash

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
csv_df = spark.table("csv_table")
json_df = spark.table("json_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Row Hashes

# COMMAND ----------

# Ensure same column order
cols = sorted([c for c in csv_df.columns])
csv_select = csv_df.select(cols)
json_select = json_df.select(cols)

# sha2(concat_ws("||", *columns), 256)
hash_csv = add_row_hash(csv_select, cols)
hash_json = add_row_hash(json_select, cols)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare Hash Values - Identify Mismatches

# COMMAND ----------

only_in_csv, only_in_json = find_mismatched_rows_by_hash(csv_df, json_df, cols)
hash_mismatch_csv = only_in_csv.count()
hash_mismatch_json = only_in_json.count()

print(f"Rows only in CSV (by hash): {hash_mismatch_csv}")
print(f"Rows only in JSON (by hash): {hash_mismatch_json}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Persist Hash Validation Results

# COMMAND ----------

results_path = spark.conf.get("validation.results.path", "/tmp/validation_results")
results_df = spark.createDataFrame([
    ("hash_only_in_csv", str(hash_mismatch_csv), "hash_validation"),
    ("hash_only_in_json", str(hash_mismatch_json), "hash_validation"),
], ["validation_type", "result", "status"])

results_df.write.mode("append").parquet(f"{results_path}/validation_framework")
