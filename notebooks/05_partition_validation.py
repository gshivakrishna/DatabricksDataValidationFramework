# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Partition-Level Validation
# MAGIC Partition-based validation for very large datasets. Compares partition (group) counts.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import count
import os
import sys
import os
try:
    _repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
except NameError:
    _repo_root = os.getcwd()
sys.path.insert(0, _repo_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
csv_df = spark.table("csv_table")
json_df = spark.table("json_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Group By ID - Partition Counts

# COMMAND ----------

csv_partition = csv_df.groupBy("id").count().withColumnRenamed("count", "csv_count")
json_partition = json_df.groupBy("id").count().withColumnRenamed("count", "json_count")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full Outer Join - Compare Partition Counts

# COMMAND ----------

compare_df = csv_partition.join(json_partition, "id", "full_outer")
compare_df = compare_df.withColumn("csv_count", compare_df["csv_count"].cast("long"))
compare_df = compare_df.withColumn("json_count", compare_df["json_count"].cast("long"))
mismatched = compare_df.filter(
    (compare_df["csv_count"] != compare_df["json_count"]) |
    compare_df["csv_count"].isNull() |
    compare_df["json_count"].isNull()
)

mismatch_count = mismatched.count()
print(f"Mismatched partitions: {mismatch_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store Partition Validation Results

# COMMAND ----------

results_path = spark.conf.get("validation.results.path", "/tmp/validation_results")
mismatched.write.mode("overwrite").parquet(f"{results_path}/partition_mismatches")

results_summary = spark.createDataFrame([
    ("partition_mismatch_count", str(mismatch_count), "partition_validation"),
], ["validation_type", "result", "status"])
results_summary.write.mode("append").parquet(f"{results_path}/validation_framework")
