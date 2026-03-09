# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Generate Sample Data
# MAGIC Generates synthetic CSV and JSON datasets for validation. Optionally creates intentional mismatches for negative testing.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql import Row
import os

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
data_path = os.environ.get("DATA_PATH", "dbfs:/tmp/DataValidationFramework/data")
create_mismatches = os.environ.get("CREATE_MISMATCHES", "false").lower() == "true"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Schema

# COMMAND ----------

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("salary", IntegerType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Synthetic Data

# COMMAND ----------

base_data = [
    Row(id=1, name="Alice", salary=75000),
    Row(id=2, name="Bob", salary=82000),
    Row(id=3, name="Charlie", salary=68000),
    Row(id=4, name="Diana", salary=91000),
    Row(id=5, name="Eve", salary=72000),
]

df = spark.createDataFrame(base_data, schema)

if create_mismatches:
    # Add extra row only to JSON for negative testing
    extra_row = spark.createDataFrame([Row(id=99, name="Mismatch", salary=50000)], schema)
    df_json = df.union(extra_row)
    df_csv = df
else:
    df_csv = df
    df_json = df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write CSV

# COMMAND ----------

df_csv.write.mode("overwrite").option("header", True).csv(f"{data_path}/data.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write JSON

# COMMAND ----------

df_json.write.mode("overwrite").json(f"{data_path}/data.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print(f"CSV rows: {df_csv.count()}")
print(f"JSON rows: {df_json.count()}")
print(f"Data written to: {data_path}")
