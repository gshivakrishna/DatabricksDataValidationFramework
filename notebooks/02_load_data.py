# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Load Data
# MAGIC Loads CSV and JSON files into Spark DataFrames and registers them as temporary views.

# COMMAND ----------

from pyspark.sql import SparkSession
import os
import sys
try:
    _repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
except NameError:
    _repo_root = os.getcwd()
sys.path.insert(0, _repo_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
data_path = os.environ.get("DATA_PATH", "dbfs:/tmp/DataValidationFramework/data")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load CSV

# COMMAND ----------

csv_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{data_path}/data.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load JSON

# COMMAND ----------

json_df = spark.read.json(f"{data_path}/data.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Temporary Views

# COMMAND ----------

from src.data_loader import register_views
register_views(spark, csv_df, json_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

display(csv_df)
display(json_df)
