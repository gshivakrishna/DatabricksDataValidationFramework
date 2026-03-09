# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Generate Validation Report
# MAGIC Aggregates validation results and generates HTML report and Delta audit table.

# COMMAND ----------

from pyspark.sql import SparkSession
from datetime import datetime
import os

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Validation Results

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
results_path = spark.conf.get("validation.results.path", "/tmp/validation_results")
reports_path = os.environ.get("REPORTS_PATH", "dbfs:/tmp/DataValidationFramework/reports")

start_time = datetime.now()

# COMMAND ----------

results_df = spark.read.parquet(f"{results_path}/validation_framework")
results_list = results_df.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build Report Data

# COMMAND ----------

report_data = {row["validation_type"]: row["result"] for row in results_list}
end_time = datetime.now()
execution_time = (end_time - start_time).total_seconds()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate HTML Report

# COMMAND ----------

html = f"""
<!DOCTYPE html>
<html>
<head><title>Validation Report</title></head>
<body>
<h1>Data Validation Report</h1>
<p><strong>Generated:</strong> {end_time.isoformat()}</p>
<p><strong>Execution Time:</strong> {execution_time:.2f} seconds</p>
<hr/>
<h2>Summary</h2>
<table border="1" cellpadding="5">
<tr><th>Validation Type</th><th>Result</th></tr>
"""
for k, v in report_data.items():
    html += f"<tr><td>{k}</td><td>{v}</td></tr>"
html += """
</table>
<hr/>
<h2>Details</h2>
<ul>
<li><b>Row count comparison:</b> Compares total rows between CSV and JSON</li>
<li><b>Schema validation:</b> Ensures column names and types match</li>
<li><b>Hash validation:</b> SHA256-based row comparison for large datasets</li>
<li><b>Partition validation:</b> Group-level count comparison</li>
</ul>
</body>
</html>
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save HTML Report

# COMMAND ----------

report_file = f"{reports_path}/validation_report.html"
try:
    dbutils.fs.mkdirs(reports_path)
except Exception:
    pass
dbutils.fs.put(report_file, html, overwrite=True)
print(f"Report saved to {report_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Delta Table for Audit Logging

# COMMAND ----------

audit_path = f"{results_path}/audit_delta"
audit_df = spark.createDataFrame([
    (datetime.now().isoformat(), k, v, execution_time)
    for k, v in report_data.items()
], ["timestamp", "validation_type", "result", "execution_seconds"])
audit_df.write.format("delta").mode("append").save(audit_path)
print(f"Audit Delta table written to {audit_path}")
