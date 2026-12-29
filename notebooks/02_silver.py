# Databricks notebook source
import os, sys
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "private_credit")
dbutils.widgets.text("repo_root", "")
repo = next((p for p in [dbutils.widgets.get("repo_root"), os.getcwd(), os.path.dirname(os.getcwd())]
             if p and os.path.exists(f"{p}/src/loans.py")), None)
assert repo, "Cannot find src/loans.py. Set the repo_root parameter to the path of the Git folder."
sys.path.insert(0, repo)
from src import loans
from pyspark.sql import functions as F
db = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"

# COMMAND ----------
# MAGIC %md ## Silver: one typed row per fund, position and period
# COMMAND ----------
bronze = spark.table(f"{db}.bronze_soi")
loans.label_rows(bronze).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.silver_soi_labelled")
labelled = spark.table(f"{db}.silver_soi_labelled")
loans.to_positions(labelled).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.silver_positions")
positions = spark.table(f"{db}.silver_positions")
spark.sql(f"COMMENT ON TABLE {db}.silver_positions IS 'One row per fund, position and period. Amended filings, comparative periods, subtotals and duplicate XBRL contexts removed'")

# COMMAND ----------
# Results are saved before raising, so a failed run can still be looked into.
results = loans.silver_checks(bronze, labelled, positions)
checks = spark.createDataFrame(results, loans.CHECK_SCHEMA).withColumn("checked_at", F.current_timestamp())
checks.write.mode("append").saveAsTable(f"{db}.dq_results")
for r in results:
    print(r)
loans.raise_on_failure(results)

# COMMAND ----------
labelled.groupBy("source_file", "row_status").count().orderBy("source_file", F.desc("count")).show(100, truncate=False)
