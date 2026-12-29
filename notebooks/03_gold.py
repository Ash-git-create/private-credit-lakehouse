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
# MAGIC %md ## Gold: fund-level loan book and mark history per loan
# COMMAND ----------
source = f"{db}.silver_positions"
for table, sql, comment in [
    ("gold_fund_period", loans.FUND_PERIOD_SQL, "Loan book per fund and period: size, mark to cost, weighted spread, share marked below 90, share paying in kind"),
    ("gold_mark_history", loans.MARK_HISTORY_SQL, "Mark per loan over time with change since the previous period and number of periods falling in a row"),
]:
    spark.sql(sql.format(positions=source)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.{table}")
    spark.sql(f"COMMENT ON TABLE {db}.{table} IS '{comment}'")

# COMMAND ----------
# Numbers for the README. Copy this output.
print("bronze rows      ", spark.table(f"{db}.bronze_soi").count())
print("silver positions ", spark.table(source).count())
print("funds            ", spark.table(source).select("fund_cik").distinct().count())
print("periods          ", [str(r[0]) for r in spark.table(source).select("period_end").distinct().orderBy("period_end").collect()])
print("loans with a previous mark", spark.table(f"{db}.gold_mark_history").where("previous_mark IS NOT NULL").count())
spark.table(f"{db}.silver_soi_labelled").groupBy("row_status").count().orderBy(F.desc("count")).show(truncate=False)

# COMMAND ----------
spark.table(f"{db}.gold_fund_period").orderBy(F.desc("period_end"), F.desc("fair_value")).show(15, truncate=30)
spark.table(f"{db}.gold_mark_history").where("previous_mark IS NOT NULL").orderBy("mark_change").show(15, truncate=40)
