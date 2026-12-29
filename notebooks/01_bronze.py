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
# MAGIC %md ## Bronze: unpack the SEC zips and store the schedule of investments as filed
# COMMAND ----------
import glob, shutil, zipfile
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {db}.landing")
landing = "/Volumes/" + db.replace(".", "/") + "/landing"
zips = sorted(glob.glob(f"{landing}/*_bdc.zip"))
assert zips, f"Volume is ready but empty. Upload the SEC *_bdc.zip files to {landing} and run again."

# COMMAND ----------
frames, results = [], []
for path in zips:
    source = os.path.basename(path)
    target = f"{landing}/raw/{source[:-4]}/soi.tsv"
    os.makedirs(os.path.dirname(target), exist_ok=True)
    with zipfile.ZipFile(path) as z:
        member = next((n for n in z.namelist() if n.lower().endswith("soi.tsv")), None)
        if member is None:
            print(f"{source}: no soi.tsv, skipped")
            continue
        with z.open(member) as src, open(target, "wb") as out:
            shutil.copyfileobj(src, out)
    df = loans.read_soi(spark, target, source)
    in_file, in_spark = loans.count_rows(target), df.count()
    print(f"{source}: {in_file} rows in file, {in_spark} read by Spark, {len(df.columns)} columns")
    results.append(loans.check(f"row_count_{source}", abs(in_file - in_spark), True, f"{in_file} vs {in_spark}"))
    frames.append(df)
loans.raise_on_failure(results)

# COMMAND ----------
bronze = loans.union_all(frames).withColumn("loaded_at", F.current_timestamp())
bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.bronze_soi")
spark.sql(f"COMMENT ON TABLE {db}.bronze_soi IS 'SEC BDC schedule of investments, all columns as filed text. Source: sec.gov BDC Data Sets'")
print(spark.table(f"{db}.bronze_soi").count(), "rows in bronze")
