# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Bronze: Credential Report Tables
# MAGIC
# MAGIC Loads every CSV in credential_report_tables/ into its own bronze table. The CSVs were extracted with Claude
# MAGIC from the NC DPI CTE Credential Attainment Report 2024-2025 (a PDF), which was quicker than writing extraction notebooks.
# MAGIC
# MAGIC - Reads: credential_report_tables/*.csv in this repo
# MAGIC - Writes: nc_cte.bronze.<file name>, one table per CSV (replaced on each run)
# MAGIC
# MAGIC ##### Things to know
# MAGIC - Values stay as text, exactly as printed in the report (for example 10,807, 65% and NA).

# COMMAND ----------

from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

# This notebook is in notebooks/01_bronze, so the project folder is two levels up
CSV_FOLDER = Path("../../credential_report_tables").resolve()
TARGET_SCHEMA = "nc_cte.bronze"

# COMMAND ----------

csv_files = sorted(CSV_FOLDER.glob("*.csv"))
if not csv_files:
    raise FileNotFoundError(f"No CSV files found in {CSV_FOLDER}")

for csv_file in csv_files:
    # dtype=str keeps values as printed. keep_default_na=False keeps the report's "NA" as text.
    df = pd.read_csv(csv_file, dtype=str, keep_default_na=False)
    df = df.replace({"": None})  # empty cells become blank (null)
    df = df.astype({"page_number": int, "row_on_page": int})

    # The table gets the file's name without ".csv"
    table_name = f"{TARGET_SCHEMA}.{csv_file.stem}"
    (
        spark.createDataFrame(df)
        .withColumn("loaded_at", F.current_timestamp())
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    print(f"{table_name}: {len(df)} rows")
