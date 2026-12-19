# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Bronze: Program Areas and Combined Credentials
# MAGIC
# MAGIC Loads two small lookup files from this repo's `reference/` folder. Both were copied once from the
# MAGIC NC DPI *CTE Credential Attainment Report 2024-2025* and checked against Table 11.
# MAGIC
# MAGIC | File | From | Table |
# MAGIC |---|---|---|
# MAGIC | `course_program_area.csv` | Table 1 (PDF pages 7-25) | `nc_cte.bronze.course_program_area` |
# MAGIC | `combined_credentials.csv` | Table 2 (PDF pages 25-35) | `nc_cte.bronze.combined_credentials` |
# MAGIC
# MAGIC ##### What is a combined credential?
# MAGIC Some credentials are made of several modules. Table 11 counts every module a student passes, so one
# MAGIC student can count 8 times in Construction Core. Table 2 gives the number of students who finished
# MAGIC **all** the modules.
# MAGIC
# MAGIC HVACR and Plumbing have NCCER modules but are not in Table 2, so their `combined_earned` is blank.

# COMMAND ----------

from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

# This notebook is in notebooks/01_bronze, so the repo's main folder is two levels up
REFERENCE_FOLDER = Path("../../reference").resolve()

# COMMAND ----------

# Read as text, like the other bronze tables. Only truly empty cells count as blank.
def read_reference(file_name):
    df = pd.read_csv(REFERENCE_FOLDER / file_name, dtype=str, keep_default_na=False, na_values=[""])
    return df.astype(object).where(df.notna(), None)


program_area = read_reference("course_program_area.csv")
combined = read_reference("combined_credentials.csv")

# A repeated row would double the counts in later joins
if program_area["course_code"].duplicated().any():
    raise ValueError("A course has more than one program area")
if combined.duplicated(["course_code", "credential_name"]).any():
    raise ValueError("A module is listed twice")

# COMMAND ----------

(
    spark.createDataFrame(program_area)
    .withColumn("source_file", F.lit("reference/course_program_area.csv"))
    .withColumn("loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("nc_cte.bronze.course_program_area")
)

(
    spark.createDataFrame(combined)
    .withColumn("source_file", F.lit("reference/combined_credentials.csv"))
    .withColumn("loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("nc_cte.bronze.combined_credentials")
)

print(f"Saved {len(program_area)} courses and {len(combined)} modules")
display(spark.table("nc_cte.bronze.course_program_area").orderBy("course_code"))
