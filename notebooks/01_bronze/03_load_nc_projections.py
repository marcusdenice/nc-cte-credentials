# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Bronze: NC Occupation Projections, 2024-2034
# MAGIC
# MAGIC Loads the North Carolina employment projections file: one row per occupation (6-digit SOC code)
# MAGIC with employment, growth, star ratings, wages and typical education.
# MAGIC
# MAGIC **Reads:** the projections CSV in the `nc_cte.bronze.raw_files` volume
# MAGIC **Writes:** `nc_cte.bronze.nc_occupation_projections` (replaced on each run, so safe to rerun)
# MAGIC **Requires:** `pandas`
# MAGIC
# MAGIC Values are kept as text exactly as they appear in the file (e.g. `74,660`, `$48,340`, `0.55%`).
# MAGIC Cleaning is the silver layer's job.
# MAGIC
# MAGIC ##### Things to know about this file
# MAGIC - **The wage columns are swapped in the source file.** Columns labelled "Hourly" hold yearly
# MAGIC   pay (`$101,950`) and columns labelled "Annual" hold hourly pay (`$49.01`). They are saved
# MAGIC   here under their original labels. **Silver must swap them back.**
# MAGIC - **`*` and `null` mean there is no value.** Both are kept here as text.
# MAGIC - **There is no count of yearly job openings**, only a star rating.
# MAGIC - **The Growth and Openings star labels look swapped too.** Silver leaves all the stars out.

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS
# -----------------------------------------------------------------------------
import pandas as pd
from pyspark.sql import functions as F  # F.lit = same value on every row

# COMMAND ----------

# -----------------------------------------------------------------------------
# SETTINGS
# -----------------------------------------------------------------------------
SOURCE_PATH = "/Volumes/nc_cte/bronze/raw_files/nc_projections/North Carolina 6-digit detailed occupations employment projections PY2034 20261218 120032.csv"
TARGET_TABLE = "nc_cte.bronze.nc_occupation_projections"
EXPECTED_ROWS = 827  # update this if you load a newer file

# Column headers the file should have, in order
COLUMNS = [
    "Area Name",
    "Occ Code",
    "Occ Title",
    "Star Rating",
    "Wage Star",
    "Growth Star",
    "Openings Star",
    "Occupational Profile",
    "2024 Base Employment",
    "2034 Projected Employment",
    "Net Change Total",
    "Annual Growth Rate",
    "Hourly 10th Percentile Wage",
    "Hourly 25th Percentile Wage",
    "Hourly Median Wage",
    "Hourly 75th Percentile Wage",
    "Hourly 90th Percentile Wage",
    "Hourly Mean Wage",
    "Annual 10th Percentile Wage",
    "Annual 25th Percentile Wage",
    "Annual Median Wage",
    "Annual 75th Percentile Wage",
    "Annual 90th Percentile Wage",
    "Annual Mean Wage",
    "Education",
    "Training",
    "Career Cluster",
    "Interests",
]

# Column names that start with a number are awkward in SQL, so the year moves to the end.
RENAMES = {
    "2024_base_employment": "base_employment_2024",
    "2034_projected_employment": "projected_employment_2034",
}

# COMMAND ----------

# -----------------------------------------------------------------------------
# READ
# -----------------------------------------------------------------------------
# dtype=str reads everything as text, so "74,660" stays as it is in the file.
# keep_default_na=False keeps words like "null" and "None" as text. "None" is a
# real answer in the Training column: it means no training is needed.
df = pd.read_csv(SOURCE_PATH, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
# Any failure raises an error here, before anything is saved.
if list(df.columns) != COLUMNS:
    raise ValueError(f"Unexpected columns: {list(df.columns)}")

if len(df) != EXPECTED_ROWS:
    raise ValueError(f"Expected {EXPECTED_ROWS} rows, found {len(df)}")

# Every row needs a SOC code like "11-1021"
bad_code = ~df["Occ Code"].str.fullmatch(r"\d{2}-\d{4}", na=False)
if bad_code.any():
    raise ValueError(f"Unexpected SOC codes: {df.loc[bad_code, 'Occ Code'].unique()}")

# Each occupation appears once. A repeat would double its numbers in later joins.
if df["Occ Code"].duplicated().any():
    raise ValueError(f"Repeated SOC codes: {df.loc[df['Occ Code'].duplicated(), 'Occ Code'].unique()}")

# COMMAND ----------

# -----------------------------------------------------------------------------
# SAVE
# -----------------------------------------------------------------------------
# "Occ Code" becomes "occ_code": Delta rejects spaces in column names by default.
df.columns = [c.lower().replace(" ", "_") for c in df.columns]
df = df.rename(columns=RENAMES)

# Blank cells become NULL in the table
df = df.astype(object).where(df.notna(), None)

(
    spark.createDataFrame(df)
    .withColumn("source_file", F.lit(SOURCE_PATH))
    .withColumn("loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

print(f"Saved {len(df)} rows to {TARGET_TABLE}")
display(spark.table(TARGET_TABLE).orderBy("occ_code"))
