# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Bronze: Course to SOC Crosswalk
# MAGIC
# MAGIC Loads the *2026-27 CIP SOC Course Alignment* Excel file, which lists the occupations (SOC codes)
# MAGIC that each NC CTE course is linked to.
# MAGIC
# MAGIC **Reads:** the crosswalk Excel file in the `nc_cte.bronze.raw_files` volume
# MAGIC **Writes:** `nc_cte.bronze.course_soc_crosswalk` (replaced on each run, so safe to rerun)
# MAGIC **Requires:** `openpyxl`, `pandas`
# MAGIC
# MAGIC Values are kept as text exactly as they appear in the file. Cleaning is the silver layer's job.
# MAGIC
# MAGIC ##### Things to know about this file
# MAGIC - **It links courses to occupations, not credentials to occupations.** Credentials connect
# MAGIC   through the course they were earned in (Table 11).
# MAGIC - **One row = pathway + course + occupation.** A course in several pathways repeats its
# MAGIC   occupations in each one, so silver needs to remove those repeats.
# MAGIC - **Some rows have no occupation:** the SOC cell is blank or says "No Corresponding SOC Code
# MAGIC   within the crosswalk". They are kept here.
# MAGIC - **It is for 2026-27**, while the credential report is for 2024-25.

# COMMAND ----------

# Install openpyxl, which pandas uses to read Excel files.
%pip install openpyxl -q

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS
# -----------------------------------------------------------------------------
import pandas as pd
from pyspark.sql import functions as F  # F.lit = assigns the same value on every row

# COMMAND ----------

# -----------------------------------------------------------------------------
# SETTINGS
# -----------------------------------------------------------------------------
SOURCE_PATH = "/Volumes/nc_cte/bronze/raw_files/credential_soc_crosswalk/2026-27 CIP SOC Course Alignment.csv.xlsx"
TARGET_TABLE = "nc_cte.bronze.course_soc_crosswalk"
CROSSWALK_YEAR = "2026-27"  # saved on every row
EXPECTED_ROWS = 23621       # update this if you load a newer file

# Column headers the file should have, in order
COLUMNS = [
    "Pathway Code",
    "Pathway Title",
    "Pathway CIP Code",
    "Pathway CIP Code Link",
    "Course Code",
    "Course Title",
    "Pathway Level",
    "Course CIP Code and Title",
    "CIP Code Link",
    "Course SOC Code and Title",
    "NC SOC Code Link",
    "ONET SOC Code Link",
]

# COMMAND ----------

# -----------------------------------------------------------------------------
# READ
# -----------------------------------------------------------------------------
# dtype=str reads everything as text, so codes are not turned into numbers.
# keep_default_na=False stops pandas from treating words like "None" as blank;
# na_values=[""] means only truly empty cells count as blank.
df = pd.read_excel(SOURCE_PATH, dtype=str, keep_default_na=False, na_values=[""])

# COMMAND ----------

# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
# Any failure raises an error here, before anything is saved.
if list(df.columns) != COLUMNS:
    raise ValueError(f"Unexpected columns: {list(df.columns)}")

if len(df) != EXPECTED_ROWS:
    raise ValueError(f"Expected {EXPECTED_ROWS} rows, found {len(df)}")

# Course codes are 4 letters/digits: usually "AA21", but some look like "0A03".
bad_course = ~df["Course Code"].str.fullmatch(r"[A-Z0-9]{4}", na=False)
if bad_course.any():
    raise ValueError(f"Unexpected course codes: {df.loc[bad_course, 'Course Code'].unique()}")

# The SOC cell must be "13-2041 - Credit Analysts", the "no SOC" message, or blank.
soc = df["Course SOC Code and Title"]
soc_ok = (
    soc.isna()
    | soc.str.match(r"\d{2}-\d{4} - ", na=False)
    | soc.str.startswith("No Corresponding SOC Code", na=False)
)
if not soc_ok.all():
    raise ValueError(f"Unexpected SOC values: {soc[~soc_ok].unique()}")

# COMMAND ----------

# -----------------------------------------------------------------------------
# SAVE
# -----------------------------------------------------------------------------
# "Course Code" becomes "course_code": Delta rejects spaces in column names by default.
df.columns = [c.lower().replace(" ", "_") for c in df.columns]

# Row number in the Excel file (the header is row 1, so data starts at row 2)
df["source_row"] = range(2, len(df) + 2)

# Blank cells become NULL in the table
df = df.astype(object).where(df.notna(), None)

(
    spark.createDataFrame(df)
    .withColumn("crosswalk_year", F.lit(CROSSWALK_YEAR))
    .withColumn("source_file", F.lit(SOURCE_PATH))
    .withColumn("loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

print(f"Saved {len(df)} rows to {TARGET_TABLE}")
display(spark.table(TARGET_TABLE).orderBy("source_row").limit(100))
