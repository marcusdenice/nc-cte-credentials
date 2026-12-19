# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Course to Occupation
# MAGIC
# MAGIC Cleans the crosswalk down to one row per course + occupation.
# MAGIC
# MAGIC **Reads:** `nc_cte.bronze.course_soc_crosswalk`
# MAGIC **Writes:** `nc_cte.silver.course_occupation` (replaced on each run)
# MAGIC
# MAGIC ##### What changes from bronze
# MAGIC - **Pathway repeats are removed.** Bronze lists a course again for every pathway it belongs to.
# MAGIC   `pathway_count` keeps the number of pathways.
# MAGIC - **Rows without an occupation are dropped** (blank, or "No Corresponding SOC Code").
# MAGIC - **The SOC code and title are split**, and stray spaces and tabs are removed.
# MAGIC
# MAGIC ##### Things to know when using this table
# MAGIC - **A course can link to several occupations.** Joining credentials to this table repeats each
# MAGIC   credential once per occupation, so do not add up `earned` after the join.

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# -----------------------------------------------------------------------------
from pyspark.sql import functions as F

SOURCE_TABLE = "nc_cte.bronze.course_soc_crosswalk"
TARGET_TABLE = "nc_cte.silver.course_occupation"

# Matches "13-2041 - Credit Analysts": group 1 is the code, group 2 is the title
SOC_PATTERN = r"^(\d{2}-\d{4}) - (.+)$"

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEAN
# -----------------------------------------------------------------------------
def tidy(column):
    """Turn tabs and repeated spaces into one space, and trim both ends."""
    return F.trim(F.regexp_replace(column, r"\s+", " "))


bronze = spark.table(SOURCE_TABLE)

# Split the SOC cell, keeping only rows that have a real occupation
with_soc = (
    bronze.withColumn("soc_text", tidy("course_soc_code_and_title"))
    .where(F.col("soc_text").rlike(SOC_PATTERN))
    .select(
        "crosswalk_year",
        tidy("course_code").alias("course_code"),
        tidy("course_title").alias("course_title"),
        F.regexp_extract("soc_text", SOC_PATTERN, 1).alias("soc_code"),
        F.regexp_extract("soc_text", SOC_PATTERN, 2).alias("soc_title"),
        "pathway_code",
    )
)

# One row per course + occupation. F.min picks one title when the file spells it
# two ways (17-3023 appears as both "Electronic" and "Electronics").
df = with_soc.groupBy("crosswalk_year", "course_code", "soc_code").agg(
    F.min("course_title").alias("course_title"),
    F.min("soc_title").alias("soc_title"),
    F.countDistinct("pathway_code").alias("pathway_count"),
).select("crosswalk_year", "course_code", "course_title", "soc_code", "soc_title", "pathway_count")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
# Every bronze row must be either kept or one of the known "no occupation" rows.
# Anything else would mean a SOC value in a format this notebook does not expect.
no_soc_count = bronze.where(
    F.col("course_soc_code_and_title").isNull()
    | F.col("course_soc_code_and_title").startswith("No Corresponding SOC Code")
).count()
if with_soc.count() + no_soc_count != bronze.count():
    raise ValueError("Some crosswalk rows have an unexpected SOC value")

row_count = df.count()
if row_count == 0:
    raise ValueError("No course + occupation rows found")

# COMMAND ----------

# -----------------------------------------------------------------------------
# SAVE
# -----------------------------------------------------------------------------
(
    df.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

print(f"Saved {row_count} rows to {TARGET_TABLE}")
display(spark.table(TARGET_TABLE).orderBy("course_code", "soc_code"))
