# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Occupation Outlook
# MAGIC
# MAGIC Cleans the NC projections: fixes the swapped wage columns, turns text into numbers, and turns
# MAGIC `*` and `null` into real blanks.
# MAGIC
# MAGIC **Reads:** `nc_cte.bronze.nc_occupation_projections`
# MAGIC **Writes:** `nc_cte.silver.occupation_outlook`, one row per occupation (replaced on each run)
# MAGIC
# MAGIC ##### The wage fix
# MAGIC In the source file, columns labelled "Hourly" hold yearly pay (`$101,950`) and columns labelled
# MAGIC "Annual" hold hourly pay (`$49.01`). This notebook reads each one from the other, then checks
# MAGIC the result. If a newer file has the labels right, the check stops the notebook.
# MAGIC
# MAGIC ##### Things to know when using this table
# MAGIC - **Blank means no value was published, not zero.**
# MAGIC - **`training` = "None" is a real answer:** no on-the-job training is needed.
# MAGIC - **Some occupations have only yearly or only hourly pay**, so one can be blank.

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# -----------------------------------------------------------------------------
from pyspark.sql import functions as F

SOURCE_TABLE = "nc_cte.bronze.nc_occupation_projections"
TARGET_TABLE = "nc_cte.silver.occupation_outlook"

# Wage levels: name in bronze -> name in silver
WAGE_LEVELS = {
    "10th_percentile": "p10",
    "25th_percentile": "p25",
    "median": "median",
    "75th_percentile": "p75",
    "90th_percentile": "p90",
    "mean": "mean",
}

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEAN
# -----------------------------------------------------------------------------
def to_number(column, number_type):
    """Turn text like "$48,340" or "-0.55%" into a number.

    "*" and "null" become blank. Any other text that is not a number raises an error.
    """
    has_value = ~F.col(column).isin("*", "null")
    return F.when(has_value, F.regexp_replace(column, "[$,%]", "").cast(number_type))


# The labels are swapped in the source, so yearly pay is read from the "hourly"
# columns and hourly pay from the "annual" columns.
annual_wages = [
    to_number(f"hourly_{old}_wage", "int").alias(f"annual_wage_{new}")
    for old, new in WAGE_LEVELS.items()
]
hourly_wages = [
    to_number(f"annual_{old}_wage", "decimal(8,2)").alias(f"hourly_wage_{new}")
    for old, new in WAGE_LEVELS.items()
]

bronze = spark.table(SOURCE_TABLE)

df = bronze.select(
    F.trim("occ_code").alias("soc_code"),
    F.trim("occ_title").alias("soc_title"),
    to_number("star_rating", "int").alias("star_rating"),
    to_number("wage_star", "int").alias("wage_star"),
    to_number("growth_star", "int").alias("growth_star"),
    to_number("openings_star", "int").alias("openings_star"),
    to_number("base_employment_2024", "int").alias("employment_2024"),
    to_number("projected_employment_2034", "int").alias("employment_2034"),
    to_number("net_change_total", "int").alias("employment_change"),
    to_number("annual_growth_rate", "decimal(6,2)").alias("annual_growth_pct"),  # 0.55 means 0.55%
    *annual_wages,
    *hourly_wages,
    "education",
    "training",
    "career_cluster",
    F.col("occupational_profile").alias("profile_url"),
)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
# Any failure raises an error here, before anything is saved.
row_count = df.count()
if row_count != bronze.count() or df.select("soc_code").distinct().count() != row_count:
    raise ValueError("Expected exactly one row per occupation")

# Wages must be on the right side after the swap: yearly pay is in the thousands,
# hourly pay is well under 1,000.
for level in WAGE_LEVELS.values():
    wrong = df.where(f"annual_wage_{level} < 1000 OR hourly_wage_{level} >= 1000").count()
    if wrong:
        raise ValueError(f"{wrong} rows have hourly and yearly pay mixed up ({level})")

# Star ratings run from 1 to 5
for star in ["star_rating", "wage_star", "growth_star", "openings_star"]:
    if df.where(f"{star} NOT BETWEEN 1 AND 5").count():
        raise ValueError(f"{star} has values outside 1 to 5")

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
display(spark.table(TARGET_TABLE).orderBy("soc_code"))
