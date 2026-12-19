# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Occupations Linked to Each Course
# MAGIC
# MAGIC The growth, new jobs and pay of every occupation linked to a course in the credential report.
# MAGIC Use it for a "pick a course" view.
# MAGIC
# MAGIC **Reads:** `nc_cte.gold.course_credentials`, `nc_cte.silver.course_occupation`, `nc_cte.silver.occupation_outlook`
# MAGIC **Writes:** `nc_cte.gold.course_occupations`, one row per course + occupation (replaced on each run)
# MAGIC
# MAGIC **Run `01_course_credentials` first.** An occupation can appear under several courses, so do not add
# MAGIC up jobs across courses.

# COMMAND ----------

from pyspark.sql import functions as F

TARGET_TABLE = "nc_cte.gold.course_occupations"

courses = spark.table("nc_cte.gold.course_credentials").select(
    "program_area", "course_code", "course_name"
).distinct()
links = spark.table("nc_cte.silver.course_occupation").select("course_code", "soc_code")
outlook = spark.table("nc_cte.silver.occupation_outlook")

df = courses.join(links, "course_code").join(outlook, "soc_code").select(
    "program_area",
    "course_code",
    "course_name",
    "soc_code",
    F.col("soc_title").alias("occupation"),
    F.col("annual_growth_pct").alias("growth_pct_per_year"),
    F.col("employment_change").alias("new_jobs_2024_2034"),
    F.col("annual_wage_median").alias("median_pay"),
    "employment_2024",
    "employment_2034",
    "education",
    "training",
    "profile_url",
)

# COMMAND ----------

# Every link must find its occupation in the projections
expected = courses.join(links, "course_code").count()
if df.count() != expected:
    raise ValueError(f"Expected {expected} rows, found {df.count()}")

# COMMAND ----------

(
    df.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

display(spark.table(TARGET_TABLE).orderBy("course_code", "soc_code"))
