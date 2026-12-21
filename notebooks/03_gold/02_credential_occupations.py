# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Credential Occupations
# MAGIC
# MAGIC One row per course, credential and occupation (SOC code), with the occupation's openings, growth and pay.
# MAGIC
# MAGIC - Reads: nc_cte.gold.course_credentials (run 01_course_credentials first),
# MAGIC   nc_cte.silver.course_soc_crosswalk and nc_cte.silver.nc_occupation_projections
# MAGIC - Writes: nc_cte.gold.credential_occupations (replaced on each run)
# MAGIC
# MAGIC ##### Things to know
# MAGIC - The crosswalk links courses to occupations, not credentials. Every credential in a course gets all of
# MAGIC   that course's occupations.
# MAGIC - Credentials repeat for each occupation. Add them up within one occupation, never across occupations.
# MAGIC   For program totals, use nc_cte.gold.course_credentials.
# MAGIC - Openings repeat on every row for an occupation, so use MAX, not SUM.
# MAGIC - Known problems matching between tables are marked **TO FIX** in the code.

# COMMAND ----------

from pyspark.sql import functions as F

CREDENTIALS = "nc_cte.gold.course_credentials"
CROSSWALK = "nc_cte.silver.course_soc_crosswalk"
PROJECTIONS = "nc_cte.silver.nc_occupation_projections"
TARGET = "nc_cte.gold.credential_occupations"

NO_SOC = "99-9999"  # the label silver gives to rows with no occupation code

# COMMAND ----------

# Step 1: one row per course and occupation. The crosswalk repeats them for each pathway, so keep distinct pairs.
pairs = spark.table(CROSSWALK).select("course_code", "soc_code", "soc_title").distinct()

# Keep 99-9999 only for courses that have no real occupation code
courses_with_soc = pairs.where(F.col("soc_code") != NO_SOC).select("course_code").distinct()
course_occupations = pairs.where(F.col("soc_code") != NO_SOC).unionByName(
    pairs.where(F.col("soc_code") == NO_SOC).join(courses_with_soc, "course_code", "left_anti")
)

# COMMAND ----------

# Step 2: link each credential to its course's occupations.
#
# TO FIX: course ML05 is not in the crosswalk, so its soc_code and soc_title are blank.
credentials = spark.table(CREDENTIALS).drop("gold_loaded_at")
linked = credentials.join(course_occupations, "course_code", "left")

# COMMAND ----------

# Step 3: add openings, growth, pay and education.
#
# TO FIX: occupations with no published openings have a blank value, so they cannot be compared with credentials.
# TO FIX: two military codes in the crosswalk (55-1019 and 55-3019) are not in the projections.
#         If a credential links to one, its projection columns are blank.
projections = spark.table(PROJECTIONS).select(
    "soc_code",
    "employment_2024",
    "employment_2034",
    "annual_growth_pct",
    "average_annual_openings",
    "annual_median_wage",
    "hourly_median_wage",
    "education",
    "training",
    "experience",
)

df = linked.join(projections, "soc_code", "left").select(
    "program_area",
    "course_code",
    "course_name",
    "credential_name",
    "tier",
    "tier_name",
    "tier_level",
    "credentials_earned",
    "awards_earned",
    "potential",
    "soc_code",
    "soc_title",
    "employment_2024",
    "employment_2034",
    "annual_growth_pct",
    "average_annual_openings",
    "annual_median_wage",
    "hourly_median_wage",
    "education",
    "training",
    "experience",
    "report_year",
)

# COMMAND ----------

# Checks: no repeated rows, no credentials lost, and projections did not add rows
row_count = df.count()
if row_count != df.select("course_code", "credential_name", "soc_code").distinct().count():
    raise ValueError("Expected one row per course, credential and occupation")
if df.select("course_code", "credential_name").distinct().count() != credentials.count():
    raise ValueError("Some credentials were lost when joining to occupations")
if row_count != linked.count():
    raise ValueError("Joining projections changed the number of rows")

# COMMAND ----------

(
    df.withColumn("gold_loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET)
)

print(f"Saved {spark.table(TARGET).count()} rows to {TARGET}")

# COMMAND ----------

# TO FIX: linked occupations that are blank, 99-9999, or have no published openings
display(
    spark.table(TARGET)
    .where("average_annual_openings IS NULL")
    .groupBy("soc_code", "soc_title")
    .agg(F.countDistinct("course_code").alias("courses"))
    .orderBy("soc_code")
)
