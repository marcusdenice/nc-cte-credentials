# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Course Credentials
# MAGIC
# MAGIC The credentials earned in each course, with modules grouped so a student who finishes a full set
# MAGIC counts once instead of once per module.
# MAGIC
# MAGIC **Reads:** `nc_cte.silver.credential_attainment`, `nc_cte.bronze.combined_credentials`
# MAGIC **Writes:** `nc_cte.gold.course_credentials`, one row per course + credential (replaced on each run)
# MAGIC
# MAGIC ##### How modules are grouped
# MAGIC - The modules are replaced by one combined credential, using the count in the state's report.
# MAGIC - **HVACR and Plumbing have no combined count in the report.** Their smallest module count is used
# MAGIC   instead: no more students than that can have passed every module. `is_estimate` marks these rows.
# MAGIC - Students who passed only some modules are not counted, so totals are lower than the state's.
# MAGIC   `earned_as_reported` keeps the state's count.

# COMMAND ----------

from pyspark.sql import functions as F

TARGET_TABLE = "nc_cte.gold.course_credentials"

credentials = spark.table("nc_cte.silver.credential_attainment")
modules = spark.table("nc_cte.bronze.combined_credentials").select(
    "course_code",
    "credential_name",
    "combined_credential_name",
    F.col("combined_earned").cast("int").alias("combined_earned"),
)
COURSE = ["report_year", "program_area", "course_code", "course_name", "credential_group"]

# COMMAND ----------

# Credentials that are not modules stay as they are
single = credentials.join(modules, ["course_code", "credential_name"], "left_anti").select(
    *COURSE,
    "credential_name",
    F.col("earned").alias("credentials_earned"),
    F.col("earned").alias("earned_as_reported"),
    F.lit(1).alias("parts"),
    F.lit(False).alias("is_estimate"),
)

# Modules become one row per course
combined = (
    credentials.join(modules, ["course_code", "credential_name"])
    .groupBy(*COURSE, F.col("combined_credential_name").alias("credential_name"))
    .agg(
        F.coalesce(F.max("combined_earned"), F.min("earned")).alias("credentials_earned"),
        F.sum("earned").cast("int").alias("earned_as_reported"),
        F.count("*").cast("int").alias("parts"),
        F.max("combined_earned").isNull().alias("is_estimate"),
    )
)

# Emergency Medical Responder is listed in Table 11 both as modules and as the
# combined credential. Adding the rows up by name would count it twice, so keep
# the larger count (they are equal) and add only the reported counts.
df = (
    single.unionByName(combined)
    .groupBy(*COURSE, "credential_name")
    .agg(
        F.max("credentials_earned").alias("credentials_earned"),
        F.sum("earned_as_reported").cast("int").alias("earned_as_reported"),
        F.max("parts").alias("parts"),
        F.max("is_estimate").alias("is_estimate"),
    )
)

# COMMAND ----------

# Nothing may be lost: the state's counts must still add up to the silver total
before = credentials.agg(F.sum("earned")).first()[0]
after = df.agg(F.sum("earned_as_reported")).first()[0]
if before != after:
    raise ValueError(f"Credential totals do not match: {before} in silver, {after} in gold")

# Every module in the lookup must be found in silver
unmatched = modules.join(credentials, ["course_code", "credential_name"], "left_anti").count()
if unmatched:
    raise ValueError(f"{unmatched} modules in the lookup are not in silver")

# COMMAND ----------

(
    df.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

display(spark.table(TARGET_TABLE).orderBy(F.desc("credentials_earned")))
