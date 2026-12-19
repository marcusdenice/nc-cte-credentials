# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Which Occupations CTE Prepares Students For
# MAGIC
# MAGIC Every occupation in the NC projections, marked by whether a CTE course links to it and whether
# MAGIC students earned credentials in those courses.
# MAGIC
# MAGIC **Reads:** `nc_cte.silver.occupation_outlook`, `nc_cte.silver.course_occupation`, `nc_cte.gold.course_credentials`
# MAGIC **Writes:** `nc_cte.gold.occupation_coverage`, one row per occupation (replaced on each run)
# MAGIC
# MAGIC **Run `01_course_credentials` first.**
# MAGIC
# MAGIC | `coverage` | Meaning |
# MAGIC |---|---|
# MAGIC | Credentials earned | At least one linked course had credentials earned in 2024-25 |
# MAGIC | Linked, no credentials | A CTE course links to it, but none of those courses had credentials earned |
# MAGIC | Not linked | No course in the crosswalk links to it |
# MAGIC
# MAGIC ##### Things to know
# MAGIC - **"Not linked" does not prove there is no CTE training.** The state's crosswalk matches courses to
# MAGIC   jobs by broad subject code (CIP) and misses some obvious ones. The course with the Nurse Aide
# MAGIC   credential links to MRI and radiology technologists, but not to Nursing Assistants.
# MAGIC - **Credentials link to occupations through courses**, so "Credentials earned" does not mean the
# MAGIC   credential itself qualifies someone for that job.
# MAGIC - **Do not add `credentials_in_linked_courses` across occupations.** A course links to several
# MAGIC   occupations, so its credentials appear in each one.
# MAGIC - The crosswalk is for 2026-27 and the credentials are for 2024-25.
# MAGIC - Some occupations need a degree, so "Not linked" is not always a gap. Use `education_level` to
# MAGIC   separate them.

# COMMAND ----------

from pyspark.sql import functions as F

TARGET_TABLE = "nc_cte.gold.occupation_coverage"

outlook = spark.table("nc_cte.silver.occupation_outlook")
links = spark.table("nc_cte.silver.course_occupation").select("course_code", "soc_code")

# One row per course with its total credentials
earned = (
    spark.table("nc_cte.gold.course_credentials")
    .groupBy("course_code", "program_area")
    .agg(F.sum("credentials_earned").alias("credentials_earned"))
)

# COMMAND ----------

# Count the linked courses for each occupation. The left join keeps courses that
# are not in the credential report.
coverage = (
    links.join(earned, "course_code", "left")
    .groupBy("soc_code")
    .agg(
        F.count("*").alias("linked_courses"),
        F.count_if(F.col("credentials_earned") > 0).alias("courses_with_credentials"),
        F.coalesce(F.sum("credentials_earned"), F.lit(0)).alias("credentials_in_linked_courses"),
        F.array_join(
            F.array_sort(F.collect_set(F.when(F.col("credentials_earned") > 0, F.col("program_area")))), ", "
        ).alias("programs_with_credentials"),
    )
)

NEEDS_DEGREE = ["Bachelor's degree", "Master's degree", "Doctoral or professional degree"]

df = (
    outlook.join(coverage, "soc_code", "left")
    .fillna(0, ["linked_courses", "courses_with_credentials", "credentials_in_linked_courses"])
    .select(
        "soc_code",
        F.col("soc_title").alias("occupation"),
        F.when(F.col("courses_with_credentials") > 0, "Credentials earned")
        .when(F.col("linked_courses") > 0, "Linked, no credentials")
        .otherwise("Not linked")
        .alias("coverage"),
        "linked_courses",
        "courses_with_credentials",
        "credentials_in_linked_courses",
        "programs_with_credentials",
        F.col("annual_growth_pct").alias("growth_pct_per_year"),
        F.col("employment_change").alias("new_jobs_2024_2034"),
        F.col("annual_wage_median").alias("median_pay"),
        "employment_2024",
        "education",
        F.when(F.col("education").isin(NEEDS_DEGREE), "Bachelor's or higher")
        .otherwise("Below a bachelor's")
        .alias("education_level"),
        "career_cluster",
        "profile_url",
    )
)

# COMMAND ----------

# Every occupation must appear exactly once
if df.count() != outlook.count() or df.select("soc_code").distinct().count() != outlook.count():
    raise ValueError("Expected exactly one row per occupation")

# COMMAND ----------

(
    df.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

display(spark.table(TARGET_TABLE).orderBy(F.desc("new_jobs_2024_2034")))
