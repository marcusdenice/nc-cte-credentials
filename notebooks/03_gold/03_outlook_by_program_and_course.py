# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Credentials Compared to Growth, New Jobs and Pay
# MAGIC
# MAGIC The main tables for the dashboard. Each row has the credentials earned next to one column each for
# MAGIC job growth, new jobs and pay.
# MAGIC
# MAGIC **Reads:** `nc_cte.gold.course_credentials`, `nc_cte.gold.course_occupations`, `nc_cte.silver.occupation_outlook`
# MAGIC **Writes** (replaced on each run):
# MAGIC - `nc_cte.gold.program_outlook`: one row per program area
# MAGIC - `nc_cte.gold.course_outlook`: one row per course
# MAGIC
# MAGIC **Run `01` and `02` first.**
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC |---|---|
# MAGIC | `credentials_earned` | Credentials earned, with modules grouped |
# MAGIC | `attainment_rate_pct` | Credentials earned out of all those students could have earned |
# MAGIC | `growth_pct_per_year` | Middle (median) yearly growth of the linked occupations |
# MAGIC | `new_jobs_2024_2034` | Jobs added by all linked occupations together |
# MAGIC | `median_pay` | Middle (median) of the linked occupations' median yearly pay |
# MAGIC | `nc_growth_pct_per_year`, `nc_median_pay` | Statewide figures to compare against |
# MAGIC
# MAGIC ##### Things to know
# MAGIC - Each occupation counts once per row, even when several courses in a program link to it.
# MAGIC - **Do not add `new_jobs_2024_2034` across rows:** programs and courses share occupations.
# MAGIC - These are new jobs only. Openings from people retiring or leaving are not in the source file.
# MAGIC - Career Management (ED45) and ML05 have no linked occupations, so their outlook is blank.

# COMMAND ----------

from pyspark.sql import functions as F

credentials = spark.table("nc_cte.gold.course_credentials")
occupations = spark.table("nc_cte.gold.course_occupations")
outlook = spark.table("nc_cte.silver.occupation_outlook")

# COMMAND ----------

# Statewide figures. Only occupations with published numbers are included.
# Growth: total NC jobs in 2034 compared with 2024, as a yearly rate.
totals = outlook.where("employment_2024 IS NOT NULL AND employment_2034 IS NOT NULL").agg(
    F.sum("employment_2024").alias("jobs_2024"), F.sum("employment_2034").alias("jobs_2034")
).first()
nc_growth = round(((totals.jobs_2034 / totals.jobs_2024) ** (1 / 10) - 1) * 100, 2)

# Pay: line occupations up from lowest to highest paid, then find the pay at the
# halfway point of all workers. This is close to the pay of a typical NC worker.
paid = (
    outlook.where("employment_2024 IS NOT NULL AND annual_wage_median IS NOT NULL")
    .select("annual_wage_median", "employment_2024")
    .orderBy("annual_wage_median")
    .collect()
)
halfway = sum(row.employment_2024 for row in paid) / 2
running = 0
for row in paid:
    running += row.employment_2024
    if running >= halfway:
        nc_pay = row.annual_wage_median
        break

print(f"NC growth: {nc_growth}% per year, NC median pay: about ${nc_pay:,}")

# COMMAND ----------

def build_outlook(level):
    """Credentials next to growth, new jobs and pay. `level` lists the columns for one row."""
    earned = credentials.groupBy(*level).agg(
        F.sum("credentials_earned").alias("credentials_earned"),
        F.sum("earned_as_reported").alias("earned_as_reported"),
        F.round(F.expr("try_divide(100 * sum(credentials_earned), sum(potential))"), 1).alias(
            "attainment_rate_pct"
        ),
        F.countDistinct("credential_name").alias("credential_types"),
        F.countDistinct("course_code").alias("courses"),
    )
    # dropDuplicates: count each occupation once per row
    jobs = (
        occupations.dropDuplicates([*level, "soc_code"])
        .groupBy(*level)
        .agg(
            F.count("*").alias("linked_occupations"),
            F.round(F.median("growth_pct_per_year"), 2).alias("growth_pct_per_year"),
            F.sum("new_jobs_2024_2034").alias("new_jobs_2024_2034"),
            F.round(F.median("median_pay")).cast("int").alias("median_pay"),
        )
    )
    # left join: keep programs and courses that have no linked occupations
    return (
        earned.join(jobs, level, "left")
        .withColumn("nc_growth_pct_per_year", F.lit(nc_growth))
        .withColumn("nc_median_pay", F.lit(nc_pay))
    )


program_outlook = build_outlook(["program_area"])
course_outlook = build_outlook(["program_area", "course_code", "course_name"]).drop("courses")

# COMMAND ----------

# Both tables must add up to the same credentials as course_credentials
expected = credentials.agg(F.sum("credentials_earned")).first()[0]
for name, table in [("program_outlook", program_outlook), ("course_outlook", course_outlook)]:
    found = table.agg(F.sum("credentials_earned")).first()[0]
    if found != expected:
        raise ValueError(f"{name} has {found} credentials, expected {expected}")

# COMMAND ----------

(
    program_outlook.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("nc_cte.gold.program_outlook")
)

(
    course_outlook.withColumn("updated_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("nc_cte.gold.course_outlook")
)

# COMMAND ----------

display(spark.table("nc_cte.gold.program_outlook").orderBy(F.desc("credentials_earned")))

# COMMAND ----------

display(spark.table("nc_cte.gold.course_outlook").orderBy(F.desc("credentials_earned")))
