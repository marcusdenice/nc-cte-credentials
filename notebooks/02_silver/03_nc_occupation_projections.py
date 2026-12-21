# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: NC Occupation Projections, 2024-2034
# MAGIC
# MAGIC One row per occupation (SOC code), with numbers as numbers.
# MAGIC
# MAGIC - Reads: nc_cte.bronze.nc_occupation_projections
# MAGIC - Writes: nc_cte.silver.nc_occupation_projections (replaced on each run)
# MAGIC
# MAGIC ##### Things to know
# MAGIC - "*" (not published) and "-" (no value) become blank, not 0.
# MAGIC - annual_growth_pct: 0.55 means 0.55% a year.
# MAGIC - average_annual_openings includes openings from people leaving (exits), people changing
# MAGIC   occupation (transfers) and new jobs (growth). It is a yearly number.
# MAGIC - training = "None" is a real answer: no on-the-job training is needed.
# MAGIC - The star rating and NC area are left out.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE = "nc_cte.bronze.nc_occupation_projections"
TARGET = "nc_cte.silver.nc_occupation_projections"


def blank_if_missing(column):
    """"*" and "-" mean no value was reported, so they become blank (null). Also trims extra spaces."""
    return F.when(F.trim(column).isin("*", "-"), None).otherwise(F.trim(column))


def to_int(column):
    return blank_if_missing(column).cast("int")


def to_decimal(column):
    return blank_if_missing(column).cast("decimal(8,2)")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from nc_cte.bronze.nc_occupation_projections LIMIT 10

# COMMAND ----------

_sqldf.columns

# COMMAND ----------

bronze = spark.table(SOURCE)

df = bronze.select(
    F.col("area").alias("state"),
    F.col("occ_code").alias("soc_code"),
    F.col("occ_title").alias("soc_title"),
    to_int("base_employment").alias("employment_2024"),
    to_int("projected_employment").alias("employment_2034"),
    to_int("net_change_total").alias("net_change_2024_2034"),
    to_decimal("annual_growth_rate").alias("annual_growth_pct"),
    to_int("exits").alias("exits"),
    to_int("transfers").alias("transfers"),
    to_int("total_change").alias("total_change"),
    to_int("total_openings").alias("total_openings"),
    to_int("average__annual_openings").alias("average_annual_openings"),  # bronze name has two underscores
    to_int("annual_median_wage").alias("annual_median_wage"),
    to_int("annual_mean_wage").alias("annual_mean_wage"),
    to_decimal("hourly_median_wage").alias("hourly_median_wage"),
    to_decimal("hourly_mean_wage").alias("hourly_mean_wage"),
    blank_if_missing("education").alias("education"),
    blank_if_missing("training").alias("training"),
    blank_if_missing("experience").alias("experience"),
    blank_if_missing("interests").alias("interests"),
    blank_if_missing("career_cluster").alias("career_cluster"),
    # Audit columns
    "source_file",
    F.col("loaded_at").alias("bronze_loaded_at"),
)

# COMMAND ----------

# Checks: each occupation once, and yearly pay where yearly pay should be
if df.select("soc_code").distinct().count() != bronze.count():
    raise ValueError("Expected exactly one row per occupation")
if df.where("annual_median_wage < 1000 OR hourly_median_wage >= 1000").count():
    raise ValueError("Some hourly and yearly pay values look swapped")

# COMMAND ----------

(
    df.withColumn("silver_loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET)
)

print(f"Saved {spark.table(TARGET).count()} occupations to {TARGET}")
display(spark.table(TARGET).orderBy("soc_code"))
