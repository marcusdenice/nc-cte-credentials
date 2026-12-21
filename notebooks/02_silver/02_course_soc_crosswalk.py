# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Course to SOC Crosswalk
# MAGIC
# MAGIC One row per course and occupation (SOC code).
# MAGIC
# MAGIC - Reads: nc_cte.bronze.course_soc_crosswalk
# MAGIC - Writes: nc_cte.silver.course_soc_crosswalk (replaced on each run)
# MAGIC
# MAGIC ##### What changes from bronze
# MAGIC - "51-4041 - Machinists" is split into soc_code (51-4041) and soc_title (Machinists).
# MAGIC - Rows with no occupation code (blank) are labeled 99-9999 - No Corresponding SOC Code within the crosswalk.
# MAGIC - Pathways are dropped. A course in several pathways lists the same occupations in each one, so keeping them would count the course's credentials more than once per occupation.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE = "nc_cte.bronze.course_soc_crosswalk"
TARGET = "nc_cte.silver.course_soc_crosswalk"

# "51-4041 - Machinists" -> group 1 = "51-4041", group 2 = "Machinists"
SOC_PATTERN = r"^(\d{2}-\d{4}) - (.+)$"

# COMMAND ----------

bronze = spark.table(SOURCE)

# Keep every row: rows without an occupation code (blank) are labeled
# "99-9999 - No Corresponding SOC Code" instead of being dropped.
# has_soc is true when the value matches "51-4041 - Machinists".
has_soc = F.col("soc_code_and_title").rlike(SOC_PATTERN)
df = (
bronze.select(
    F.trim("course_code").alias("course_code"),
    F.trim("course_title").alias("course_title"),
    F.trim("course_soc_code_and_title").alias("soc_code_and_title"),
    "crosswalk_year",
    "source_file",
    "source_row",
    F.col("loaded_at").alias("bronze_loaded_at"),
)
# Replace blank/non-matching occupation codes with the placeholder SOC pair so nothing is dropped
.withColumn(
    "soc_code_and_title",
    F.when(has_soc, F.col("soc_code_and_title")).otherwise(
        F.lit("99-9999 - No Corresponding SOC Code")
    ),
)

# "51-4041 - Machinists" -> soc_code = "51-4041", soc_title = "Machinists"
.withColumn("soc_code", F.regexp_extract("soc_code_and_title", SOC_PATTERN, 1))
.withColumn("soc_title", F.trim(F.regexp_extract("soc_code_and_title", SOC_PATTERN, 2)))
)

# One row per course + occupation. first_source_row is the first row in the file it came from.
# pathway_count counts how many pathways list this pair; courses with no SOC code collapse into the
# single "99-9999 - No Corresponding SOC Code" pair.
df = df.groupBy("course_code", "soc_code").agg(
    F.first("course_title").alias("course_title"),
    F.first("soc_title").alias("soc_title"),
    F.first("crosswalk_year").alias("crosswalk_year"),
    F.first("source_file").alias("source_file"),
    F.min("source_row").alias("first_source_row"),
    F.count("*").alias("pathway_count"),  # how many pathways list this pair (including no-SOC rows)
    F.max("bronze_loaded_at").alias("bronze_loaded_at"),
)

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC * 
# MAGIC --count(*) 
# MAGIC from nc_cte.bronze.course_soc_crosswalk
# MAGIC where course_code ILIKE "0A02"

# COMMAND ----------

(
    df.withColumn("silver_loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET)
)

print(f"Saved {spark.table(TARGET).count()} course + occupation pairs to {TARGET}")
display(spark.table(TARGET).orderBy("course_code", "soc_code"))
