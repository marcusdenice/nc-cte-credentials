# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Course to SOC Crosswalk
# MAGIC
# MAGIC One row per pathway, course and occupation (SOC code), with each pathway's and course's CIP code.
# MAGIC
# MAGIC - Reads: nc_cte.bronze.course_soc_crosswalk
# MAGIC - Writes: nc_cte.silver.course_soc_crosswalk (replaced on each run)
# MAGIC
# MAGIC ##### What changes from bronze
# MAGIC - "51-4041 - Machinists" is split into soc_code (51-4041) and soc_title (Machinists).
# MAGIC - Rows with no occupation code (blank) are labeled 99-9999 - No Corresponding SOC Code within the crosswalk.
# MAGIC - CIP values like "15.0612 - Industrial Technology/Technician." are split into a code and a title,
# MAGIC   for both the pathway and the course.
# MAGIC - Rows that repeat every kept column are combined into one; `source_row_count` says how many.
# MAGIC - **A course in several pathways lists the same occupations in each one.** When counting credentials
# MAGIC   by occupation, use distinct course_code + soc_code, or a course's credentials will be counted
# MAGIC   once per pathway.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE = "nc_cte.bronze.course_soc_crosswalk"
TARGET = "nc_cte.silver.course_soc_crosswalk"

# "51-4041 - Machinists" -> group 1 = "51-4041", group 2 = "Machinists"
SOC_PATTERN = r"^(\d{2}-\d{4}) - (.+)$"

# "15.0612 - Industrial Technology/Technician." -> group 1 = "15.0612", group 2 = the title.
# The title can be missing ("47.0604 - "), so it becomes blank.
CIP_PATTERN = r"^(\d{2}\.\d{4}) - ?(.*)$"


def cip_code(column):
    return F.regexp_extract(column, CIP_PATTERN, 1)


def cip_title(column):
    title = F.trim(F.regexp_extract(column, CIP_PATTERN, 2))
    return F.when(title != "", title)  # an empty title becomes blank (null)

# COMMAND ----------

bronze = spark.table(SOURCE)

# Keep every row: rows without an occupation code (blank) are labeled
# "99-9999 - No Corresponding SOC Code" instead of being dropped.
# has_soc is true when the value matches "51-4041 - Machinists".
has_soc = F.col("soc_code_and_title").rlike(SOC_PATTERN)
df = (
bronze.select(
    F.trim("pathway_code").alias("pathway_code"),
    F.trim("pathway_title").alias("pathway_title"),
    F.trim("pathway_cip_code").alias("pathway_cip_code_and_title"),
    F.trim("course_code").alias("course_code"),
    F.trim("course_title").alias("course_title"),
    F.trim("course_cip_code_and_title").alias("course_cip_code_and_title"),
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

# CIP codes and titles, for the pathway and the course
.withColumn("pathway_cip_code", cip_code("pathway_cip_code_and_title"))
.withColumn("pathway_cip_title", cip_title("pathway_cip_code_and_title"))
.withColumn("course_cip_code", cip_code("course_cip_code_and_title"))
.withColumn("course_cip_title", cip_title("course_cip_code_and_title"))
)

# Combine rows that repeat every kept column. first_source_row is the first row in the file it came
# from, and source_row_count is how many rows were combined.
df = df.groupBy(
    "pathway_code",
    "pathway_title",
    "pathway_cip_code",
    "pathway_cip_title",
    "course_code",
    "course_title",
    "course_cip_code",
    "course_cip_title",
    "soc_code",
    "soc_title",
).agg(
    F.first("crosswalk_year").alias("crosswalk_year"),
    F.first("source_file").alias("source_file"),
    F.min("source_row").alias("first_source_row"),
    F.count("*").alias("source_row_count"),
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

print(f"Saved {spark.table(TARGET).count()} rows to {TARGET}")
display(spark.table(TARGET).orderBy("pathway_code", "course_code", "soc_code"))
