# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Credential Attainment
# MAGIC
# MAGIC Cleans Table 11 of the credential report: splits the course into a code and a name, and turns
# MAGIC the text counts and rates into numbers, and adds each course's program area.
# MAGIC
# MAGIC **Reads:** `nc_cte.bronze.credential_attainment_by_course`, `nc_cte.bronze.course_program_area`
# MAGIC **Writes:** `nc_cte.silver.credential_attainment`, one row per course + credential (replaced on each run)
# MAGIC
# MAGIC ##### Things to know when using this table
# MAGIC - **Do not add up `potential` across credentials.** Credentials in the same course can repeat
# MAGIC   the same potential count, so a total would count the same students more than once.
# MAGIC - **`earned` counts credentials, not students.** One student can earn several.
# MAGIC - **`credential_group`** keeps ED45 Career Management apart as "General career skills". Its
# MAGIC   credentials (teamwork, communication and so on) are not tied to one occupation.

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# -----------------------------------------------------------------------------
from pyspark.sql import functions as F

SOURCE_TABLE = "nc_cte.bronze.credential_attainment_by_course"
PROGRAM_AREA_TABLE = "nc_cte.bronze.course_program_area"
TARGET_TABLE = "nc_cte.silver.credential_attainment"

# Courses that teach general career skills instead of preparing for an occupation
GENERAL_SKILLS_COURSES = ["ED45"]

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEAN
# -----------------------------------------------------------------------------
bronze = spark.table(SOURCE_TABLE)

# "AA21-Animal Science I" -> code "AA21" (first 4 characters) and
# name "Animal Science I" (everything after the first hyphen).
course_code = F.substring("course", 1, 4)
course_name = F.trim(F.regexp_replace("course", r"^[A-Z0-9]{4}-", ""))


def to_int(column):
    """Turn text like "10,807" or "65%" into a whole number.

    Text that is not a number raises an error instead of becoming blank.
    """
    return F.regexp_replace(column, "[,%]", "").cast("int")


df = bronze.select(
    "report_year",
    course_code.alias("course_code"),
    course_name.alias("course_name"),
    F.trim("credential_name").alias("credential_name"),
    F.when(course_code.isin(GENERAL_SKILLS_COURSES), "General career skills")
    .otherwise("Occupational")
    .alias("credential_group"),
    to_int("earned").alias("earned"),
    to_int("potential").alias("potential"),
    to_int("attainment_rate").alias("attainment_rate_pct"),  # 65 means 65%
    "page_number",
    "row_on_page",
)

# Add the program area, e.g. "Health Sciences". A left join keeps every credential,
# and the check below stops the notebook if a course has no program area.
program_area = spark.table(PROGRAM_AREA_TABLE).select("course_code", "program_area")
df = df.join(program_area, "course_code", "left").select(
    "report_year", "program_area", *[c for c in df.columns if c != "report_year"]
)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
# Any failure raises an error here, before anything is saved.
row_count = df.count()
if row_count != bronze.count():
    raise ValueError("Silver and bronze have different row counts")

# Each course + credential should appear once per report year
if df.select("report_year", "course_code", "credential_name").distinct().count() != row_count:
    raise ValueError("Some course + credential pairs are repeated")

if df.where("earned IS NULL OR potential IS NULL OR attainment_rate_pct IS NULL").count():
    raise ValueError("Some counts or rates are blank")

if df.where("program_area IS NULL").count():
    raise ValueError("Some courses have no program area")

if df.where("earned > potential").count():
    raise ValueError("Some rows have more credentials earned than possible")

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
display(spark.table(TARGET_TABLE).orderBy("page_number", "row_on_page"))
