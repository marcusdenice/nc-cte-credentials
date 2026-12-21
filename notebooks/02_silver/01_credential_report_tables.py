# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Credential Report Tables
# MAGIC
# MAGIC Cleans each bronze table from the *CTE Credential Attainment Report 2024-2025*: splits codes from
# MAGIC names and turns text like "10,807", "65%" and "$25.00" into numbers.
# MAGIC
# MAGIC - Reads: the 14 credential report tables in nc_cte.bronze
# MAGIC - Writes: a table with the same name in nc_cte.silver (replaced on each run)
# MAGIC
# MAGIC Each section below cleans one table, so a single section can be rerun on its own (after the setup cell).
# MAGIC
# MAGIC ##### Things to know
# MAGIC - Percentages are whole numbers: 65 means 65%. The report prints rates in Tables 9 and 10 with
# MAGIC   decimals (89.29%), so those stay decimals.
# MAGIC - "NA" (not reported) and "<1%" (below 1%, exact value not printed) become blank, not 0.
# MAGIC - Changed from the report so its tables match each other (details in the README):
# MAGIC   - Firefighter Technology (courses: IP31, IP32, IP33): module names are written in some cases so they join across Tables 2 and 11.
# MAGIC

# COMMAND ----------

# -----------------------------------------------------------------------------
# SETUP: helpers used by every section
# -----------------------------------------------------------------------------
from pyspark.sql import functions as F

BRONZE = "nc_cte.bronze"
SILVER = "nc_cte.silver"


def to_int(column):
    """Text to a whole number: "10,807" -> 10807, "65%" -> 65. Text that is not a number raises an error."""
    return F.regexp_replace(column, "[,%]", "").cast("int")


def to_decimal(column):
    """Text to a number with 2 decimals: "89.29%" -> 89.29, "$25.00" -> 25.00."""
    return F.regexp_replace(column, "[,%$]", "").cast("decimal(6,2)")


def to_pct(column):
    """Like to_int, but "NA" and "<1%" become blank."""
    return F.when(F.col(column).isin("NA", "<1%"), None).otherwise(to_int(column))


def course_code(column="course"):
    """"AA21-Animal Science I" -> "AA21" (text before the first hyphen)."""
    return F.split(column, "-", 2)[0]


def course_name(column="course"):
    """"AA21-Animal Science I" -> "Animal Science I" (text after the first hyphen)."""
    return F.trim(F.split(column, "-", 2)[1])


def psu_name():
    """"Wake County Schools (920)" -> "Wake County Schools"."""
    return F.regexp_extract("public_school_unit", r"^(.*) \(([^)]+)\)$", 1)


def psu_code():
    """"Wake County Schools (920)" -> "920". Some codes have letters, like "00A", so it stays text."""
    return F.regexp_extract("public_school_unit", r"^(.*) \(([^)]+)\)$", 2)

def credential_name(column):
    """Standardize credential names so they match across tables:
         - trim spaces at either end
         - 'NCOSFM FF ...'     -> 'NCOSFM - FF ...'
    """
    name = F.trim(F.col(column))
    name = F.regexp_replace(name, r"^NCOSFM\s+FF\b", "NCOSFM - FF")
    return name

# Audit columns: where each row came from in the PDF, and when it was loaded
AUDIT = ["report_year", "source_file", "page_number", "row_on_page", F.col("loaded_at").alias("bronze_loaded_at")]


def save(df, table_name):
    """Add silver_loaded_at and save to nc_cte.silver, with the same table name as in bronze."""
    df = df.withColumn("silver_loaded_at", F.current_timestamp())
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.{table_name}")
    print(f"{SILVER}.{table_name}: {df.count()} rows")

# COMMAND ----------

# Credential tiers: what each tier means. Use it as the dashboard filter.
name = "credential_tiers"
df = spark.table(f"{BRONZE}.{name}").select(
    F.col("tier").cast("int").alias("tier"),
    "tier_name",
    "tier_level",
    "description",
    to_decimal("teacher_bonus").alias("teacher_bonus"),  # blank for Tiers 0 and 1
    *AUDIT,
)

# Tier 0 isn't in the report's tier table, but NCCER modules appear in the
# credentials-earned data with no tier. Add it so every credential has a tier
# to filter on.
tier_0 = {
    "tier":             0,
    "tier_name":        "Tier 0",
    "tier_level":       "NCCER Module",
    "description":      "Tier 0 credentials, NCCER Modules not listed as a group or by program "
                        "but reported in credentials earned data",
    "teacher_bonus":    None,
    "report_year":      None,
    "source_file":      None,
    "page_number":      None,
    "row_on_page":      None,
    "bronze_loaded_at": "2026-12-20T18:15:11.867+00:00",
}

# Build the row with exactly the same columns and types as df:
# each value is cast to the type of the matching column, so the two can be stacked.
tier_0_df = spark.range(1).select(
    *[F.lit(tier_0[f.name]).cast(f.dataType).alias(f.name) for f in df.schema.fields]
)

# Stack the Tier 0 row with the PDF rows (matched by column name)
df = df.unionByName(tier_0_df)

save(df, name)

# COMMAND ----------

# Table 1: credentials available in each course
name = "table_01_credentials_by_course"
df = spark.table(f"{BRONZE}.{name}").select(
    "program_area",
    course_code().alias("course_code"),
    course_name().alias("course_name"),
    "credential_name",
    *AUDIT,
)
save(df, name)

# COMMAND ----------

# Table 2: which modules (individual credentials) make up each combined credential
name = "table_02_individual_to_combined_credentials"
df = spark.table(f"{BRONZE}.{name}").select(
    course_code().alias("course_code"),
    course_name().alias("course_name"),
    # Standardize names (e.g. "NCOSFM FF ..." -> "NCOSFM - FF ...") so they match other tables
    credential_name("individual_credential_name").alias("individual_credential_name"),
    to_int("individual_credentials_earned").alias("individual_credentials_earned"),
    "combined_credential_name",
    # Students who finished every module. It repeats on each module's row, so do not add it up.
    to_int("combined_credentials_earned").alias("combined_credentials_earned"),
    *AUDIT,
)

# IP21's FEMA modules make up NIMS, not EMR. Table 11 already has EMR as its own credential.
# The 103 printed in Table 2 is the EMR count, so the NIMS count is left blank (not reported).
is_ip21 = F.col("course_code") == "IP21"
df = (
    df.withColumn("combined_credential_name",
        F.when(is_ip21, "National Incident Management System").otherwise(F.col("combined_credential_name")))
    .withColumn("combined_credentials_earned",
        F.when(~is_ip21, F.col("combined_credentials_earned")))
)
save(df, name)

# COMMAND ----------

# Table 3: the tier of each credential in each course
name = "table_03_credentials_by_tier"
df = spark.table(f"{BRONZE}.{name}").select(
    F.col("credential_tier").cast("int").alias("credential_tier"),
    "program_area",
    course_code().alias("course_code"),
    course_name().alias("course_name"),
    "credential_name",
    *AUDIT,
)
save(df, name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from nc_cte.silver.table_01_credentials_by_course

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT 
# MAGIC     0 AS credential_tier,
# MAGIC     course.program_area,
# MAGIC     attainment.course_code,
# MAGIC     attainment.course_name,
# MAGIC     attainment.credential_name,
# MAGIC     attainment.report_year,
# MAGIC     attainment.source_file,
# MAGIC     attainment.page_number,
# MAGIC     attainment.row_on_page,
# MAGIC     attainment.bronze_loaded_at
# MAGIC -- INSERT THISES INTO TABLE 3 so all credentials map to a tier
# MAGIC From nc_cte.silver.table_11_attainment_rate_by_course_and_credential attainment
# MAGIC LEFT JOIN nc_cte.silver.table_01_credentials_by_course course
# MAGIC ON attainment.course_code = course.course_code
# MAGIC WHERE attainment.credential_name ILIKE 'NC NCCER Module%'

# COMMAND ----------

display(df.columns)

# COMMAND ----------

_sqldf.columns

# COMMAND ----------

# Table 4: each student group's share of enrollment and of credentials earned (percentages)
name = "table_04_attainment_by_student_group"
pct_columns = [
    "nc_public_schools",
    "nc_cte_enrollment",
    "cte_enrollment_with_credential_opportunities",
    "overall_credential_attainment",
    "tier_1_credential_attainment",
    "tier_2_credential_attainment",
    "tier_3_credential_attainment",
]
df = spark.table(f"{BRONZE}.{name}").select(
    "student_group",
    *[to_pct(c).alias(f"{c}_pct") for c in pct_columns],
    *AUDIT,
)
save(df, name)

# COMMAND ----------

# Tables 5a, 5b, 5c: each student group's share of credentials earned in one tier, by year (percentages)
pct_columns = ["pct_2022_2023", "pct_2023_2024", "pct_2024_2025", "comparison_population_2024_2025"]
for name in [
    "table_05a_tier_1_trend_by_student_group",
    "table_05b_tier_2_trend_by_student_group",
    "table_05c_tier_3_trend_by_student_group",
]:
    df = spark.table(f"{BRONZE}.{name}").select(
        "student_group",
        *[to_pct(c).alias(c) for c in pct_columns],
        *AUDIT,
    )
    save(df, name)

# COMMAND ----------

# Table 6: career readiness credentials earned, by year
name = "table_06_career_readiness_credentials"
TOTAL_ROW = "Total Career Readiness Credentials Earned"
year_columns = ["earned_2022_2023", "earned_2023_2024", "earned_2024_2025"]
df = spark.table(f"{BRONZE}.{name}").select(
    "career_readiness_credential_name",
    *[to_int(c).alias(c) for c in year_columns],
    *AUDIT,
)

# The last row is the report's total. Check the other rows add up to it, then drop it,
# so the table can be summed without counting everything twice.
total = df.where(F.col("career_readiness_credential_name") == TOTAL_ROW)
df = df.where(F.col("career_readiness_credential_name") != TOTAL_ROW)
for c in year_columns:
    if df.agg(F.sum(c)).first()[0] != total.first()[c]:
        raise ValueError(f"Table 6 rows do not add up to the report's total for {c}")
save(df, name)

# COMMAND ----------

# Table 7: credentials on the NC Workforce Credentials list, with credentials earned
name = "table_07_nc_workforce_credentials"
df = spark.table(f"{BRONZE}.{name}").select(
    "career_cluster",
    "ncwfc_level",
    "credential_name",
    to_int("nccte_earned").alias("nccte_earned"),
    F.col("nccte_credential_tier").cast("int").alias("nccte_credential_tier"),
    *AUDIT,
)
save(df, name)

# COMMAND ----------

# Table 8: the 10 school units (PSUs) with the most credentials earned, by year
name = "table_08_highest_number_earned_by_psu"
df = spark.table(f"{BRONZE}.{name}").select(
    psu_code().alias("psu_code"),
    psu_name().alias("psu_name"),
    "region",
    to_int("earned_2024_2025").alias("earned_2024_2025"),
    to_int("earned_2023_2024").alias("earned_2023_2024"),
    to_int("earned_2022_2023").alias("earned_2022_2023"),
    *AUDIT,
)
save(df, name)

# COMMAND ----------

# Tables 9 and 10: attainment by school unit (Table 9 is the top 10, with region; Table 10 is every PSU)
for name, extra_columns in [
    ("table_09_highest_attainment_rate_by_psu", ["region"]),
    ("table_10_attainment_rate_by_psu", []),
]:
    df = spark.table(f"{BRONZE}.{name}").select(
        psu_code().alias("psu_code"),
        psu_name().alias("psu_name"),
        *extra_columns,
        to_int("earned").alias("earned"),
        to_int("potential").alias("potential"),
        to_decimal("attainment_rate").alias("attainment_rate_pct"),
        *AUDIT,
    )
    # Every name should end in a code in brackets, like "(920)"
    if df.where("psu_code = ''").count():
        raise ValueError(f"{name}: some school units have no code in brackets")
    save(df, name)

# COMMAND ----------

# Table 11: credentials earned out of those possible, by course and credential
name = "table_11_attainment_rate_by_course_and_credential"
df = spark.table(f"{BRONZE}.{name}").select(
    course_code().alias("course_code"),
    course_name().alias("course_name"),
    # Standardize names (e.g. "NCOSFM FF ..." -> "NCOSFM - FF ...") so they match other tables
    credential_name("credential_name").alias("credential_name"),
    to_int("earned").alias("earned"),
    to_int("potential").alias("potential"),
    to_int("attainment_rate").alias("attainment_rate_pct"),
    *AUDIT,
)
save(df, name)
