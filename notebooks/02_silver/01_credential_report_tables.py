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
# MAGIC   - Emergency Medical Technology I (IP21): the 4 FEMA modules are grouped under NIMS instead of EMR (Table 2 section).
# MAGIC   - 21 credential names are changed to their Table 3 wording (NAME_FIXES in the setup cell).
# MAGIC   - Tier 0 is added for NCCER modules, and Expandable Baton (IK49) is added to Table 3 as Tier 2.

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


# There are a few credential names in table 11 that differ from Table 3, so their tier will not join.
# (course_code, report_name, table_03_name, note)
NAME_FIXES = [
    ("AA32", "Equine Management and Evaluation Certification", "NHJTCA Equine Management and Evaluation Certification", None),
    ("AA41", "Elanco Veterinary Medical Applications", "Elanco Veterinary Medical Applications Certification", None),
    ("BA20", "Intuit Quickbooks Certified User", "QuickBooks Online Certified User", None),
    ("CD10", "Adobe Certified Professional - Visual Communication Using Adobe Photoshop", "Adobe Certified Professional - Visual Design Using Adobe Photoshop", "Table 11 uses the former name"),
    ("CL28", "Adobe Certified Professional - Visual Communication Using Adobe Photoshop", "Adobe Certified Professional - Visual Design Using Adobe Photoshop", "Table 11 uses the former name"),
    ("CS31", "SAS Certified Specialist Programming Fundamentals Using SAS 9.4", "SAS Certified Specialist Base Programming Using SAS 9.4", None),
    ("FI23", "Autodesk Certified User Revit", "Autodesk Certified User in Revit for Architectural Design", None),
    ("FN43", "Food Safety and Science Certification", "AMSA Food Safety and Science Certification", None),
    ("IC42", "NC NCCER - Electrical Trades I", "NC NCCER - Electrical Trades II", "In Table 2; II matches the course name"),
    ("IC62", "Autodesk Certified User Revit", "Autodesk Certified User in Revit for Architectural Design", None),
    ("IC63", "Autodesk Certified Professional Revit", "Autodesk Certified Professional in Revit for Architectural Design", None),
    ("ID11", "CFR 14 Part 107 UAS Remote Pilot Certification", "14 CFR Part 107 Small Unmanned Aircraft Systems (sUAS)", None),
    ("IM61", "S/P2 Welding Safety and Pollution Prevention", "S/P2 Welding", None),
    ("IP11", "Law and Public Safety Introductory Competency", "Law and Public Safety Introductory Level Competency", None),
    ("IP12", "National Basic 9-1-1 Dispatch Certification", "NECI 9-1-1 Officer", None),
    ("IT32", "I-CAR Platinum ProLevel 1 for Non-Structural", "I-CAR ProLevel 1 for Non-Structural", None),
    ("IT33", "I-CAR Platinum ProLevel 1 for Refinishing", "I-CAR ProLevel 1 for Refinishing", None),
    ("IV22", "Autodesk Certified User Inventor", "Autodesk Certified User in Inventor for Mechanical Design", None),
    ("IV22", "Certified SolidWorks Associate (CSWA)", "SolidWorks CAD Design Associate (CSWA)", None),
    ("IV23", "Certified SolidWorks Professional (CSWP)", "SolidWorks CAD Design Professional (CSWP)", None),
    ("IV23", "Autodesk Certified Professional Inventor", "Autodesk Certified Professional in Inventor for Mechanical Design", None),
]
NAME_FIXES_DF = spark.createDataFrame(
    NAME_FIXES, "course_code string, report_name string, table_03_name string, note string"
)


def fix_names(df, column):
    """Replace a report name with its Table 3 name when it is in NAME_FIXES. Other names stay the same."""
    fixes = NAME_FIXES_DF.select("course_code", F.col("report_name").alias(column), "table_03_name")
    return (
        df.join(fixes, ["course_code", column], "left")
        .withColumn(column, F.coalesce("table_03_name", column))
        .select(df.columns)  # keep the original column order
    )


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
    "description":      "NCCER modules that are not part of a full credential in the report. "
                        "They are not in the report's tier table, but they are "
                        "reported in the credentials earned data.",
    "teacher_bonus":    None,
    "report_year":      None,
    "source_file":      None,
    "page_number":      None,
    "row_on_page":      None,
    "bronze_loaded_at": None,  # added here, not loaded from bronze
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

# ---- ADDED BY CLAUDE (2026-12-21): group IP21's FEMA modules under NIMS -------------------------
# Table 2 groups IP21's 4 FEMA modules (IS-100, 200, 700, 800) under Emergency Medical Responder (EMR).
# In IP11 the same modules make up National Incident Management System (NIMS), Table 3 lists NIMS and
# EMR separately for IP21, and Table 11 already has EMR as its own credential.
# So the modules are grouped under NIMS here. The 103 printed in Table 2 is the EMR count, so the NIMS
# count is left blank: the report does not say how many students finished all 4 modules.
is_ip21 = F.col("course_code") == "IP21"
df = (
    df.withColumn("combined_credential_name",
        F.when(is_ip21, "National Incident Management System").otherwise(F.col("combined_credential_name")))
    .withColumn("combined_credentials_earned",
        F.when(~is_ip21, F.col("combined_credentials_earned")))
)
# ---- END OF CLAUDE'S IP21 CHANGE ------------------------------------------------------------------
df = fix_names(df, "combined_credential_name")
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

# Missing from the report's tier table but listed as potential in IK49, so added by hand (Tier II).
# Columns not listed (page, row, loaded time) are left empty.
# Source file is the NCGA Report: Consolidated Teacher Bonus
# Program Study and Report for 2023-2024
add_ik49 = {
    "credential_tier": 2,
    "program_area":    "Trade & Industrial Education",
    "course_code":     "IK49",
    "course_name":     "Advanced Criminal Justice II",
    "credential_name": "Expandable Baton Certification",
    "report_year":     "2024-2025",
    "source_file":     "https://webservices.ncleg.gov/ViewDocSiteFile/101055", 
}

# Build the row with the same columns and types as df, then stack it on.
extra_df = spark.range(1).select(
    *[F.lit(add_ik49.get(f.name)).cast(f.dataType).alias(f.name) for f in df.schema.fields]
)
df = df.unionByName(extra_df)

save(df, name)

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
df = fix_names(df, "credential_name")
save(df, name)

# COMMAND ----------

# Check: every fixed name is now in Table 11 and Table 2
fixed_names = (
    spark.table(f"{SILVER}.table_11_attainment_rate_by_course_and_credential")
    .select("course_code", F.col("credential_name").alias("table_03_name"))
    .union(
        spark.table(f"{SILVER}.table_02_individual_to_combined_credentials")
        .select("course_code", F.col("combined_credential_name").alias("table_03_name"))
    )
)
missing = NAME_FIXES_DF.join(fixed_names, ["course_code", "table_03_name"], "left_anti")
if missing.count():
    display(missing)
    raise ValueError("Some name fixes were not applied")
