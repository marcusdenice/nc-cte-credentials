# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Gold: Course Credentials
# MAGIC
# MAGIC One row per course and credential, with its program area, tier and number earned.
# MAGIC Modules (such as NCCER modules) are grouped into the full credential they belong to.
# MAGIC
# MAGIC - Reads: Tables 1, 2, 3 and 11 and credential_tiers in nc_cte.silver
# MAGIC - Writes: nc_cte.gold.course_credentials (replaced on each run)
# MAGIC
# MAGIC ##### Things to know
# MAGIC - credentials_earned: full credentials earned. For a group of modules, this is the report's count of
# MAGIC   students who finished every module (Table 2). Blank means the report does not give that count.
# MAGIC - awards_earned: every award in Table 11, counting each module. It adds up to the report's total, 382,964.
# MAGIC - Use this table for totals by program or course.
# MAGIC - Problems matching names between the report's tables are marked **KNOWN ISSUES** or **TO FIX** in the code.
# MAGIC   The README explains the NIMS, Firefighter, and HVACR and Plumbing issues.

# COMMAND ----------

from pyspark.sql import functions as F

SILVER = "nc_cte.silver"
TARGET = "nc_cte.gold.course_credentials"


def match_key(column):
    """Lowercase and trim a name, so capital letters and extra spaces do not stop a match."""
    return F.lower(F.trim(column))

# COMMAND ----------

# Load the silver tables, keeping only the columns needed

# Table 11: credentials earned (the starting point)
earned = spark.table(f"{SILVER}.table_11_attainment_rate_by_course_and_credential").select(
    "course_code", "course_name", "credential_name", "earned", "potential", "report_year"
)

# Table 2: which full credential each module belongs to
modules = spark.table(f"{SILVER}.table_02_individual_to_combined_credentials").select(
    "course_code",
    match_key("individual_credential_name").alias("module_key"),
    "combined_credential_name",
    "combined_credentials_earned",
)

# Table 3: the tier of each credential in each course
tiers = spark.table(f"{SILVER}.table_03_credentials_by_tier").select(
    "course_code",
    match_key("credential_name").alias("credential_key"),
    F.col("credential_tier").alias("tier"),
)

# What each tier is called
tier_names = spark.table(f"{SILVER}.credential_tiers").select("tier", "tier_name", "tier_level")

# Table 1: the program area of each course
programs = spark.table(f"{SILVER}.table_01_credentials_by_course").select("course_code", "program_area").distinct()

# COMMAND ----------

# Step 1: give each module the name and count of its full grouped credential.
# Credentials that are not in Table 2 keep their own name and count.
#
# KNOWN ISSUES:
# HVACR and Plumbing modules (courses: IC31, IC32, IC33, IC51, IC52) are not in Table 2. So each module stays on its own. This is because it is not possible to determine unique students who earned all the modules for HVACR L1 in thte data. Addisionally, not all the modules required for higher levels of HVACR are earned by students currently.
#
# National Incident Management System (NIMS) in course: IP21 has a blank credentials_earned. In table 2 the (DHS/FEMA) IS-100, 200, 700, & 800 modules map to Emergency Medical Responder (EMR) credentail which is already listed as it's own credential in table 11. The same modules for course IP11 map to the National Incident Management System credential. It is unclear if for IP21 the modules are an add-on for the EMR crednetial or improperly coded. The modules are left as is and not grouped for this reason.
grouped = (
    earned.withColumn("module_key", match_key("credential_name"))
    .join(modules, ["course_code", "module_key"], "left")
    .withColumn("full_credential_name", F.coalesce("combined_credential_name", "credential_name"))
    # Modules use the full credential's count, even when it is blank. Everything else uses its own count.
    .withColumn(
        "full_credentials_earned",
        F.when(F.col("combined_credential_name").isNull(), F.col("earned"))
        .otherwise(F.col("combined_credentials_earned")),
    )
    .groupBy("course_code", "course_name", F.col("full_credential_name").alias("credential_name"), "report_year")
    .agg(
        # The full count repeats on each module's row, so take it once (max) instead of adding it up
        F.max("full_credentials_earned").alias("credentials_earned"),
        F.sum("earned").alias("awards_earned"),
        F.max("potential").alias("potential"),
    )
)

# COMMAND ----------

display(grouped)

# COMMAND ----------

# Step 2: add the tier and the program area. A credential with no match keeps a blank tier.
#
# TO FIX: 20 rows are worded differently in Table 3, so their tier is blank.
#         Example: "Autodesk Certified User Revit" is "Autodesk Certified User in Revit for Architectural Design".
# TO FIX: Table 2 calls the IC42 credential "Electrical Trades I", but Table 3 calls it "Electrical Trades II",
#         so its tier is blank and its name is wrong.
# KNOWN ISSUE: the HVACR and Plumbing modules from Step 1 have a blank tier.
# TO FIX: Expandable Baton Certification (IK49) is not in Table 3, so it has no tier.
df = (
    grouped.withColumn("credential_key", match_key("credential_name"))
    .join(tiers, ["course_code", "credential_key"], "left")
    .join(tier_names, "tier", "left")
    .join(programs, "course_code", "left")
    .select(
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
        "report_year",
    )
)

# COMMAND ----------

display(df)

# COMMAND ----------

# Checks: no repeated rows, and no awards lost or counted twice in the joins
if df.count() != df.select("course_code", "credential_name").distinct().count():
    raise ValueError("Expected one row per course and credential")

awards = df.agg(F.sum("awards_earned")).first()[0]
expected = earned.agg(F.sum("earned")).first()[0]
if awards != expected:
    raise ValueError(f"awards_earned adds up to {awards}, but Table 11 adds up to {expected}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct individual_credential_name from nc_cte.silver.table_02_individual_to_combined_credentials

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct course_code from nc_cte.silver.table_11_attainment_rate_by_course_and_credential

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from nc_cte.silver.table_11_attainment_rate_by_course_and_credential

# COMMAND ----------

display(df)

# COMMAND ----------

(
    df.withColumn("gold_loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET)
)

print(f"Saved {spark.table(TARGET).count()} rows to {TARGET}")

# COMMAND ----------

# TO FIX: the credentials with no tier. This list should shrink as the items above are fixed.
display(spark.table(TARGET).where("tier IS NULL").orderBy("course_code", "credential_name"))
