# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Silver: Credential Attainment
# MAGIC
# MAGIC Cleans Table 11 (attainment by course and credential) and adds each credential's tier from Table 3.
# MAGIC
# MAGIC **Reads:** `table_11_attainment_rate_by_course_and_credential` and `table_03_credentials_by_tier` in `nc_cte.bronze`
# MAGIC **Writes:** `nc_cte.silver.credential_attainment`, one row per course + credential (replaced on each run)
# MAGIC
# MAGIC `tier_matched` is false when Table 3 has no row with the same course code and credential name.

# COMMAND ----------

from pyspark.sql import functions as F

TABLE_11 = "nc_cte.bronze.table_11_attainment_rate_by_course_and_credential"
TABLE_03 = "nc_cte.bronze.table_03_credentials_by_tier"
TARGET = "nc_cte.silver.credential_attainment"

# COMMAND ----------

# Clean Table 11
table_11 = spark.table(TABLE_11)

attainment = table_11.select(
    # "AA21-Animal Science I" -> "AA21" and "Animal Science I" (split at the first hyphen only)
    F.split("course", "-", 2)[0].alias("course_code"),
    F.trim(F.split("course", "-", 2)[1]).alias("course_name"),
    "credential_name",
    # Remove commas and % signs, then convert to whole numbers: "10,807" -> 10807, "65%" -> 65
    F.regexp_replace("earned", ",", "").cast("int").alias("earned"),
    F.regexp_replace("potential", ",", "").cast("int").alias("potential"),
    F.regexp_replace("attainment_rate", "%", "").cast("int").alias("attainment_rate_pct"),
    # Audit columns: where each row came from and when it was loaded
    "report_year",
    "source_file",
    "page_number",
    "row_on_page",
    F.col("loaded_at").alias("bronze_loaded_at"),
)

# COMMAND ----------

# Get the tier for each course code + credential name from Table 3
tiers = spark.table(TABLE_03).select(
    F.split("course", "-", 2)[0].alias("course_code"),
    "credential_name",
    F.col("credential_tier").cast("int").alias("credential_tier"),
)

# A left join keeps every Table 11 row, even when Table 3 has no match
silver = (
    attainment.join(tiers, ["course_code", "credential_name"], "left")
    .withColumn("tier_matched", F.col("credential_tier").isNotNull())
    .withColumn("silver_loaded_at", F.current_timestamp())
)

# The join should never add or drop rows
if silver.count() != table_11.count():
    raise ValueError("Row count changed after the join")

# COMMAND ----------

# Save
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET)

# COMMAND ----------

# Show the rows with no tier, to resolve
unmatched = spark.table(TARGET).where("NOT tier_matched")
print(f"{unmatched.count()} of {spark.table(TARGET).count()} rows have no tier")
display(
    unmatched.select("course_code", "course_name", "credential_name", "earned", "page_number", "row_on_page")
    .orderBy("course_code", "credential_name")
)
