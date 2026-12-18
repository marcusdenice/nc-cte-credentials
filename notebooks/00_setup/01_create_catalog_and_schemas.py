# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Setup: catalog, schemas, and volume
# MAGIC Run once before any other notebook.
# MAGIC
# MAGIC **Creates**
# MAGIC - Catalog: `nc_cte`
# MAGIC - Schemas: `nc_cte.bronze` (raw), `nc_cte.silver` (cleaned), `nc_cte.gold` (reporting)
# MAGIC - Volume: `nc_cte.bronze.raw_files`, with one folder per data source

# COMMAND ----------

# MAGIC %sql
# MAGIC -- IF NOT EXISTS makes this safe to rerun.
# MAGIC CREATE CATALOG IF NOT EXISTS nc_cte
# MAGIC COMMENT 'NC CTE credentials (2024-25) mapped to SOC codes and NC occupational outlook'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS nc_cte.bronze COMMENT 'Raw files loaded as-is';
# MAGIC CREATE SCHEMA IF NOT EXISTS nc_cte.silver COMMENT 'Cleaned, typed, standardized data';
# MAGIC CREATE SCHEMA IF NOT EXISTS nc_cte.gold   COMMENT 'Reporting tables';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS nc_cte.bronze.raw_files
# MAGIC COMMENT 'Landing zone for raw downloads'

# COMMAND ----------

# One landing folder per data source. Safe to rerun.
SOURCES = ["credential_report", "credential_soc_crosswalk", "nc_projections", "oews_wages"]

base = "/Volumes/nc_cte/bronze/raw_files"
for source in SOURCES:
    dbutils.fs.mkdirs(f"{base}/{source}")

display(dbutils.fs.ls(base))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check: expect bronze, silver, gold
# MAGIC SELECT schema_name
# MAGIC FROM nc_cte.information_schema.schemata
# MAGIC WHERE schema_name NOT IN ('information_schema', 'default')
# MAGIC ORDER BY schema_name
