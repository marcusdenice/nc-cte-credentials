# Databricks notebook source
# MAGIC %md
# MAGIC #### Bronze: Table 11, Credential Attainment Rate by Course and Credential
# MAGIC Pulls **Table 11** out of the NC DPI *CTE Credential Attainment Report 2024-2025* (a PDF)
# MAGIC and saves it as a bronze table, one row per course + credential.
# MAGIC
# MAGIC **Reads:** the report PDF in the `nc_cte.bronze.raw_files` volume
# MAGIC **Writes:** `nc_cte.bronze.credential_attainment_by_course` (replaced on each run, so safe to rerun)
# MAGIC
# MAGIC **How it works:** a PDF has no real "table", just words placed on a page. The script
# MAGIC reads every word with its position and
# MAGIC - puts each word in a column based on how far across the page it is, and
# MAGIC - starts a new row wherever there is a gap between lines (long names wrap onto 2-3 lines).
# MAGIC
# MAGIC Values are kept as text exactly as printed (e.g. `10,807`, `65%`): turning them into
# MAGIC numbers is the silver layer's job.

# COMMAND ----------

# MAGIC %pip install pdfplumber -q

# COMMAND ----------

# The PDF to read. Change it in the box at the top of the notebook if the file moves.
dbutils.widgets.text(
    "pdf_path",
    "/Volumes/nc_cte/bronze/raw_files/Credential Attainment Report 2024-2025.pdf",
)
PDF_PATH = dbutils.widgets.get("pdf_path")
TARGET_TABLE = "nc_cte.bronze.credential_attainment_by_course"

# COMMAND ----------

import re
import pdfplumber

FIRST_PAGE, LAST_PAGE = 65, 88          # Table 11 pages (1-based, as in a PDF viewer)

# Column boundaries (x position, in PDF points) read off the table header:
# Course starts ~56, Credential Name ~164, Earned ~379, Potential ~439, Rate ~498
COLUMNS = [("course", 0, 160), ("credential_name", 160, 370),
           ("earned", 370, 430), ("potential", 430, 490), ("attainment_rate", 490, 9999)]
ROW_GAP = 14     # lines in the same row are ~7pt apart; rows are ~29pt apart

def column_of(x):
    for name, lo, hi in COLUMNS:
        if lo <= x < hi:
            return name

def parse_page(page, page_number):
    words = page.extract_words(keep_blank_chars=False, use_text_flow=False)
    # Table body starts below the header word "Rate" (the last header line).
    header_bottom = max(w["bottom"] for w in words if w["text"] == "Rate" and w["x0"] > 490)
    body = [w for w in words if w["top"] > header_bottom + 2]
    # Drop the page-number footer (e.g. "— 63 —") at the bottom of the page.
    body = [w for w in body
            if not (w["top"] > page.height - 60 and re.fullmatch(r"—|\d+", w["text"]))]
    body.sort(key=lambda w: (w["top"], w["x0"]))
    # group words into rows by vertical gaps
    rows, current, last_top = [], [], None
    for w in body:
        if last_top is not None and w["top"] - last_top > ROW_GAP:
            rows.append(current); current = []
        current.append(w); last_top = w["top"]
    if current: rows.append(current)
    out = []
    for i, row in enumerate(rows, start=1):
        cells = {name: [] for name, _, _ in COLUMNS}
        for w in sorted(row, key=lambda w: (round(w["top"]), w["x0"])):
            cells[column_of(w["x0"])].append(w["text"])
        rec = {k: " ".join(v) for k, v in cells.items()}
        # A course name that wrapped right after its code ("ME11-" / "Entrepreneurship I")
        # gets a stray space when lines are joined: put it back to "ME11-Entrepreneurship I".
        rec["course"] = re.sub(r"^([A-Z0-9]{4})- ", r"\1-", rec["course"])
        rec["page_number"] = page_number
        rec["row_on_page"] = i
        out.append(rec)
    return out


# COMMAND ----------

# Read every Table 11 page.
records = []
with pdfplumber.open(PDF_PATH) as pdf:
    for n in range(FIRST_PAGE, LAST_PAGE + 1):
        records.extend(parse_page(pdf.pages[n - 1], n))

print(f"Rows read: {len(records)}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# CHECKS: stop before saving if anything looks wrong.
# Every row needs a course code (like "AA21-"), a credential name, and numbers where
# Earned / Potential matches the printed Attainment Rate (allowing for rounding).
# ---------------------------------------------------------------------------
def problem(r):
    if not re.match(r"^[A-Z0-9]{4}-", r["course"]):
        return "course does not start with a course code"
    if not r["credential_name"]:
        return "no credential name"
    try:
        earned = int(r["earned"].replace(",", ""))
        potential = int(r["potential"].replace(",", ""))
        rate = int(r["attainment_rate"].rstrip("%"))
    except ValueError:
        return "Earned / Potential / Rate is not a number"
    if potential > 0 and abs(round(100 * earned / potential) - rate) > 1:
        return "Earned / Potential does not match the Rate"
    return None

problems = [(problem(r), r) for r in records if problem(r)]
for reason, r in problems:
    print(reason, r)
assert not problems, f"{len(problems)} rows failed the checks (listed above); nothing was saved"
print("All rows passed the checks")

# COMMAND ----------

from pyspark.sql import functions as F

df = (
    spark.createDataFrame(records)
    .select("course", "credential_name", "earned", "potential", "attainment_rate",
            "page_number", "row_on_page")
    .withColumn("report_year", F.lit("2024-2025"))
    .withColumn("source_file", F.lit(PDF_PATH))
    .withColumn("loaded_at", F.current_timestamp())
)

(df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET_TABLE))

spark.sql(f"""COMMENT ON TABLE {TARGET_TABLE} IS
  'Table 11 of the NC CTE Credential Attainment Report 2024-2025: attainment rate by course and credential. Text as printed in the PDF.'""")

display(spark.table(TARGET_TABLE).orderBy("page_number", "row_on_page"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quick summary: expect 328 rows on pages 65-88.
# MAGIC SELECT COUNT(*)                        AS rows,
# MAGIC        COUNT(DISTINCT course)          AS courses,
# MAGIC        COUNT(DISTINCT credential_name) AS credentials,
# MAGIC        MIN(page_number)                AS first_page,
# MAGIC        MAX(page_number)                AS last_page
# MAGIC FROM nc_cte.bronze.credential_attainment_by_course
