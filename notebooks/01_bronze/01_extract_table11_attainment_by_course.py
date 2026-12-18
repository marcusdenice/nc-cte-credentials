# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### Bronze: Table 11, Credential Attainment Rate by Course and Credential
# MAGIC
# MAGIC Pulls **Table 11** (2024-2025 Credential Attainment Rate by Course and Credential) out of the
# MAGIC NC DPI *CTE Credential Attainment Report 2024-2025* (a PDF) and saves it as a bronze table,
# MAGIC one row per course + credential.
# MAGIC
# MAGIC **Reads:** the report PDF in the `nc_cte.bronze.raw_files` volume, PDF pages 65-88 (printed page numbers 63-86)
# MAGIC **Writes:** `nc_cte.bronze.credential_attainment_by_course` (replaced on each run, so safe to rerun)
# MAGIC **Requires:** `pdfplumber`, `pandas`
# MAGIC
# MAGIC Values are kept as text exactly as printed (e.g. `10,807`, `65%`): turning them into
# MAGIC numbers is the silver layer's job.
# MAGIC
# MAGIC ##### Why not just call `extract_table()`?
# MAGIC Only every other row in this table is shaded, and the unshaded rows have no borders.
# MAGIC pdfplumber therefore sees many small tables, and `extract_table()` returns only the
# MAGIC largest one on each page, silently dropping most of the rows.
# MAGIC
# MAGIC ##### How it works
# MAGIC 1. **Find the shaded rows** on each page. Their top and bottom edges also mark where the
# MAGIC    unshaded rows between them start and end.
# MAGIC 2. **Add a bottom edge** for the last row on the page if it is unshaded.
# MAGIC 3. **Re-read the page as one table**, using those row edges and the table's fixed column positions.
# MAGIC 4. **Check every row**, then save the result.

# COMMAND ----------

# Install pdfplumber for reading text and coordinates from the NC DPI report PDF.
%pip install pdfplumber -q

# COMMAND ----------

# -----------------------------------------------------------------------------
# IMPORTS
# -----------------------------------------------------------------------------
import re

import pandas as pd
import pdfplumber
from pyspark.sql import functions as F  # F.lit = same value on every row

# COMMAND ----------

# -----------------------------------------------------------------------------
# SETTINGS
# -----------------------------------------------------------------------------
PDF_PATH = "/Volumes/nc_cte/bronze/raw_files/credential_report/Credential Attainment Report 2024-2025.pdf"
TARGET_TABLE = "nc_cte.bronze.credential_attainment_by_course"
REPORT_YEAR = "2024-2025"  # saved on every row, so later years can share this table

FIRST_PAGE = 65  # PDF page number, not the number printed on the page
LAST_PAGE = 88   # inclusive

# Header text as printed in the PDF, used to check each page
COLUMNS = ["Course", "Credential Name", "Earned", "Potential", "Attainment Rate"]

# Positions on a PDF page are measured in "points" (1 point = 1/72 inch).
# x = distance from the LEFT edge of the page, y = distance from the TOP.
# A letter-size page is 612 points wide and 792 points tall.

# Two edges less than 2 points apart are treated as the same line. Shaded boxes
# often overlap or miss each other by a fraction of a point, so without this the
# script would see "rows" a fraction of a point tall.
EDGE_TOLERANCE = 2

# The bottom 45 points of each page hold the printed page number ("— 63 —").
# Words down there are ignored so the page number is never read as table text.
FOOTER_HEIGHT = 45

# COMMAND ----------

# -----------------------------------------------------------------------------
# HELPERS
# Small functions used by EXTRACT below. Together they work out where the
# table's grid lines are, so pdfplumber can cut the page into cells:
#
#     x0      x1               x2       x3        x4         x5   <- column edges
#     |Course | Credential Name | Earned | Potential | Rate     |   <- header (y0-y1)
#     |-------|-----------------|--------|-----------|----------|   <- row edge
#     |AA21-..| Youth for the...| 10,807 | 16,679    | 65%      |   <- shaded row
#     |-------|-----------------|--------|-----------|----------|   <- row edge
#     |AA22-..| National Beef...| 773    | 2,432     | 32%      |   <- unshaded row
#     |-------|-----------------|--------|-----------|----------|   <- row edge
#
# The PDF has no real grid lines. What it does have is a grey box behind
# every other row, and pdfplumber reports those boxes as "tables" with "cells".
# The top and bottom of each grey box give the row edges; an unshaded row is
# simply the space between two grey boxes.
# -----------------------------------------------------------------------------
def merge_close(values):
    """Sort positions and drop any that nearly repeat the previous one.

    Example (EDGE_TOLERANCE = 2):
        [104.0, 160.5, 104.6, 160.2, 220.0]
          -> sorted:  [104.0, 104.6, 160.2, 160.5, 220.0]
          -> merged:  [104.0, 160.2, 220.0]
    104.6 is kept out because it is only 0.6 points below 104.0: the same edge,
    reported twice by two neighbouring boxes.
    """
    merged = []
    for value in sorted(values):
        # Keep a value only if it is the first one, or clearly below the last kept one.
        if not merged or value - merged[-1] > EDGE_TOLERANCE:
            merged.append(value)
    return merged


def clean(cell):
    """Join a cell's wrapped lines into one line of text.

    pdfplumber returns a wrapped cell with line breaks ("\\n"), e.g.
        "AA22-Animal Science\\nII Food Animal" -> "AA22-Animal Science II Food Animal"
    Empty cells come back as None and become "".
    """
    text = cell or ""
    # A line that ends in a hyphen straight after a letter or digit was split at
    # the hyphen, so rejoin it with no space:
    #     "ME11-\nEntrepreneurship I"  -> "ME11-Entrepreneurship I"
    # A hyphen with a space before it is a real dash and keeps its spaces:
    #     "IV23-Drafting III -\nEngineering" -> "IV23-Drafting III - Engineering"
    text = re.sub(r"(?<=\S)-\n", "-", text)
    # split() breaks the text on any spaces or line breaks; " ".join puts it back
    # together with exactly one space between words.
    return " ".join(text.split())


def find_column_edges(page):
    """Return the six x-positions that border the five columns.

    Five columns need six edges: the table's left side, the four lines between
    columns, and the table's right side. Each grey box reports a left (c[0]) and
    right (c[2]) x-position; once near-duplicates are merged, a fully shaded row
    leaves exactly six. Some "tables" pdfplumber finds are only part of a row
    (a box behind a single cell), so we try each one until one gives six edges.

    Columns are the same on every page, so EXTRACT calls this once, on page 65.
    """
    for table in page.find_tables():
        # c is one cell: (left, top, right, bottom). Collect every left and right x.
        edges = merge_close(x for c in table.cells for x in (c[0], c[2]))
        if len(edges) == len(COLUMNS) + 1:
            return edges
    # No box had six edges: the layout is not what this notebook expects. Stop
    # rather than guess.
    raise ValueError(f"Page {page.page_number}: column positions not found")


def find_row_edges(page, left):
    """Return the y-positions that separate the rows on this page.

    left = the table's left edge (the first column edge). The list returned
    runs top to bottom and includes the header row's edges.
    """
    # Each cell is (left, top, right, bottom). Only boxes that start at the
    # table's left edge are full shaded rows. Smaller boxes that start further
    # right are shading behind a single line of text; their edges would
    # wrongly cut one row into several, so they are skipped.
    # For every full-row box, keep its top (c[1]) and bottom (c[3]).
    edges = merge_close(
        y
        for table in page.find_tables()
        for c in table.cells
        if abs(c[0] - left) <= EDGE_TOLERANCE
        for y in (c[1], c[3])
    )
    if not edges:
        raise ValueError(f"Page {page.page_number}: no table rows found")

    # The bottom of the last grey box closes the last shaded row. If the page
    # ends on an unshaded row, there is no box below it to give its bottom edge.
    # So: look for words below the last edge (but above the page-number footer).
    # If there are any, that unshaded row exists, and it ends just below its
    # lowest word.
    footer_top = page.height - FOOTER_HEIGHT
    below = [
        w["bottom"] for w in page.extract_words()
        if w["top"] >= edges[-1] and w["bottom"] <= footer_top
    ]
    if below:
        edges.append(max(below) + EDGE_TOLERANCE)
    return edges

# COMMAND ----------

# -----------------------------------------------------------------------------
# EXTRACT
# -----------------------------------------------------------------------------
def extract_rows(pdf_path):
    """Return every data row of the table.

    Each row is the five cell strings plus where the row was found:
        [course, credential, earned, potential, rate, page_number, row_on_page]
    page_number is the PDF page (65-88), row_on_page counts from 1 below the
    header, so any value can be traced back to the PDF by eye.
    """
    rows = []
    with pdfplumber.open(pdf_path) as pdf:
        # pdf.pages counts from 0, PDF viewers count from 1: page 65 is pdf.pages[64].
        # The slice end is exclusive, so [64:88] gives pages 65 through 88.
        pages = pdf.pages[FIRST_PAGE - 1 : LAST_PAGE]
        # Columns sit in the same place on every page: measure them once.
        column_edges = find_column_edges(pages[0])

        for page in pages:
            # "explicit" = don't look for lines on the page; cut it into cells
            # along exactly the edges given here. column_edges[0] is the table's
            # left edge, which find_row_edges uses to pick out full-row boxes.
            table = page.extract_table({
                "vertical_strategy": "explicit",
                "horizontal_strategy": "explicit",
                "explicit_vertical_lines": column_edges,
                "explicit_horizontal_lines": find_row_edges(page, column_edges[0]),
            })
            # table is a list of rows, each a list of 5 cell strings (or None).
            # Clean every cell; "or []" covers a page where nothing was found.
            cleaned = [[clean(cell) for cell in row] for row in table or []]

            # Every page repeats the header; make sure it is there, then drop it
            if not cleaned or cleaned[0] != COLUMNS:
                raise ValueError(f"Page {page.page_number}: header row not found")
            for row_on_page, row in enumerate(cleaned[1:], start=1):
                rows.append(row + [page.page_number, row_on_page])
    return rows


# COMMAND ----------


# -----------------------------------------------------------------------------
# CHECK
# -----------------------------------------------------------------------------
def check_rows(rows):
    """Stop if any row looks merged, split or misaligned.

    A wrong row edge shows up here: two rows merged into one cell gives
    numbers like "773 1,282"; a row cut in half gives an empty or text-only
    Earned cell. Either way the row fails a pattern below and nothing is saved.
    """
    for row in rows:
        course, credential, earned, potential, rate, page_number, row_on_page = row
        where = f"PDF page {page_number}, row {row_on_page}"
        # Each test must pass:
        #   course     starts with a course code: 2 letters, 2 digits, hyphen ("AA21-")
        #   credential is not empty
        #   earned     digits and commas only ("10,807")
        #   potential  digits and commas only ("16,679")
        #   rate       digits then % ("65%")
        valid = (
            re.match(r"[A-Z]{2}\d{2}-", course)
            and credential
            and re.fullmatch(r"[\d,]+", earned)
            and re.fullmatch(r"[\d,]+", potential)
            and re.fullmatch(r"\d+%", rate)
        )
        if not valid:
            raise ValueError(f"Unexpected row ({where}): {row}")

        # The numbers must also agree with each other: Earned / Potential should
        # round to the printed Rate. This catches a number that slipped into the
        # wrong row, which the pattern checks above cannot see (it still looks
        # like a number). Allow 1 point either way for rounding in the report.
        #   e.g. 10,807 / 16,679 = 64.8%  -> rounds to 65  -> printed 65%  OK
        earned_n = int(earned.replace(",", ""))
        potential_n = int(potential.replace(",", ""))
        rate_n = int(rate.rstrip("%"))
        if potential_n > 0 and abs(round(100 * earned_n / potential_n) - rate_n) > 1:
            raise ValueError(
                f"Earned / Potential does not match the Rate ({where}): {row}"
            )

# COMMAND ----------

# -----------------------------------------------------------------------------
# RUN
# -----------------------------------------------------------------------------
rows = extract_rows(PDF_PATH)
check_rows(rows)  # raises an error, so nothing below runs, if any row is bad

# Delta rejects spaces in column names by default: "Credential Name" becomes
# "credential_name". All values stay as text.
df = pd.DataFrame(
    rows,
    columns=[c.lower().replace(" ", "_") for c in COLUMNS] + ["page_number", "row_on_page"],
)

# Where-it-came-from columns, the same on every row of this load:
#   report_year  which year's report the row is from
#   source_file  the PDF that was read
#   loaded_at    when this notebook saved the table
(
    spark.createDataFrame(df)
    .withColumn("report_year", F.lit(REPORT_YEAR))
    .withColumn("source_file", F.lit(PDF_PATH))
    .withColumn("loaded_at", F.current_timestamp())
    .write.mode("overwrite")
    .option("overwriteSchema", "true")  # replace the old columns on reruns too
    .saveAsTable(TARGET_TABLE)
)

print(f"Saved {len(df)} rows to {TARGET_TABLE}")
display(spark.table(TARGET_TABLE).orderBy("page_number", "row_on_page"))
