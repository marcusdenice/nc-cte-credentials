# ---------------------------------------------------------------------------
# EXPORT THE DASHBOARD DATA
# Reads the gold tables in Databricks and writes docs/data.js, the data file
# the GitHub Pages dashboard (docs/index.html) reads.
#
# Run it after the gold notebooks have run, whenever the dashboard should show
# the latest results:
#     python3 scripts/export_site_data.py      (run from the repo root)
# Then commit and push docs/data.js; GitHub Pages updates within a minute or two.
#
# Needs: the Databricks CLI, logged in (it is used to send the SQL queries).
# Uses only Python's standard library.
# ---------------------------------------------------------------------------

import json        # read the CLI's answers, write the data file
import subprocess  # run the `databricks` command-line tool from Python
import sys         # stop with an error message
from datetime import date
from pathlib import Path

# ---- Settings --------------------------------------------------------------

OUTPUT_FILE = Path("docs") / "data.js"
GOLD = "nc_cte.gold"

# One row per course and credential (gold 1): the dashboard's credential list.
CREDENTIALS_SQL = f"""
    SELECT program_area, course_code, course_name, credential_name,
           tier, tier_name, tier_level, credentials_earned, awards_earned, potential
    FROM {GOLD}.course_credentials
    ORDER BY program_area, course_code, credential_name
"""

# Which occupations each course links to (from gold 2). Credentials link to
# occupations through their course, so this is all the dashboard needs.
LINKS_SQL = f"""
    SELECT DISTINCT course_code, soc_code, course_soc_count
    FROM {GOLD}.credential_occupations
    ORDER BY course_code, soc_code
"""

# One row per linked occupation, with its outlook (from gold 2).
OCCUPATIONS_SQL = f"""
    SELECT DISTINCT soc_code, soc_title, employment_2024, employment_2034,
           CAST(annual_growth_pct AS DOUBLE) AS annual_growth_pct,
           average_annual_openings, annual_median_wage, education
    FROM {GOLD}.credential_occupations
    ORDER BY soc_code
"""

# What each tier means (silver), for the tier filter.
TIERS_SQL = """
    SELECT tier, tier_name, tier_level, description
    FROM nc_cte.silver.credential_tiers
    ORDER BY tier
"""


# ---- Helper functions ------------------------------------------------------
def databricks(*args):
    """Runs one `databricks ...` command and returns its JSON answer as Python data."""
    result = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"Databricks CLI error:\n{result.stderr}")
    return json.loads(result.stdout)


def find_warehouse():
    """Returns the ID of the first SQL warehouse (Free Edition has one: the Serverless Starter Warehouse)."""
    warehouses = databricks("warehouses", "list")
    if not warehouses:
        sys.exit("No SQL warehouse found in the workspace.")
    return warehouses[0]["id"]


def run_sql(warehouse_id, sql):
    """Runs one SQL query and returns the rows as a list of dictionaries."""
    request = {
        "warehouse_id": warehouse_id,
        "statement": sql,
        "wait_timeout": "50s",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    }
    answer = databricks("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(request))
    if answer["status"]["state"] != "SUCCEEDED":
        sys.exit(f"Query failed: {answer['status']}\n{sql}")

    columns = answer["manifest"]["schema"]["columns"]
    names = [c["name"] for c in columns]
    types = [c["type_name"] for c in columns]

    # Large answers come back in several pieces ("chunks"); collect them all.
    rows = []
    chunk = answer.get("result", {})
    while True:
        rows.extend(chunk.get("data_array", []) or [])
        next_link = chunk.get("next_chunk_internal_link")
        if not next_link:
            break
        chunk = databricks("api", "get", next_link)

    # Every value arrives as text; turn numbers back into numbers.
    def convert(value, type_name):
        if value is None:
            return None
        if type_name in ("INT", "LONG", "BIGINT", "SHORT"):
            return int(value)
        if type_name in ("DOUBLE", "FLOAT", "DECIMAL"):
            return float(value)
        return value

    return [{n: convert(v, t) for n, v, t in zip(names, row, types)} for row in rows]


# ---- Run -------------------------------------------------------------------
warehouse = find_warehouse()
print("Querying the gold tables...")

data = {
    "exported_on": date.today().isoformat(),
    "report_year": "2024-2025",
    "tiers": run_sql(warehouse, TIERS_SQL),
    "credentials": run_sql(warehouse, CREDENTIALS_SQL),
    "links": run_sql(warehouse, LINKS_SQL),
    "occupations": run_sql(warehouse, OCCUPATIONS_SQL),
}

# Checks: one row per occupation, and every credential's course has occupations.
if len({o["soc_code"] for o in data["occupations"]}) != len(data["occupations"]):
    sys.exit("Expected one row per occupation")
linked_courses = {link["course_code"] for link in data["links"]}
missing = {c["course_code"] for c in data["credentials"]} - linked_courses
if missing:
    sys.exit(f"Courses with no occupations: {sorted(missing)}")

# A .js file (window.CTE_DATA = {...}) rather than .json, so the page also
# works when opened straight from disk.
OUTPUT_FILE.parent.mkdir(exist_ok=True)
OUTPUT_FILE.write_text(
    "// Generated by scripts/export_site_data.py - do not edit by hand.\n"
    "window.CTE_DATA = " + json.dumps(data, ensure_ascii=False) + ";\n",
    encoding="utf-8",
)
for key in ("tiers", "credentials", "links", "occupations"):
    print(f"  {key:12} {len(data[key]):,}")
print(f"Wrote {OUTPUT_FILE} ({OUTPUT_FILE.stat().st_size / 1e3:.0f} KB)")
