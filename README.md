# NC CTE Credentials

Industry credentials earned by North Carolina Career and Technical Education (CTE) students,
from the NC DPI *CTE Credential Attainment Report 2024-2025*.

## What is here
- `notebooks/01_bronze/02_load_course_soc_crosswalk.py`: loads the course to occupation (SOC) crosswalk into `nc_cte.bronze.course_soc_crosswalk`
- `notebooks/01_bronze/03_load_nc_projections.py`: loads the NC job outlook into `nc_cte.bronze.nc_occupation_projections`

## Dashboard
A one-page dashboard is published with GitHub Pages from the `docs/` folder: https://denicedata.com/nc-cte-credentials/
- `docs/index.html`: the dashboard
- `docs/data.js`: its data, written from the gold tables by `scripts/export_site_data.py`

To update it after rerunning gold: run `python3 scripts/export_site_data.py` from the repo root
(needs the Databricks CLI, logged in), then commit and push `docs/data.js`.

## Data notes
The report's tables do not always agree with each other. "Table" below means a table in the report.

**National Incident Management System (NIMS) in Emergency Medical Technology I (IP21): changed**
- Problem: Table 2 groups the 4 FEMA modules (IS-100, 200, 700 and 800) under Emergency Medical Responder (EMR).
  In Public Safety I (IP11), the same modules make up NIMS. Table 3 lists NIMS and EMR separately for IP21,
  and Table 11 already has EMR as its own credential (103 earned).
- What we did: the silver notebook groups the 4 modules under NIMS.
- Effect: the NIMS credentials earned count for IP21 is blank, because the report does not say how many students
  finished all 4 modules. The 557 module awards are still counted in `awards_earned`.

**Firefighter Technology module names (IP31, IP32, IP33): changed**
- Problem: Tables 2 and 11 write some names differently ("NCOSFM - FF Fireground Ops 5" and
  "NCOSFM FF Fireground Ops 5"), so 4 Firefighter Technology II modules did not match.
- What we did: the silver notebook writes them all as "NCOSFM - FF ...".
- Effect: all the modules now join to their full credential.

**Credential names worded differently (21 credentials): changed**
- Problem: Tables 11 and 2 word some credentials differently from Table 3, so their tier did not join
  (for example, "Autodesk Certified User Revit" and "Autodesk Certified User in Revit for Architectural Design").
  Table 2 also calls the IC42 credential "Electrical Trades I", but the course and Table 3 say "Electrical Trades II".
- What we did: the silver notebook changes them to the Table 3 wording (`NAME_FIXES`), and checks every fix was applied.

**Expandable Baton Certification (IK49): added**
- Problem: Table 1 lists it for IK49, but Table 3 does not give it a tier. No students earned it in 2024-2025 (0 of 21).
- What we did: the silver notebook adds it to Table 3 as Tier 2, taken from the NCGA report
  *Consolidated Teacher Bonus Program Study and Report for 2023-2024*
  (https://webservices.ncleg.gov/ViewDocSiteFile/101055).

**HVACR and Plumbing (IC31, IC32, IC33, IC51, IC52): not grouped, given Tier 0**
- Problem: these 39 modules are not in Table 2, so the report does not say how many students finished
  a full credential.
- What we did: each module keeps its own row in gold. Silver adds a Tier 0 ("NCCER Module") to the tier
  names, and gold gives it to any credential named "NC NCCER Module ..." that has no tier.
- Effect: `credentials_earned` counts modules for these rows, so filter out Tier 0 when comparing with
  full credentials.

Raw files are in the Databricks volume `/Volumes/nc_cte/bronze/raw_files/`.
