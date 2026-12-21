# NC CTE Credentials

Industry credentials earned by North Carolina Career and Technical Education (CTE) students,
from the NC DPI *CTE Credential Attainment Report 2024-2025*.

## What is here
- `notebooks/01_bronze/02_load_course_soc_crosswalk.py`: loads the course to occupation (SOC) crosswalk into `nc_cte.bronze.course_soc_crosswalk`
- `notebooks/01_bronze/03_load_nc_projections.py`: loads the NC job outlook into `nc_cte.bronze.nc_occupation_projections`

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

**HVACR and Plumbing (IC31, IC32, IC33, IC51, IC52): not fixed**
- Problem: these 39 modules are not in Table 2, so the report does not say how many students finished
  a full credential.
- Effect: each module has its own row in gold with a blank tier, and `credentials_earned` counts modules.
  These numbers are too high to compare with other credentials, and a tier filter hides them.

Raw files are in the Databricks volume `/Volumes/nc_cte/bronze/raw_files/`.
