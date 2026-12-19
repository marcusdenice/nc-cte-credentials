# NC CTE Credentials vs. Labor Demand

Are North Carolina Career and Technical Education (CTE) students earning credentials
that lead to in-demand jobs?

## Question
Map each industry credential earned by NC students in the **2024-2025 CTE Credential
Report** to the occupations it prepares for (**SOC codes**), then join those
occupations to the **NC occupational outlook** (employment projections, openings, wages)
to see how well credential counts line up with demand.

## Data sources (planned)
| Source | What it gives | Where |
|---|---|---|
| NC DPI CTE Credential Report, 2024-25 | Credentials earned, counts by credential | NC DPI |
| Course → SOC crosswalk, 2026-27 | Which occupations each CTE course is linked to (credentials connect through their course) | CIP SOC Course Alignment file |
| NC employment projections, 2024-2034 | Employment, growth, star ratings and wages by SOC | NC Dept. of Commerce (LEAD) |
| OEWS wages (optional) | Median wage by SOC for NC | BLS |

## Layout
- `databricks.yml`: Databricks Asset Bundle (project settings)
- `resources/`: pipelines and jobs (added as the project grows)
- `notebooks/00_setup/`: one-time setup (catalog, schemas, volume)
- `notebooks/01_bronze/01_extract_table11_attainment_by_course.py`: reads Table 11 (attainment rate by course and credential, PDF pages 65-88) into `nc_cte.bronze.credential_attainment_by_course`
- `notebooks/01_bronze/02_load_course_soc_crosswalk.py`: loads the course → SOC crosswalk into `nc_cte.bronze.course_soc_crosswalk`
- `notebooks/01_bronze/03_load_nc_projections.py`: loads the NC projections into `nc_cte.bronze.nc_occupation_projections`
- `notebooks/01_bronze/04_load_report_lookups.py`: loads program areas and combined credentials from `reference/` into bronze
- `notebooks/02_silver/01_credential_attainment.py`: splits course codes from names, converts counts to numbers and adds the program area → `nc_cte.silver.credential_attainment`
- `notebooks/02_silver/02_course_occupation.py`: one row per course and occupation, pathway repeats removed → `nc_cte.silver.course_occupation`
- `notebooks/02_silver/03_occupation_outlook.py`: converts projections to numbers and fixes the source file's swapped hourly/annual wage columns → `nc_cte.silver.occupation_outlook`
- `notebooks/03_gold/01_course_credentials.py`: credentials per course, with modules (such as NCCER) grouped into one credential → `nc_cte.gold.course_credentials`
- `notebooks/03_gold/02_course_occupations.py`: growth, new jobs and pay of each course's linked occupations → `nc_cte.gold.course_occupations`
- `notebooks/03_gold/03_outlook_by_program_and_course.py`: credentials next to growth, new jobs and pay → `nc_cte.gold.program_outlook`, `nc_cte.gold.course_outlook`
- `notebooks/03_gold/04_occupation_coverage.py`: every NC occupation, marked by whether a CTE course links to it and whether credentials were earned → `nc_cte.gold.occupation_coverage`
- `reference/`: small lookup files copied from Tables 1 and 2 of the credential report
- `src/`: pipeline code
- `scripts/`: local helper scripts

## Databricks
- Catalog `nc_cte`, schemas `bronze` (raw), `silver` (cleaned), `gold` (reporting)
- Raw files land in the volume `/Volumes/nc_cte/bronze/raw_files/`
