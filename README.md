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
| Credential → SOC crosswalk | Which occupations each credential leads to | to be built / sourced |
| NC Commerce employment projections | Projected growth, annual openings by SOC | NC Dept. of Commerce (LEAD) |
| OEWS wages (optional) | Median wage by SOC for NC | BLS |

## Layout
- `databricks.yml`: Databricks Asset Bundle (project settings)
- `resources/`: pipelines and jobs (added as the project grows)
- `notebooks/00_setup/`: one-time setup (catalog, schemas, volume)
- `notebooks/01_bronze/01_extract_table11_attainment_by_course.py`: reads Table 11 (attainment rate by course and credential, PDF pages 65-88) into `nc_cte.bronze.credential_attainment_by_course`
- `src/`: pipeline code
- `scripts/`: local helper scripts

## Databricks
- Catalog `nc_cte`, schemas `bronze` (raw), `silver` (cleaned), `gold` (reporting)
- Raw files land in the volume `/Volumes/nc_cte/bronze/raw_files/`
