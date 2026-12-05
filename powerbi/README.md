# Power BI: NYC Mobility Dashboard

A ready-made **Power BI project** (`.pbip`): the semantic model and report are stored as
text files (TMDL + PBIR), so they are reviewable in Git like the rest of the platform. It
ships with a real dataset: the pipeline's gold tables for **January 2024** (~2.2M subway
ridership rows and ~3M taxi trips, aggregated), exported to `data/*.csv`.

```
powerbi/
  NYCMobility.pbip              <- open this in Power BI Desktop
  NYCMobility.SemanticModel/    model as code: tables, measures, relationships (TMDL)
  NYCMobility.Report/           report pages and visuals (PBIR)
  data/                         gold tables as CSV + _schema.json
  build_pbip.py                 generates the two folders above from data/_schema.json
  validate_pbip.py              checks report files against Microsoft's JSON schemas
  tools/TmdlCheck/              parses the model with Microsoft's Tabular Object Model (CI)
```

## Open it (Windows, about 5 minutes)

1. Install **Power BI Desktop** (free) from the Microsoft Store.
2. Clone the repository or download it as a ZIP. The model expects the data under
   `C:\Projects\Cloud-Data-Engineering-platform\powerbi\data\`. Cloning there means no
   further setup:

   ```
   git clone https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform C:\Projects\Cloud-Data-Engineering-platform
   ```

3. Double-click `powerbi\NYCMobility.pbip`.
4. If you put the repository somewhere else: **Home → Transform data → Edit parameters →
   DataFolder**, enter your `...\powerbi\data\` path (keep the trailing `\`), then **Apply
   changes**.
5. Click **Refresh**. Every page fills with January 2024 data.

### If Desktop refuses to open the project

- **"Unable to open" / format not supported:** go to **File → Options and settings →
  Options → Preview features** and turn on *Power BI Project (.pbip) save option*, *Store
  semantic model using TMDL format* and *Store reports using enhanced metadata format
  (PBIR)*. Restart Desktop and open the file again. Recent Desktop versions have these on
  by default.
- **A visual shows an error:** select it and re-add the field from the Data pane. Report
  files are validated against Microsoft's schemas in CI, but the field-well (role) names
  of each visual type can only be checked by Desktop itself.
- **Refresh error about a file path:** the DataFolder parameter (step 4) is wrong or lacks
  the trailing backslash.

## What's in the report

| Page | Shows |
|---|---|
| **Overview** | KPI cards (subway ridership, taxi trips, subway share, average fare, OMNY adoption, revenue), daily subway vs taxi combo chart, weekday patterns, borough slicer |
| **Boroughs** | Subway vs taxi by borough, borough summary table, subway share over time per borough |
| **Weather impact** | Rain uplift on taxi demand and change in subway ridership, demand by weather condition, hourly profile in wet vs dry hours |
| **Stations & zones** | Busiest subway stations, busiest taxi pickup zones, zone table with revenue and tip % |
| **Pipeline health** | Ingestion runs and records, data quality failure rate and failing rules, platform cost |

The platform-cost card is empty here: costs are only collected on a real AWS + Databricks
deployment.

## Semantic model

Star schema, 11 tables, 27 measures in display folders (Demand, Trends, Weather,
Stations, Zones, Pipeline):

```
dim_date ─┬─< fct_daily_mobility_by_borough >── dim_borough ─┬─< dim_taxi_zone ──< fct_taxi_trips_daily
          ├─< fct_mobility_hourly_citywide                    └─< dim_subway_station ──< fct_subway_ridership_daily
          ├─< fct_subway_ridership_daily
          └─< fct_taxi_trips_daily
```

- `dim_date` is marked as the date table, so time-intelligence measures such as 7-day
  averages work. Auto date/time is off.
- Implicit measures are discouraged: report visuals use the explicit DAX measures defined
  in the model. Key columns are hidden.
- All relationships are many-to-one and single-direction.
- Every measure and column comes from code (`build_pbip.py`), which reads the exported
  data schema, so the model's columns always match the data.

## Make it yours (refine in Desktop)

The generated report is a solid starting point. These are worth doing by hand in Desktop,
and they make good screenshots for the main README:

1. **Title and navigation:** add a text box header and a page navigator (Insert →
   Buttons → Navigator → Page navigator).
2. **Map:** add an Azure Maps visual on *Stations & zones* using
   `dim_subway_station[latitude]`/`[longitude]` sized by *Station Ridership*. Map visuals
   may need to be enabled by your tenant admin when published.
3. **Formatting:** data labels on the bar charts, and conditional formatting on the zone
   table (*Avg Tip %*).
4. **Screenshots:** File → Export → PDF, or take screenshots of each page for the
   repository README.

Once you start editing in Desktop, Desktop becomes the source of truth: save as `.pbip`
and commit the changes. Re-running `build_pbip.py` regenerates both folders and would
overwrite manual edits, so do that only for model changes you also make in the script.

## Regenerate after pipeline changes

```
scripts/build_powerbi_data.sh      # or: GitHub → Actions → powerbi-data → Run workflow
python powerbi/build_pbip.py
python powerbi/validate_pbip.py    # pip install jsonschema certifi
```

## Production: connect to Databricks instead of CSV

On a real deployment the same model points at the `mobility.gold` schema in Unity Catalog:

1. In each table's Power Query, replace the CSV source with **Azure Databricks** (works for
   AWS workspaces): server hostname and HTTP path from Terraform's `sql_warehouse_http_path`
   output, catalog `mobility`, schema `gold`.
2. Use **Import** for the dimensions and daily tables. If you add the hourly zone or
   station facts, use incremental refresh (`RangeStart`/`RangeEnd` on the timestamp,
   refreshing the last 7 days to cover dbt's 3-day late-data lookback).
3. Publish, and set the service principal credentials. The Airflow task `refresh_powerbi`
   (`src/mobility/publish/powerbi.py`) then refreshes the dataset after every successful
   `dbt build`.
