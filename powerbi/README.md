# Power BI: NYC Mobility Dashboard

The gold layer is published as Delta tables in Unity Catalog (`mobility.gold`) and served
through a **serverless Databricks SQL warehouse**. That warehouse is created by Terraform,
auto-stops after 10 minutes and is used by both dbt and Power BI.

## 1. Connect

1. Power BI Desktop → **Get data → Azure Databricks** (the connector works for AWS
   workspaces too).
2. Server hostname / HTTP path: the Terraform output `sql_warehouse_http_path` and the workspace host.
3. Authentication:
   - Desktop: personal access token or OAuth.
   - Service: a service principal in the `powerbi-readers` group. Terraform grants that group
     `USE CATALOG` + `USE SCHEMA` + `SELECT` on `gold` and nothing else.
4. Select catalog `mobility`, schema `gold`, and load the tables listed in `measures.dax`.

## 2. Storage mode

| Table | Mode | Why |
|---|---|---|
| `dim_*`, `fct_daily_mobility_by_borough`, `fct_mobility_hourly_citywide`, `rpt_*` | **Import** | small (thousands of rows), fastest visuals |
| `fct_taxi_trips_hourly`, `fct_subway_ridership_hourly` | **Import + incremental refresh** | millions of rows; refresh only the last 7 days |

Incremental refresh:
1. Create `RangeStart` / `RangeEnd` datetime parameters.
2. Filter `pickup_hour` (or `transit_hour`) with `>= RangeStart` and `< RangeEnd`. This filter
   folds to Databricks SQL.
3. Policy: archive 3 years, refresh the last 7 days. The 7 days cover dbt's 3-day
   late-data lookback with margin.

You can switch the two hourly facts to DirectQuery if you need near-real-time data. The
warehouse then serves every visual, and Z-ORDER on date + location keeps those queries fast.

## 3. Model (star schema)

```
dim_date[date_key] 1─* fct_daily_mobility_by_borough[date_key]
dim_date[date_key] 1─* fct_taxi_trips_hourly[date_key]
dim_date[date_key] 1─* fct_subway_ridership_hourly[date_key]
dim_date[date_key] 1─* fct_mobility_hourly_citywide[date_key]
dim_borough[borough_key] 1─* fct_daily_mobility_by_borough[borough_key]
dim_borough[borough_key] 1─* dim_taxi_zone[borough_key]
dim_borough[borough_key] 1─* dim_subway_station[borough_key]
dim_taxi_zone[location_id] 1─* fct_taxi_trips_hourly[pu_location_id]
dim_subway_station[station_complex_id] 1─* fct_subway_ridership_hourly[station_complex_id]
```

Mark `dim_date` as the date table (`date_day`). All relationships are single-direction.

## 4. Report pages

1. **Overview**: KPI cards (Subway Ridership, Taxi Trips, Subway Share %, YoY), a line chart of
   7-day averages, and a borough slicer.
2. **Borough comparison**: stacked bars of subway vs taxi by borough, plus a matrix by month.
3. **Weather impact**: scatter of hourly precipitation vs taxi trips, the Rain Uplift Taxi % card,
   and a breakdown by `day_weather_category`.
4. **Stations & zones**: map of `dim_subway_station` lat/long sized by ridership, and the top
   taxi pickup zones.
5. **Pipeline health**: Hours Since Last Load, DQ Failure Rate %, failures by rule, ingestion
   runs table.
6. **Platform cost**: Platform Cost MTD against budget, and daily cost by platform/service.

## 5. Automated refresh

The Airflow task `refresh_powerbi` calls the Power BI REST API after `dbt build` succeeds
(`src/mobility/publish/powerbi.py`) and waits for the refresh to finish. The dataset is
therefore never refreshed against a half-built gold layer, and a failed refresh fails the DAG run.
