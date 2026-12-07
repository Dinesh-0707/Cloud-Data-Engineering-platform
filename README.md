# NYC Mobility Lakehouse

**[Live dashboard](https://dinesh-0707.github.io/portfolio/nyc-mobility/)** · **[dbt docs & lineage graph](https://dinesh-0707.github.io/portfolio/nyc-mobility/dbt-docs/)** · **[Power BI project](powerbi/)** · [Portfolio write-up](https://dinesh-0707.github.io/portfolio/#/project/nyc-mobility-lakehouse)

[![ci](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/ci.yml)
[![e2e](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/e2e.yml/badge.svg)](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/e2e.yml)
[![docker](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/docker.yml/badge.svg)](https://github.com/Dinesh-0707/Cloud-Data-Engineering-platform/actions/workflows/docker.yml)

![Live dashboard](docs/dashboard.png)

A production-style cloud data platform. It ingests **NYC subway ridership, taxi trips and
weather**, processes them through **Bronze → Silver → Gold** layers on **AWS S3 + Databricks
(Delta Lake)**, models analytics tables with **dbt**, orchestrates everything with **Airflow**,
and serves the results to **Power BI**.

The analysis question: *how do New Yorkers split between subway and taxi, by borough and hour,
and how much does the weather move that split?*

| Data source | Type | Volume | Ingestion |
|---|---|---|---|
| [MTA Subway Hourly Ridership](https://data.ny.gov/Transportation/MTA-Subway-Hourly-Ridership-2020-2024/wujg-7c2s) | REST API (Socrata) | ~70k rows/day, ~25M rows/year | incremental by watermark, paginated |
| [NYC TLC Yellow Taxi Trips](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | monthly Parquet files | ~3M trips/month, ~40M/year | batch, publication-aware |
| [Open-Meteo Historical Weather](https://open-meteo.com/en/docs/historical-weather-api) | REST API | hourly | incremental by date window |
| TLC Taxi Zone Lookup | CSV reference file | 265 rows | full refresh |

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[MTA Socrata API]
        A2[Open-Meteo API]
        A3[TLC Parquet files<br/>CloudFront]
    end

    subgraph Airflow["Airflow (orchestration, retries, alerts)"]
        I[Python ingestion<br/>watermarks · retries · lineage]
    end

    subgraph S3["AWS S3 data lake"]
        R[(raw/<br/>immutable source files)]
    end

    subgraph DBX["Databricks · Unity Catalog · Delta Lake"]
        B[(bronze<br/>Auto Loader, append-only)]
        S[(silver<br/>typed · deduped · DQ · MERGE)]
        Q[(silver.*_quarantine)]
        G[(gold<br/>dbt star schema)]
        O[(ops<br/>runs · DQ results · cost)]
    end

    PBI[Power BI<br/>via serverless SQL warehouse]
    M[Marquez<br/>OpenLineage]

    A1 & A2 & A3 --> I --> R
    R -- PySpark streaming<br/>availableNow --> B
    B -- PySpark foreachBatch --> S
    S -. failed rules .-> Q
    S -- dbt incremental merge --> G
    G --> PBI
    I & B & S & G -. lineage .-> M
    I & S -. metrics .-> O --> PBI
```

### How it maps to the brief

| Requirement | Implementation |
|---|---|
| Ingest from APIs and batch files | [`ingestion/mta_ridership.py`](src/mobility/ingestion/mta_ridership.py) (paginated API), [`weather.py`](src/mobility/ingestion/weather.py) (API), [`tlc_batch.py`](src/mobility/ingestion/tlc_batch.py) (streams 50 MB Parquet files to S3 with multipart upload) |
| Raw data in a cloud data lake | S3 bucket provisioned in [`infra/terraform/s3.tf`](infra/terraform/s3.tf): versioning, encryption, TLS-only, lifecycle tiering of `raw/` |
| Bronze / Silver / Gold | [`spark/bronze.py`](src/mobility/spark/bronze.py), [`spark/silver.py`](src/mobility/spark/silver.py), [`dbt/models/marts`](dbt/models/marts) |
| PySpark transformations | typed casts, array explode (weather), deterministic trip IDs, window dedupe, Delta MERGE |
| dbt analytical models | star schema: 4 dims, 4 facts, 3 ops reports, seeds, 40+ tests, exposure for the Power BI dashboard |
| Airflow orchestration | [`airflow/dags/nyc_mobility_pipeline.py`](airflow/dags/nyc_mobility_pipeline.py) (daily) + weekly maintenance DAG |
| Data quality | row-level rules with quarantine and a batch failure threshold ([`quality/`](src/mobility/quality)), dbt tests, source freshness, reconciliation and volume-anomaly tests |
| Power BI | ready-to-open Power BI project in [`powerbi/`](powerbi): star-schema semantic model (TMDL) with 27 DAX measures, 5 report pages (PBIR), and real January 2024 gold data. Validated in CI against Microsoft's schemas and Tabular Object Model; refreshed by Airflow after `dbt build` |
| **Incremental processing** | ingestion watermarks → Auto Loader / file-stream checkpoints → Delta change stream + MERGE → dbt incremental merge with a late-data lookback |
| **Automated retries** | HTTP backoff with jitter + Retry-After; Airflow exponential retries; Databricks task retries |
| **Logging** | structured JSON logs carrying `run_id`, durations and row counts ([`logging_utils.py`](src/mobility/logging_utils.py)); run manifests → `ops.ingestion_runs` |
| **Data lineage** | OpenLineage from ingestion (custom emitter), Spark (listener), Airflow (provider) and dbt into Marquez; dbt docs graph down to the exposure |
| **Cost monitoring** | AWS Cost Explorer + Databricks `system.billing` → `ops.cost_daily`, month-end forecast vs budget with Slack alerts ([`cost/monitor.py`](src/mobility/cost/monitor.py)); AWS Budgets in Terraform |

---

## Engineering decisions

**Incremental end to end, idempotent at every hop.**
- Ingestion keeps an exclusive-upper-bound watermark per source in the lake (`_state/`).
  Landing paths come from the time window, so a retry overwrites the same files instead of
  duplicating them. The watermark only advances once a window has fully landed.
- Bronze uses `readStream … trigger(availableNow=True)`: Airflow schedules it like a batch
  job, the streaming checkpoint provides exactly-once file tracking, and on Databricks the same
  code runs on Auto Loader.
- Silver streams the bronze Delta table and MERGEs on natural keys, so replays are harmless.
  The MERGE condition includes the partitions touched by the batch to prune the target scan.
- dbt facts are `incremental` + `merge` with a 3-day lookback for late rows.

**Quality gates that stop bad data and leave evidence behind.** Every silver micro-batch is
evaluated against declarative rules in a single aggregate pass. Rows failing `error` rules go
to `silver.<table>_quarantine` along with the names of the failed rules. `warn` rules only
count. Per-rule results land in `ops.dq_results`. If more than 10% of a batch fails, the job
raises, so a schema change upstream stops the pipeline instead of silently thinning the data.
Real problems this catches in TLC data: trips dated 2008 inside a 2024 file, drop-off before
pick-up, and negative totals from voided trips.

**Cost awareness built into the design.**
- The DAG short-circuits when no source landed new data, so no cluster is started.
- One job cluster per Databricks job run, shared by every task: spot workers, on-demand driver.
- Gold is served by a serverless SQL warehouse that auto-stops after 10 minutes.
- A cluster policy caps node types and sizes and enforces the cost-allocation tag.
- Raw files tier to S3-IA after 30 days and Glacier IR after 180. A weekly OPTIMIZE/VACUUM keeps
  the small-file count and storage down.
- Spend is collected daily into `ops.cost_daily` and shown in Power BI next to data volume
  (cost per million rows).

**One code path, two runtimes.** The same package runs locally (Spark + delta-spark + Hive
metastore, dbt-spark session) and on Databricks (Unity Catalog, Auto Loader, dbt-databricks).
`MOBILITY_EXECUTION_MODE` switches Airflow between running Spark in the worker and triggering
the jobs defined in the [Databricks Asset Bundle](databricks.yml).

**Timestamps.** All three sources publish NYC local wall-clock time, and Open-Meteo is requested
in `America/New_York`. With the Spark session in UTC the values are stored unshifted, so the
sources join hour to hour without DST errors.

More detail: [docs/architecture.md](docs/architecture.md).

---

## Gold data model

```mermaid
erDiagram
    dim_date ||--o{ fct_daily_mobility_by_borough : date_key
    dim_date ||--o{ fct_taxi_trips_hourly : date_key
    dim_date ||--o{ fct_subway_ridership_hourly : date_key
    dim_date ||--o{ fct_mobility_hourly_citywide : date_key
    dim_borough ||--o{ fct_daily_mobility_by_borough : borough_key
    dim_borough ||--o{ dim_taxi_zone : borough_key
    dim_borough ||--o{ dim_subway_station : borough_key
    dim_taxi_zone ||--o{ fct_taxi_trips_hourly : pu_location_id
    dim_subway_station ||--o{ fct_subway_ridership_hourly : station_complex_id
```

---

## Run it

### Locally, without Airflow (needs Python 3.11+ and Java 17+)

```bash
make install
```

```bash
make pipeline      # ingest -> bronze -> silver -> dbt build
```

```bash
make docs          # dbt docs + lineage graph at http://localhost:8081
```

The first run loads January 2024 onward, a bounded window per run (7 days of subway data,
31 days of weather, 2 months of taxi files). Re-run it to keep catching up.

### Locally, with Airflow (Docker)

```bash
make up            # http://localhost:8080 (admin password in the container logs)
```

```bash
make up-lineage    # adds Marquez: lineage UI at http://localhost:3000
```

Then trigger the `nyc_mobility_lakehouse` DAG.

### On AWS + Databricks

```bash
cd infra/terraform && cp terraform.tfvars.example terraform.tfvars && terraform apply
```

```bash
databricks bundle deploy -t prod --var lake_root=s3://<bucket> --var cluster_policy_id=<id>
```

Point Airflow at it with `MOBILITY_EXECUTION_MODE=databricks`, `LAKE_ROOT`, a
`databricks_default` connection, and the dbt variables in [.env.example](.env.example).

### Tests

```bash
make test   # unit tests: ingestion, retries, watermarks, DQ, cost, lineage; Spark tests need Java
```

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs ruff, pytest with Spark,
`dbt parse`, a DAG import check, and `terraform fmt` + `validate`.

### End-to-end test on real data

```bash
make e2e
```

[`scripts/e2e.sh`](scripts/e2e.sh) runs the whole pipeline on a real slice: 1 day of subway
ridership and 3 days of weather from the live APIs, plus one full TLC month (~3M trips).
[`scripts/e2e_checks.py`](scripts/e2e_checks.py) then asserts:

- **Reconciliation**: gold totals equal silver totals; silver + quarantine ≤ bronze.
- **Quality**: real TLC anomalies are quarantined; no duplicate keys in silver.
- **Idempotency**: re-running bronze and silver with no new data changes nothing.
- **Incremental**: a second day of subway data is added, and a replayed duplicate raw file is
  absorbed by MERGE without creating duplicates.

The [e2e workflow](.github/workflows/e2e.yml) runs this on every push to `main` and weekly,
which catches upstream API or schema changes. It writes the row counts to the job summary.

### Docker smoke test

The [docker workflow](.github/workflows/docker.yml) runs
[`scripts/docker_smoke.sh`](scripts/docker_smoke.sh): `make up`, a wait for Airflow to
report healthy, a check that both DAGs register with no import errors, then a run of the
pipeline DAG through the scheduler. It passes only if every task succeeds, from ingest
through dbt build and its tests.

---

## Repository layout

```
src/mobility/
  ingestion/      API + batch ingestion, watermarks, manifests
  spark/          bronze (Auto Loader / file streams), silver (DQ + MERGE), ops, maintenance
  quality/        declarative rules, Spark evaluator, thresholds
  cost/           AWS + Databricks cost collection and budget forecasting
  publish/        Power BI refresh
  lineage.py      OpenLineage emitter    logging_utils.py  JSON logs
  http_client.py  retries/backoff        storage.py        S3 / local abstraction
dbt/              staging -> intermediate -> marts (core + ops), seeds, tests, exposure
airflow/dags/     daily pipeline + weekly maintenance
databricks/       asset bundle job definitions
infra/terraform/  S3, IAM, Unity Catalog, SQL warehouse, cluster policy, budgets
powerbi/          model, DAX measures, report spec
tests/            unit tests (Spark tests auto-skip without Java)
```
