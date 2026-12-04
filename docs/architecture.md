# Architecture & operations

## Lake layout (S3)

```
s3://nyc-mobility-lake-<env>-<account>/
  raw/
    mta_ridership/<window_start>_<window_end>/part-00000.jsonl   # one file per API page
    weather/<start>_<end>/open_meteo.json                        # untouched API response
    tlc_trips/<service>/<year>/<service>_tripdata_<YYYY-MM>.parquet
    reference/taxi_zones/taxi_zone_lookup.csv
  managed/            # Unity Catalog managed Delta tables: bronze, silver, gold, ops
  _checkpoints/       # Structured Streaming checkpoints (bronze/*, silver/*)
  _schemas/           # Auto Loader schema tracking
  _state/             # ingestion watermarks (one JSON per source)
  _ops/manifests/     # one JSON per ingestion run -> ops.ingestion_runs
```

Raw paths contain no `key=value` segments on purpose. That stops Spark from inferring
partition columns in bronze, where the schema is explicit.

## Layer contracts

| Layer | Owner | Contract |
|---|---|---|
| raw | Python ingestion | byte-for-byte source format, immutable, path is a function of the source window |
| bronze | PySpark | source columns unchanged + `_source_file`, `_file_modified_at`, `_ingested_at`; append-only |
| silver | PySpark | typed, snake_case, deduplicated on natural key, quality rules applied, MERGE-idempotent |
| gold | dbt | star schema at reporting grain, tested, documented, the only layer BI can read |
| ops | pipeline | run manifests, per-rule DQ results, daily cost |

## Incremental processing, hop by hop

| Hop | Mechanism | Replay safety |
|---|---|---|
| source → raw | watermark per source (`_state/`), bounded window per run | same window → same path → overwrite |
| raw → bronze | file stream / Auto Loader, `availableNow`, checkpoint | checkpoint tracks processed files |
| bronze → silver | Delta table stream, `foreachBatch` | `latest_per_key` + MERGE on natural key |
| silver → gold | dbt `incremental` + `merge`, 3-day lookback | unique_key merge |

Backfills: reset a watermark (`_state/<source>.json`) to re-land history. Bronze → silver
upserts it, and `dbt build --full-refresh --select <model>` rebuilds a gold fact when the
backfill is older than the lookback window.

## Failure handling

| Failure | What happens |
|---|---|
| API 429/5xx/timeout | `HttpClient` retries 5× with exponential backoff + jitter, honouring `Retry-After` |
| task still fails | Airflow retries 3–5× with exponential backoff (max 30 min), then `on_failure_callback` → Slack |
| ingestion fails mid-window | watermark not advanced; next try re-lands the same window to the same paths |
| TLC month not yet published | HEAD probe returns 403 → run ends cleanly, retried next day |
| non-Parquet response (error page) | magic-byte check aborts the upload before it lands |
| >10% of a silver batch fails `error` rules | DQ results + quarantine are written, then the batch raises and the DAG run fails |
| spot instance reclaimed | Databricks replaces the worker; task `max_retries: 2` covers driver loss |
| silver source stale | `dbt source freshness` fails before gold is rebuilt |
| gold/silver mismatch | reconciliation test `assert_daily_taxi_trips_match_silver` fails `dbt build` |
| ridership volume drop | `assert_no_large_ridership_gaps` warns (partial load / API gap) |

## Observability

- **Logs**: one JSON object per line with `run_id`, `step`, `status`, `duration_ms`, row counts,
  shipped as-is to CloudWatch / Databricks log delivery.
- **Run history**: `gold.rpt_pipeline_runs` (window, records, bytes, duration per source per run).
- **Data quality**: `gold.rpt_data_quality_daily` (failure rate per rule per day), plus
  quarantine tables for row-level debugging.
- **Lineage**: OpenLineage events from all four producers into Marquez:

  ```
  data.ny.gov/wujg-7c2s ─▶ ingest.mta_ridership ─▶ s3 raw/mta_ridership
      ─▶ bronze.mta_ridership ─▶ silver.subway_ridership_hourly
      ─▶ gold.fct_subway_ridership_hourly ─▶ gold.fct_daily_mobility_by_borough ─▶ Power BI
  ```
- **Cost**: `gold.rpt_platform_cost_daily`, plus a budget check after every run (Slack alert at
  80% forecast or 100% actual) and AWS Budgets as an independent backstop.

## Security

- Private bucket: public access blocked, bucket-owner-enforced ACLs, SSE, TLS-only policy,
  versioning.
- Unity Catalog storage credential → dedicated IAM role (trust limited by Databricks external ID).
- Ingestion uses a least-privilege policy: write access to `raw/`, `_state/` and `_ops/` only.
- Power BI principals get `SELECT` on `gold` only. Credentials come from env vars or connections,
  never the repo.

## Scaling notes

- TLC history (2009–present) is about 1.7B rows. Silver `taxi_trips` is partitioned by month,
  MERGE prunes to the batch's months, and weekly Z-ORDER on `pu_location_id` keeps zone filters fast.
- Gold facts are pre-aggregated to hour × zone or hour × station: ~3M trips/month become ~150k
  rows, which Power BI can Import.
- Adding green / FHV taxis is a config change (`sources.tlc_trips.services`). The `service`
  column already flows through silver and gold.
