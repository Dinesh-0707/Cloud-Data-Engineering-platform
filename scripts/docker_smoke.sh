#!/usr/bin/env bash
# Smoke test for the local Docker platform, exactly as a user runs it:
#   make up -> Airflow healthy -> DAGs import -> run the pipeline DAG through the scheduler
#   -> every task succeeds (ingest, bronze, silver, dbt build incl. tests, cost report).
# Uses a small data slice and no retries so failures surface fast.
set -euo pipefail
cd "$(dirname "$0")/.."

export MTA_MAX_DAYS_PER_RUN=1 WEATHER_MAX_DAYS_PER_RUN=3 TLC_MAX_MONTHS_PER_RUN=1
export MOBILITY_TASK_RETRIES=0
DAG=nyc_mobility_lakehouse
TIMEOUT_MIN=${TIMEOUT_MIN:-50}

af()   { docker compose exec -T airflow airflow "$@"; }
psql() { docker compose exec -T postgres psql -U airflow -d airflow -tAc "$1"; }

annotate() {  # GitHub annotation (readable without logging in); no-op locally
  [[ -n "${GITHUB_ACTIONS:-}" ]] || return 0
  local msg
  msg=$(printf '%s' "$2" | tail -c 4000 | sed ':a;N;$!ba;s/%/%25/g;s/\r//g;s/\n/%0A/g')
  echo "::error title=docker smoke: $1::$msg"
}

fail() {
  echo "FAILED: $1"; echo "$2"
  annotate "$1" "$2"
  exit 1
}

# ---- 1. make up --------------------------------------------------------------------
echo "::group::make up"
if ! out=$(make up 2>&1); then
  echo "$out"; echo "::endgroup::"
  fail "make up" "$(printf '%s' "$out" | grep -iE "error|failed" | head -20; echo ...; printf '%s' "$out" | tail -40)"
fi
echo "$out" | tail -20; echo "::endgroup::"

# ---- 2. Airflow healthy ------------------------------------------------------------
echo "Waiting for Airflow API server..."
for _ in $(seq 1 60); do
  if curl -fsS http://localhost:8080/api/v2/monitor/health >/dev/null 2>&1; then break; fi
  sleep 10
done
curl -fsS http://localhost:8080/api/v2/monitor/health >/dev/null 2>&1 \
  || fail "Airflow not healthy" "$(docker compose logs --tail 80 airflow 2>&1)"
echo "Airflow is healthy."

# ---- 3. DAGs import ----------------------------------------------------------------
for _ in $(seq 1 30); do  # the DAG processor parses files shortly after start-up
  [[ "$(psql "select count(*) from dag where dag_id like 'nyc_mobility_%'")" == "2" ]] && break
  sleep 10
done
errors=$(psql "select filename || ': ' || stacktrace from import_error" 2>/dev/null || true)
[[ -z "$errors" ]] || fail "DAG import errors" "$errors"
[[ "$(psql "select count(*) from dag where dag_id like 'nyc_mobility_%'")" == "2" ]] \
  || fail "DAGs not registered" "$(af dags list 2>&1 | tail -20)"
echo "Both DAGs registered without import errors."

# ---- 4. run the pipeline through the scheduler -------------------------------------
af dags unpause "$DAG" >/dev/null
af dags trigger "$DAG" >/dev/null
echo "Triggered $DAG; waiting up to ${TIMEOUT_MIN} min..."
deadline=$(( $(date +%s) + TIMEOUT_MIN * 60 ))
while :; do
  active=$(psql "select count(*) from dag_run where dag_id='$DAG' and state in ('queued','running')")
  total=$(psql "select count(*) from dag_run where dag_id='$DAG'")
  [[ "$total" -gt 0 && "$active" == "0" ]] && break
  if (( $(date +%s) > deadline )); then
    fail "DAG run timed out" "$(psql "select task_id, state from task_instance where dag_id='$DAG' order by start_date")"
  fi
  sleep 30
done

echo "::group::task states"
psql "select run_id, task_id, state from task_instance where dag_id='$DAG' order by start_date"
echo "::endgroup::"

# ---- 5. verdict -------------------------------------------------------------------
failed=$(psql "select run_id || '|' || task_id from task_instance
               where dag_id='$DAG' and state in ('failed','upstream_failed')")
if [[ -n "$failed" ]]; then
  report=""
  while IFS='|' read -r run task; do
    [[ -n "$task" ]] || continue
    # Re-run the failed step's command inside the container to capture its real error
    case "$task" in
      bronze.bronze_all)     cmd="mobility bronze --source all" ;;
      silver.silver_*)       cmd="mobility silver --source ${task#silver.silver_}" ;;
      gold.source_freshness) cmd="cd dbt && \$DBT_BIN deps -q && \$DBT_BIN source freshness --target local --profiles-dir ." ;;
      gold.dbt_build*)       cmd="cd dbt && \$DBT_BIN deps -q && \$DBT_BIN build --target local --profiles-dir ." ;;
      cost_report)           cmd="mobility cost-report" ;;
      *)                     cmd="" ;;
    esac
    log="(no re-run command for $task)"
    if [[ -n "$cmd" ]]; then
      log=$(docker compose exec -T airflow bash -c "cd /opt/project && $cmd" 2>&1 || true)
      log="$(printf '%s' "$log" | grep -E "Error|Exception|Caused by|Traceback|denied" \
               | grep -v "^\s*at " | head -15 || true)"$'\n...\n'"$(printf '%s' "$log" | tail -c 1500)"
    fi
    where=$(docker compose exec -T airflow bash -c \
      'id; ls -ld /opt/project /opt/project/data; find /opt/airflow/logs -name "*.log" | head -5' 2>&1 || true)
    sched=$(docker compose logs airflow 2>&1 | grep -F "${task}" | grep -viE "heartbeat|rtif|xcoms" \
              | sed 's/\x1b\[[0-9;]*m//g' | tail -12 || true)
    tis=$(psql "select task_id, state, try_number, to_char(start_date,'HH24:MI:SS'),
                to_char(end_date,'HH24:MI:SS'), coalesce(pool,'') from task_instance
                where dag_id='$DAG' and run_id='$run' order by start_date nulls last" || true)
    log="--- scheduler lines for $task ---"$'\n'"$sched"$'\n--- task instances in run ---\n'"$tis"$'\n--- manual re-run ---\n'"$(printf '%s' "$log" | tail -c 600)"
    report+="### $task ($run)"$'\n'"$log"$'\n'
  done <<< "$failed"
  fail "pipeline tasks failed" "$report"
fi

# At least one run must have done the real work (a second run may short-circuit: no new data)
worked=$(psql "select count(*) from task_instance where dag_id='$DAG'
               and task_id in ('silver.silver_taxi_trips','gold.dbt_build') and state='success'")
[[ "$worked" -ge 2 ]] || fail "pipeline did not process data" \
  "$(psql "select run_id, task_id, state from task_instance where dag_id='$DAG'")"

echo "Docker smoke test passed: make up works and the pipeline DAG ran successfully."
