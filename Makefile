.PHONY: help install test lint fmt up up-lineage down ingest bronze silver gold pipeline e2e docs tf-plan bundle-validate clean

PY ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
DBT ?= $(BIN)/dbt
export MOBILITY_DATA_DIR ?= $(CURDIR)/data
export LAKE_ROOT ?= $(CURDIR)/data/lake

help:  ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

install:  ## Create venv with Spark, dbt and dev tools (needs Java 17+)
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -e ".[spark,dev]" "dbt-spark[session]>=1.9,<2" "dbt-core>=1.9,<2"
	cd dbt && ../$(DBT) deps

test:  ## Unit tests (Spark tests are skipped automatically without Java)
	$(BIN)/pytest -q

lint:  ## Ruff lint
	$(BIN)/ruff check src tests airflow jobs

fmt:
	$(BIN)/ruff check --fix src tests airflow jobs && $(BIN)/ruff format src tests airflow jobs

export AIRFLOW_UID ?= $(shell id -u)

up:  ## Start Airflow locally (http://localhost:8080)
	mkdir -p data
	docker compose up -d --build

up-lineage:  ## Start Airflow + Marquez lineage UI (http://localhost:3000)
	mkdir -p data
	AIRFLOW_OPENLINEAGE_DISABLED=false OPENLINEAGE_URL=http://marquez:5000 \
	AIRFLOW_OPENLINEAGE_TRANSPORT='{"type":"http","url":"http://marquez:5000"}' \
	docker compose --profile lineage up -d --build

down:
	docker compose --profile lineage down

# ---- run the pipeline without Airflow ----------------------------------------------
ingest:  ## Pull new data from all sources into the raw zone
	$(BIN)/mobility ingest all

bronze:  ## Raw files -> bronze Delta tables
	$(BIN)/mobility bronze --source all

silver:  ## Bronze -> silver (quality checks + MERGE)
	$(BIN)/mobility silver --source all

gold:  ## dbt seeds, models and tests
	cd dbt && ../$(DBT) build --target local --profiles-dir .

pipeline: ingest bronze silver gold  ## Full end-to-end run

e2e:  ## End-to-end test on a real data slice, with idempotency + incremental checks
	PATH=$(CURDIR)/$(BIN):$$PATH DBT=$(CURDIR)/$(DBT) PYTHON=$(CURDIR)/$(BIN)/python bash scripts/e2e.sh

docs:  ## dbt docs with lineage graph (http://localhost:8081)
	cd dbt && ../$(DBT) docs generate --target local --profiles-dir . && ../$(DBT) docs serve --port 8081 --profiles-dir .

tf-plan:  ## Terraform plan for AWS + Databricks
	cd infra/terraform && terraform init && terraform plan

bundle-validate:  ## Validate the Databricks asset bundle
	databricks bundle validate -t dev

clean:
	rm -rf data/warehouse data/metastore_db dbt/target dbt/dbt_packages spark-warehouse derby.log
