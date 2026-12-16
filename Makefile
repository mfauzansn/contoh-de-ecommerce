# Semua perintah memakai virtualenv lokal .venv; tidak perlu `source .venv/bin/activate`.
# Butuh Python 3.12 (dbt belum mendukung 3.14). Bisa ditimpa: make setup PYTHON=/path/ke/python3.12

PYTHON ?= $(shell command -v python3.12 2>/dev/null || echo python3)
VENV   := .venv
BIN    := $(VENV)/bin
UNTIL  ?= 28

export ECOMMERCE_DATA_DIR ?= $(CURDIR)/data
export DUCKDB_PATH        ?= $(ECOMMERCE_DATA_DIR)/warehouse.duckdb
export DAGSTER_HOME       ?= $(CURDIR)/.dagster_home

DBT := cd dbt_project && ../$(BIN)/dbt

.PHONY: help setup data run ingest dbt-build test lint format status dashboard dagster-ui docs clean reset

help:
	@echo "make setup      buat .venv dan pasang dependensi"
	@echo "make data       tulis drop harian rekaan hari ke-1..UNTIL (default $(UNTIL))"
	@echo "make run        jalankan job Dagster: ingest drop baru + dbt build"
	@echo "make test       ruff + pytest + dbt test"
	@echo "make status     watermark, jumlah baris raw dan mart"
	@echo "make dashboard  buka dashboard Streamlit (port 8501)"
	@echo "make dagster-ui buka UI Dagster (port 3000)"
	@echo "make docs       dbt docs generate + serve (port 8080)"
	@echo "make reset      hapus data dan warehouse"
	@echo ""
	@echo "Simulasi hari berikutnya: make data UNTIL=29 && make run"

setup:
	@$(PYTHON) -c 'import sys; v=sys.version_info[:2]; assert (3,12) <= v < (3,14), f"Butuh Python 3.12/3.13, dapat {v[0]}.{v[1]}. Coba: make setup PYTHON=python3.12"'
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --quiet --upgrade pip
	$(BIN)/pip install --quiet -r requirements.txt
	$(BIN)/pip install --quiet --no-deps -e .
	@mkdir -p $(DAGSTER_HOME)
	@echo "setup selesai"

data:
	$(BIN)/python -m ecommerce_pipeline.generator --until $(UNTIL)

# Manifest dbt dibutuhkan Dagster saat memuat definisi, jadi `dbt parse` dulu.
run:
	@mkdir -p $(DAGSTER_HOME)
	$(DBT) parse --profiles-dir . --quiet
	$(BIN)/dagster job execute -m ecommerce_pipeline.definitions -j marketplace_daily
	@$(BIN)/python -m ecommerce_pipeline.status

# Jalur tanpa Dagster, berguna untuk debugging.
ingest:
	$(BIN)/python -m ecommerce_pipeline.ingest

dbt-build:
	$(DBT) build --profiles-dir .

lint:
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .

format:
	$(BIN)/ruff format .
	$(BIN)/ruff check --fix .

test: lint
	$(DBT) parse --profiles-dir . --quiet
	$(BIN)/pytest
	$(DBT) test --profiles-dir .

status:
	@$(BIN)/python -m ecommerce_pipeline.status

dashboard:
	$(BIN)/streamlit run dashboard/app.py

dagster-ui:
	@mkdir -p $(DAGSTER_HOME)
	$(BIN)/dagster dev

docs:
	$(DBT) docs generate --profiles-dir .
	$(DBT) docs serve --profiles-dir . --port 8080

reset:
	rm -rf $(ECOMMERCE_DATA_DIR) $(DAGSTER_HOME)

clean: reset
	rm -rf $(VENV) dbt_project/target dbt_project/logs .pytest_cache .ruff_cache
