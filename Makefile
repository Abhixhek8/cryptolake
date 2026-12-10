PY ?= python3
export PYTHONPATH := src

.PHONY: help setup demo live test test-fast dbt-docs dq runs sql clean

help:            ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

setup:           ## install dependencies
	$(PY) -m pip install -r requirements.txt

demo:            ## offline run on SYNTHETIC data (no internet needed)
	$(PY) -m cryptolake run --mode synthetic

live:            ## run against the real public APIs (Binance, CoinGecko, alternative.me, Frankfurter)
	$(PY) -m cryptolake run --mode live

test:            ## full test suite incl. end-to-end dbt run
	$(PY) -m pytest -q

test-fast:       ## unit tests only
	$(PY) -m pytest -q -m "not e2e"

dq:              ## latest data-quality results
	$(PY) -m cryptolake dq

runs:            ## recent pipeline runs
	$(PY) -m cryptolake runs

sql:             ## run every analyst query in sql/analysis against the warehouse
	@for f in sql/analysis/*.sql; do echo "== $$f"; $(PY) -c "import duckdb,sys; \
	con=duckdb.connect('data/warehouse/cryptolake.duckdb',read_only=True); \
	print(con.execute(open('$$f').read()).fetchdf().to_string(index=False))"; done

dbt-docs:        ## generate + serve dbt docs (lineage graph) on :8080
	DBT_DUCKDB_PATH=$(CURDIR)/data/warehouse/cryptolake.duckdb \
	  $(PY) -m dbt.cli.main docs generate --project-dir dbt --profiles-dir dbt
	DBT_DUCKDB_PATH=$(CURDIR)/data/warehouse/cryptolake.duckdb \
	  $(PY) -m dbt.cli.main docs serve --project-dir dbt --profiles-dir dbt --port 8080

clean:           ## remove generated data
	rm -rf data dbt/target dbt/logs
