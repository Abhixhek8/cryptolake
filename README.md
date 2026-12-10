# CryptoLake: an end-to-end ELT pipeline on real market data

Python · DuckDB · dbt · Airflow · Parquet · S3/MinIO · Docker · GitHub Actions

Ingests **daily crypto market data from four free public APIs**, lands it in a partitioned raw lake,
loads it idempotently into a warehouse, models it with **dbt** (star schema, incremental facts, SCD2
snapshot, 58 data tests), gates it with data-quality checks, orchestrates it with **Airflow**, and
publishes **Parquet marts + an analytics report**. A pack of 8 analyst SQL queries sits on top.

Inspired by [`blopezrodas/crypto-elt-pipeline`](https://github.com/blopezrodas/crypto-elt-pipeline)
(CoinGecko → S3 → Snowflake → dbt → Airflow), but extended into a more complete portfolio piece:
four sources instead of one, incremental loads with watermarks, a data-quality gate, an operational
metadata layer, an SCD2 snapshot, tests at every level, CI, and a zero-cost warehouse so anyone can
clone and run it.

## Data sources (all real, free, no API key)

| Source | What | Used for |
|---|---|---|
| [Binance public market data](https://data-api.binance.vision) | Daily OHLCV candles, 10 coins since 2021 | core fact table (~21k rows) |
| [CoinGecko](https://www.coingecko.com/en/api) | Market cap, rank, supply, ATH snapshot | `dim_coin` + SCD2 rank history |
| [alternative.me](https://alternative.me/crypto/fear-and-greed-index/) | Fear & Greed index (0-100) | sentiment analysis |
| [Frankfurter](https://frankfurter.dev) (ECB) | USD→INR / EUR rates | multi-currency prices, ASOF join |

> `data-api.binance.vision` is Binance's market-data-only host and works from regions where
> `api.binance.com` is geo-blocked. Override any base URL via env vars (see `.env.example`).

## Quick start

```bash
pip install -r requirements.txt

make live        # real data: Binance + CoinGecko + alternative.me + Frankfurter
make demo        # offline run on SYNTHETIC data (no internet), same code path
make test        # 24 tests incl. a full end-to-end dbt run
open data/reports/report.html
```

First live run backfills from `CL_START_DATE` (default 2021-01-01). Every later run only fetches what's new.

> **Honest status.** The pipeline, dbt project, tests and report are verified end to end on
> synthetic data that mimics each API's exact response format. The *live* API calls follow each
> provider's documented request/response format, but were **not** executed by me (my build sandbox
> blocked outbound API traffic), so your first `make live` is the real integration test. If a
> provider changed its response, the failure will be loud: extractors raise on error payloads and
> the quality gate stops the run before dbt. Docker files and the Airflow DAG: the DAG was
> parse-validated with Airflow 3.4 but not executed under a scheduler; `docker-compose.yml` was not built.

## What's inside

```
src/cryptolake/   extract/ (4 sources)  http.py  bronze.py  load.py  quality.py  pipeline.py  report.py  synthetic.py
dbt/              staging → intermediate → marts, seed, snapshot, macros, generic + singular tests
dags/             cryptolake_daily.py (Airflow, dynamic task mapping)
sql/analysis/     8 analyst queries (window fns, gaps-and-islands, PIVOT, percentiles, ...)
tests/            24 pytest tests (unit + e2e)        docs/   architecture + interview guide
docker/, docker-compose.yml, .github/workflows/ci.yml, Makefile
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the diagram and design decisions, and
[docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md) for talking points.

## Data-engineering topics covered (and where)

| Topic | Where |
|---|---|
| REST ingestion: pagination, retries, exponential backoff, `429`/`Retry-After` | `http.py`, `extract/binance.py` |
| Incremental extraction with watermarks, self-healing overlap | `extract/*.py`, `load.get_watermarks` |
| Data lake zoning (bronze/raw/silver/gold), partitioning by ingest date, atomic writes | `bronze.py`, `docs/ARCHITECTURE.md` |
| S3 / MinIO object storage (boto3) | `bronze.py`, `docker-compose.yml` |
| Idempotent, transactional loads + audit log | `load.py`, `ops.load_log` |
| ELT, schema-on-read raw layer, lineage columns (`_source_file`, `_ingested_at`) | `load.py` |
| Dimensional modelling: star schema, surrogate keys, grain | `marts/dim_*.sql`, `fct_daily_prices.sql` |
| Incremental models (`delete+insert`, look-back for late data) | `fct_daily_prices.sql` |
| **SCD Type 2** via dbt snapshots | `snapshots/snap_coin_markets.sql` |
| dbt: sources + freshness, seeds, macros, custom generic tests, singular tests, docs | `dbt/` |
| Data quality: pre-transform gate + dbt tests + severities (error vs warn) | `quality.py`, `dbt/tests/` |
| Orchestration: DAG design, dynamic task mapping, retries, `max_active_runs` | `dags/cryptolake_daily.py` |
| Observability: run history, DQ result history, structured logging | `ops.pipeline_runs`, `ops.dq_results` |
| Columnar formats: Parquet export (serving zone) | `pipeline.step_export_gold` |
| Testing: unit, integration, e2e, fixtures, failure-injection | `tests/` |
| CI (GitHub Actions), Docker, env-based config | `.github/`, `docker/`, `config.py` |
| SQL (analyst side): CTEs, window functions, `QUALIFY`, gaps-and-islands, `PIVOT`, `ROLLUP`, ASOF join, percentiles, correlation, z-scores | `sql/analysis/`, `marts/` |
| Analytics/BI: indicators (SMA, Bollinger, RSI, volatility, drawdown), correlation, sentiment study, seasonality | `fct_daily_metrics.sql`, `report.py` |

## Running the pieces

```bash
python -m cryptolake run --mode live          # whole pipeline
python -m cryptolake runs                     # recent runs
python -m cryptolake dq                       # latest data-quality results
make sql                                      # run all analyst queries
make dbt-docs                                 # dbt docs + lineage graph on :8080
docker compose up airflow                     # Airflow UI on :8080 (untested, see status)
docker compose --profile run up pipeline      # one-shot run mirroring bronze to MinIO
```

## Results to look at after your first live run

`data/reports/report.html` (indicators, trend, drawdown, correlation, sentiment buckets, monthly
seasonality) and `data/gold/*.parquet`. Treat the sentiment and seasonality findings as
exploratory statistics, not trading advice.

## License

MIT.
