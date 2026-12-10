# Interview guide for CryptoLake

## 30-second pitch

"I built an end-to-end ELT pipeline that pulls daily crypto market data from four public APIs,
lands the raw responses in a partitioned lake, loads them idempotently into DuckDB, models them with
dbt into a star schema, gates quality before and after transformation, and orchestrates it with
Airflow. It has incremental extraction with watermarks, an SCD2 snapshot, 58 dbt tests and 24 pytest
tests, and publishes Parquet marts plus an analytics report."

## Resume bullets (fill the brackets after your first live run)

* Built an ELT pipeline (Python, DuckDB, dbt, Airflow) ingesting daily OHLCV, market-cap, sentiment and FX data from 4 public REST APIs (~[N] rows, 10 assets, history since 2021) with pagination, retry/backoff and watermark-based incremental loads.
* Designed a bronze → raw → staging → marts architecture: star schema (2 dimensions, incremental fact table), SCD Type 2 snapshot for market-cap rank history, and Parquet gold exports.
* Implemented a two-stage data-quality framework (pre-transform Python gate + 58 dbt tests incl. custom generic/singular tests) with run-level audit tables (`ops.load_log`, `ops.dq_results`, `ops.pipeline_runs`).
* Orchestrated the pipeline with an Airflow DAG (dynamic task mapping, retries, single-writer concurrency control); containerised with Docker/MinIO and added GitHub Actions CI running 24 unit/e2e tests.
* Wrote SQL analytics (window functions, gaps-and-islands, ASOF joins, ROLLUP/PIVOT, rolling RSI/Bollinger/volatility/drawdown) and generated an automated HTML report.

Only claim what you ran. The Airflow/Docker bullets are fair once you've run them yourself.

## Questions you should be ready for

**Why ELT and not ETL?** Land raw first so transformation logic can change and be replayed without
re-hitting APIs, and so raw data is never lost. The warehouse is good at set-based SQL; dbt gives
versioning, tests, lineage.

**How do you avoid duplicates?** At every hop: extract re-reads one overlap day and staging dedupes
with `QUALIFY row_number()`; load records each file in `ops.load_log` inside a transaction; the fact
table uses `delete+insert` on `(ticker, price_date)` with a 3-day look-back.

**What happens if a run fails halfway / gets re-run?** Bronze files are written atomically and
loaded once; a failed load rolls back the file's rows and its log row together; the next run picks up
where watermarks say. `ops.pipeline_runs` records the failure and the error.

**What does the quality gate check, and why separate from dbt tests?** The gate protects the *raw*
layer from structural garbage (empty feed, missing coins, impossible values, staleness) and stops
before compute is spent. dbt tests protect *modelled* layers (grain, relationships, business rules).
Different failure modes, different places.

**Why is `fct_daily_metrics` a full table but `fct_daily_prices` incremental?** Rolling windows reach
back 200 days, so a correct incremental version needs a bounded look-back; at this size a rebuild
takes milliseconds. I'd switch strategy only when data volume justified the added complexity.

**What's SCD2 here?** CoinGecko only returns *current* rank/market-cap. Snapshotting each run with
the `check` strategy builds `dbt_valid_from/to` history so you can answer "what was the rank last
March?" after the fact.

**Why an ASOF join for FX?** FX exists on business days only; crypto trades 24/7. Weekend prices
need the latest earlier rate. ASOF is the set-based forward-fill; `fx_staleness_days` + a warn test
catches a stalled FX feed.

**Why DuckDB? What changes in Snowflake/BigQuery?** Free, local, columnar, and supports the same
analytic SQL. Moving: swap the dbt adapter, replace a few DuckDB-specific functions, replace the
file-based bronze with S3 + external stage/`COPY INTO`, remove the single-writer workaround.

**How would you scale this 100×?** Partitioned Parquet in object storage, load via external tables /
`COPY`, incremental models only, a warehouse with concurrent writers, Airflow on a real executor,
alerting on DQ failures, and a schema-contract check on the raw layer.

**What would you add next?** Alerting (Slack/email on failure), schema-drift detection, a dbt
`exposures` + BI dashboard, backfill DAG parameters, and Great Expectations or dbt-expectations.

## Be upfront about

* The sentiment/seasonality results are exploratory statistics; correlation ≠ prediction.
* The warehouse is single-node by design; say what would change at scale (above).
* If asked about synthetic mode: it exists so CI and demos run offline; it plugs in at the HTTP layer so the real extractor code is exercised, and its reports are watermarked.
