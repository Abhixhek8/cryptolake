# Architecture

```mermaid
flowchart LR
    subgraph Sources["Public APIs (no keys)"]
        B[Binance klines<br/>daily OHLCV]
        C[CoinGecko markets<br/>rank / mcap / supply]
        F[alternative.me<br/>Fear & Greed]
        X[Frankfurter<br/>USD→INR/EUR]
    end
    subgraph Lake["Bronze - raw JSON lake"]
        J[(ingest_date=YYYY-MM-DD/*.json<br/>envelope: meta + payload)]
        S3[(S3 / MinIO mirror<br/>optional)]
    end
    subgraph WH["DuckDB warehouse"]
        R[raw.*<br/>1:1, VARCHAR prices]
        OPS[ops.load_log<br/>ops.dq_results<br/>ops.pipeline_runs]
        STG[staging.*<br/>typed + deduped views]
        INT[intermediate.*]
        SNAP[snapshots.snap_coin_markets<br/>SCD Type 2]
        M[marts.*<br/>dims, facts, analytics marts]
    end
    G[(gold/*.parquet)]
    REP[report.html]

    B & C & F & X -->|extract.py<br/>retries, pagination,<br/>watermarks| J
    J -.-> S3
    J -->|load.py<br/>idempotent, transactional| R
    R -->|dq gate<br/>quality.py| OPS
    R --> STG --> INT --> M
    STG --> SNAP --> M
    M -->|COPY ... PARQUET| G
    M --> REP
```

Orchestration: `cryptolake_daily` Airflow DAG (dynamic task mapping over the four sources) or the
plain-Python runner `python -m cryptolake run`. Both call the same step functions in
`src/cryptolake/pipeline.py`.

## Layers (medallion naming)

| Layer | Where | Contract |
|---|---|---|
| **Bronze** | `data/bronze/<source>/ingest_date=…/*.json` | Raw API response + metadata (source, request params, ingest timestamp). Immutable, written atomically. Replayable: you can rebuild everything downstream from it. |
| **Raw** | `raw.*` tables | Bronze loaded 1:1; prices stay `VARCHAR` as delivered. Each row carries `_source_file` and `_ingested_at` for lineage. |
| **Silver** | `staging.*`, `intermediate.*` | Cast, renamed, de-duplicated (`QUALIFY row_number()` keeps latest ingestion). Views. |
| **Gold** | `marts.*` + `data/gold/*.parquet` | Star schema (`dim_coin`, `dim_date`, `fct_daily_prices`) + analytics marts. Parquet export = the serving zone for BI/notebooks. |

## Data model

```
dim_coin (coin_key, ticker, name, category, market_cap_rank, ...)   dim_date (date_day, year, quarter, ...)
        \                                                              /
         +-------------- fct_daily_prices (ticker × price_date) -------+
                          |  returns, log returns, range, taker-buy ratio
                          +--> fct_daily_metrics   SMA/BB/RSI/volatility/drawdown/volume z-score
                          +--> mart_market_daily --> mart_sentiment_summary
                          +--> mart_correlation_matrix, mart_monthly_performance
                          +--> mart_prices_fx  (ASOF join to FX)
dim_coin_rank_history  <-- snapshots.snap_coin_markets (SCD2)
```

## Design decisions (and the trade-offs)

* **ELT, not ETL.** Land raw first, transform in the warehouse with SQL. Cheap to re-run when logic changes; raw data is never lost.
* **DuckDB instead of Snowflake/BigQuery.** Zero cost and zero accounts so anyone can run it, and it's a real columnar OLAP engine (window functions, ASOF joins, QUALIFY, PIVOT, Parquet). The dbt layer is portable: swapping the adapter is the only big change (a few DuckDB-specific functions like `arg_max`, `epoch_ms`, `ASOF JOIN` would need translating).
* **Incremental extraction via watermarks.** Per-symbol `max(open_time)` from the warehouse; re-reads the last stored day on purpose so a partial/corrected day heals itself.
* **Only closed candles.** Today's still-forming candle is never ingested (it would make "yesterday's close" change).
* **Idempotency at every hop.** Extract: overlap + dedupe. Load: `ops.load_log` + per-file transaction. Transform: `delete+insert` incremental on a unique key with a 3-day look-back. Re-running any step never duplicates data.
* **Quality in two places.** A Python gate on raw (blocks dbt on structural failures: empty feeds, missing coins, impossible values, staleness) and dbt tests on modelled layers (grain uniqueness, relationships, ranges, OHLC invariants). Gaps in the date series are warnings, not failures: real exchanges have outages.
* **Reads are parallel-safe, writes are not.** DuckDB is single-writer, so extract tasks use read-only connections and the DAG sets `max_active_runs=1`. In a production warehouse this constraint disappears; in an interview it's a good thing to be able to explain.
* **Fact table is incremental; metrics are a full rebuild.** Rolling windows reach back up to 200 days, so recomputing the (small) table each run is simpler and safe. With much larger data you'd recompute only a bounded look-back window.
* **Synthetic mode plugs in at the HTTP layer**, so tests exercise the real pagination/parsing code. Reports from synthetic runs carry a visible warning banner and runs are tagged `mode='synthetic'` in `ops.pipeline_runs`.

## Known limits

* Rank in `dim_coin` is the global CoinGecko rank in live mode (synthetic: rank within the 10 tracked coins).
* The SCD2 snapshot only has history from the day you start running it, because CoinGecko exposes only the current state.
* RSI uses simple (Cutler) averages, not Wilder smoothing, so values differ slightly from charting platforms.
* Fear & Greed starts in Feb 2018; the sentiment study only covers dates where both series overlap.
