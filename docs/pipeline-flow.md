# Pipeline execution flow

Step-by-step description of what runs, in which order, what each step reads and writes, and how it protects the
data. The numbers match the [architecture diagram](images/architecture.png).

← [Back to the README](../README.md)

---

## Overview

| # | Step | Tool | Reads | Writes |
|---|---|---|---|---|
| 1 | Landing | Python | Binance public data (HTTPS) | `data/landing/.../*.zip`, `*.csv` |
| 2 | Bronze | PySpark | Landing CSV | `data/bronze/.../month=YYYY-MM/*.parquet` |
| 3 | Raw | Snowflake connector | Bronze Parquet | `CRYPTO.RAW.BINANCE_KLINES` |
| 4 | Staging | dbt | `RAW.BINANCE_KLINES` | `stg_binance__klines` (view) |
| 5 | Intermediate | dbt (SQL + Python) | Staging | Buckets, long metrics, baseline, smoothed baseline |
| 6 | Marts | dbt | Intermediate | `fct_metric_bands`, `fct_metric_values`, dimensions |
| 7 | Calibration | Jupyter | `INT_METRICS__LONG`, marts | Charts and parameter scenarios |
| 8 | BI | Power BI | Marts | Dashboard (roadmap) |

Steps 1 to 3 run inside the Docker container (`docker compose exec spark ...`). Steps 4 to 6 run with one
`dbt build`, which executes the models in dependency order and tests each one right after it is built.

---

## 1 · Landing: download and verify

**Script:** `ingestion/download_klines.py` · **Run:** `python work/ingestion/download_klines.py --months 2026-08 2026-09`

1. Builds the URL of the monthly file:
   `data.binance.vision/data/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-YYYY-MM.zip`
2. Downloads the zip to a temporary `.part` file and the published `.CHECKSUM` file.
3. Compares the SHA-256 hash of the download with the published one. If they differ, the file is discarded.
4. Renames `.part` to `.zip` only when the check passes, so a half-downloaded file never looks complete.
5. Extracts the CSV next to the zip.

**Output:** `data/landing/binance/klines/symbol=BTCUSDT/interval=1m/`
**Re-runs:** a month that is already downloaded and verified is skipped.

---

## 2 · Bronze: typed Parquet with PySpark

**Script:** `ingestion/klines_to_bronze.py` · **Run:** `spark-submit work/ingestion/klines_to_bronze.py --months 2026-08 2026-09`

1. Reads the CSV with an **explicit schema** (no type guessing) and `mode=FAILFAST`: a row that breaks the contract
   stops the job instead of becoming nulls.
2. Casts prices and volumes to `Decimal(38,8)`: financial values need exact arithmetic.
3. Converts `open_time` from epoch to timestamp, accepting both milliseconds (13 digits, older files) and
   microseconds (16 digits, files from 2025 on). The original value is kept in `open_time_raw`.
4. Adds lineage columns: `_source_file` (which file each row came from) and `_ingested_at` (when).
5. Writes Parquet partitioned by `month`, with **dynamic partition overwrite** (only the months being processed are
   replaced), UTC session timezone and `TIMESTAMP_MICROS`.

**Output:** `data/bronze/binance/klines/symbol=BTCUSDT/interval=1m/month=YYYY-MM/`
**Re-runs:** verified to produce the same row counts.

No business rules here: bronze is a faithful, typed copy of the source.

---

## 3 · Raw: load into Snowflake

**Script:** `ingestion/load_bronze_to_snowflake.py` · **Run:** `python work/ingestion/load_bronze_to_snowflake.py --months 2026-08 2026-09`

Connects as the service user `SVC_PIPELINE` (key-pair authentication, no password) with the `LOADER` role. For
each month:

1. `REMOVE` clears that month's folder in the internal stage `@CRYPTO.RAW.BRONZE_STAGE`.
2. `PUT` uploads the month's Parquet files to the stage.
3. Inside **one transaction**:
   - `DELETE` the month from `BINANCE_KLINES`
   - `COPY INTO` the table from the stage, adding `_stage_file` and `_loaded_at`
   - `COMMIT`, or `ROLLBACK` if anything fails, so the table never holds half a month
4. The session timezone is forced to UTC (the Snowflake default is US Pacific, which would shift dates).

**Checks:** row counts per month match bronze; converted timestamps match the raw values.

Snowflake objects are created once with `snowflake/01_setup.sql` (warehouse, database, roles, service user) and
`snowflake/02_raw_objects.sql` (file format, stage, table).

---

## 4 · Staging

**Model:** `dbt/models/staging/binance/stg_binance__klines.sql` (view)

- Renames columns to clear names (`open` → `open_price`, `volume` → `base_volume`, `kline_interval` → `interval_code`...).
- Builds the surrogate key `kline_id` with `dbt_utils.generate_surrogate_key`.
- Removes duplicates: keeps the latest load of each minute with
  `qualify row_number() over (partition by symbol, interval_code, open_time order by _loaded_at desc) = 1`.

**Source checks:** freshness on `_loaded_at` (warn after 2 days, error after 7).
**Tests:** `unique` and `not_null` on `kline_id`, `accepted_values` on the interval.

---

## 5 · Intermediate

| Model | Materialization | What it does |
|---|---|---|
| `int_klines__buckets` | view | Groups minutes into buckets of `bucket_minutes` with `TIME_SLICE`: sums `trade_count` and `quote_volume`, takes the last close with `MAX_BY`, computes `bucket_return` with `LAG` |
| `int_metrics__long` | view | Turns the three metrics into rows (`union all`), so one detection logic serves all of them |
| `int_baseline__slot` | table | For each day D and time slot, joins the same slot over days D-N to D-1 and computes Q1, median and Q3 with `PERCENTILE_CONT`, plus how many days were available |
| `int_baseline__smoothed` | table, **Python model** | Runs in Snowflake (Snowpark): smooths the quartiles along the time of day with the chosen method, treating the day as circular, and keeps Q1 ≤ median ≤ Q3 |

The Python model reads its parameters from the YAML config (`smoothing_method`, `smoothing_window`, `lowess_frac`),
which receives the dbt vars.

---

## 6 · Marts

| Model | Grain | What it holds |
|---|---|---|
| `fct_metric_bands` | symbol, metric, date, time slot | Smoothed quartiles and the four limits: Q1/Q3 ∓ k × IQR, with floors for count metrics; `is_complete_baseline` |
| `fct_metric_values` | symbol, metric, bucket | Measured value, date, hour, minute and status (`normal`, `attention_above/below`, `critical_above/below`, `no_baseline`) |
| `dim_date` | date | Year, month, weekday, weekend flag |
| `dim_time_slot` | time slot | Generated from `bucket_minutes`, so the time axis is complete |
| `dim_metric` | metric | Label and unit |

**Tests:** grain (`unique_combination_of_columns`), `accepted_values` on status, `relationships` from both facts to
every dimension, and the singular test `assert_monitoring_limits_are_ordered`.

Before any model runs, the macro `validate_vars` (called in `on-run-start`) stops the build if a parameter is
invalid: `bucket_minutes` must divide 1440, `k_critical` must be greater than `k_attention`, and so on.

---

## 7 · Calibration notebook

**Notebook:** `notebooks/02_calibrate_anomaly_params.ipynb`

Reproduces the dbt logic in pandas to test parameters in seconds, without spending warehouse credits:

- interactive Plotly chart of any day and metric (bands, zones and measured value)
- table of scenarios (windows, k values) evaluated on the same period
- comparison of the five smoothing methods
- agreement check against `FCT_METRIC_VALUES`, so the notebook and dbt never drift apart

---

## 8 · BI (roadmap)

The star schema is built for a Power BI dashboard: the two facts share the date, time slot and metric dimensions,
so one set of filters shows the four limits and the measured value on the same axis, plus a list of alerts.

---

← [Back to the README](../README.md)
