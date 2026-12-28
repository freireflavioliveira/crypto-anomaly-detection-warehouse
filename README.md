# Crypto Anomaly Detection Warehouse

End-to-end data warehouse for minute-level crypto market data: PySpark ingestion, Snowflake medallion layers,
dbt models and tests, and statistical anomaly detection with smoothed boxplot (IQR) bands.

![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

![Pipeline architecture](docs/images/architecture.png)

---

## What it does

- **Ingests** four months of BTC/USDT 1-minute candles (175,680 rows) from Binance public data, verifying every file
- **Lands** the data in layers: raw files → typed Parquet (bronze) → Snowflake → dbt staging, intermediate and marts
- **Learns the daily rhythm** of each metric by comparing every 5-minute bucket with the same time slot over the
  previous 30 days
- **Flags spikes and drops** in two severity levels (attention and critical), above and below the normal band
- **Delivers a star schema** ready for BI, with tests at every layer and every rule exposed as a parameter

## How it works

Each step can be re-run safely: it replaces its own output instead of appending to it.

<table>
<tr>
<td width="25%" valign="top">

**1 · Landing**<br/>
<sub>Python</sub>

Downloads one file per month and checks it against Binance's SHA-256 checksum.
</td>
<td width="25%" valign="top">

**2 · Bronze**<br/>
<sub>PySpark in Docker</sub>

Explicit schema, exact decimals, lineage columns, Parquet partitioned by month.
</td>
<td width="25%" valign="top">

**3 · Raw**<br/>
<sub>Snowflake connector</sub>

Replaces one month at a time inside a transaction, as a key-pair service user.
</td>
<td width="25%" valign="top">

**4 · Staging**<br/>
<sub>dbt</sub>

Renames columns, builds a surrogate key and removes duplicates.
</td>
</tr>
<tr>
<td valign="top">

**5 · Intermediate**<br/>
<sub>dbt SQL + Python model</sub>

5-minute buckets, same-slot baseline (D-N to D-1), quartiles smoothed in Snowflake.
</td>
<td valign="top">

**6 · Marts**<br/>
<sub>dbt</sub>

Star schema: limits per time slot, measured values and status.
</td>
<td valign="top">

**7 · Calibration**<br/>
<sub>Jupyter · pandas · Plotly</sub>

Tests parameters in seconds and checks that it agrees with dbt.
</td>
<td valign="top">

**8 · BI**<br/>
<sub>Power BI (roadmap)</sub>

Bands and measured values on one chart, plus an alert list.
</td>
</tr>
</table>

➡️ **Step-by-step execution flow, with inputs, outputs and commands: [docs/pipeline-flow.md](docs/pipeline-flow.md)**

### Example output

![Monitoring example: trade count on 2026-11-30](docs/images/monitoring_example.png)

*Trade count of BTC/USDT on 2026-11-30, in 5-minute buckets. Green: normal zone. Amber: attention zones.
Beyond the red dashed lines: critical zones. Each time slot is compared with the same slot over the previous 30 days.*

---

## Contents

- [Why this project](#why-this-project)
- [Stack and repository structure](#stack-and-repository-structure)
- [Data source and profiling](#data-source-and-profiling)
- [Pipeline layers](#pipeline-layers)
- [Anomaly detection method](#anomaly-detection-method)
- [Data model](#data-model)
- [Data quality](#data-quality)
- [First results and calibration](#first-results-and-calibration)
- [How to run](#how-to-run)
- [Design decisions](#design-decisions)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)

---

## Why this project

Operational metrics (transactions, sign-ups, trades) follow a daily rhythm. A fixed threshold either misses real
problems at quiet hours or fires all the time at busy hours. This project monitors each metric **against its own
history at the same time of day**, flags spikes and drops in two severity levels, and exposes everything in a star
schema ready for BI tools.

Crypto market data was chosen because it is public, minute-level and full of real events. The same pipeline applies
to any time-stamped business metric.

## Stack and repository structure

| Layer | Tool | Output |
|---|---|---|
| Ingestion | Python + PySpark in Docker | Landing files and bronze Parquet |
| Warehouse | Snowflake (X-Small warehouse, 60 s auto-suspend) | `CRYPTO.RAW.BINANCE_KLINES` |
| Transformation | dbt Core (`dbt-snowflake`), SQL and one Python model | Staging, intermediate and mart schemas |
| Calibration | Jupyter notebook (pandas, statsmodels, Plotly) | Parameter scenarios and charts |

### Repository structure

```
├── docker-compose.yml            # Spark + Jupyter container (scoped, least-privilege mounts)
├── Dockerfile                    # image with the Snowflake connector, dbt and analysis libraries
├── .env.example                  # required environment variables, no secrets
├── ingestion/
│   ├── download_klines.py        # landing: idempotent monthly download with checksum
│   ├── klines_to_bronze.py       # bronze: PySpark job, explicit schema, Parquet by month
│   └── load_bronze_to_snowflake.py  # RAW: PUT + DELETE/COPY INTO per month, in one transaction
├── snowflake/
│   ├── 01_setup.sql              # warehouse, database, roles, service user
│   └── 02_raw_objects.sql        # file format, internal stage, raw table
├── dbt/
│   ├── models/staging/           # stg_binance__klines
│   ├── models/intermediate/      # buckets, long format, baseline, smoothed baseline (Python)
│   ├── models/marts/             # dim_date, dim_time_slot, dim_metric, fct_metric_bands, fct_metric_values
│   ├── macros/validate_vars.sql  # parameter validation before every run
│   └── tests/                    # singular tests
├── notebooks/
│   ├── 01_explore_klines.ipynb   # source profiling
│   └── 02_calibrate_anomaly_params.ipynb  # calibration sandbox
├── docs/
│   ├── pipeline-flow.md          # step-by-step execution flow
│   └── images/
```

## Data source and profiling

[Binance public market data](https://data.binance.vision/): spot klines (candles) for **BTCUSDT at 1-minute
granularity**, August to November 2026. Each row summarises every trade of one minute: open, high, low, close,
base volume, quote volume (USDT), number of trades and taker-buy volume.

| Check | Result |
|---|---|
| Rows | 175,680 (one per minute) |
| Missing minutes | None: every month starts at 00:00 on day 1 and ends at 23:59 on the last day |
| Duplicate `open_time` | None |
| Header | None (the first line is data) |
| Timestamp unit | Microseconds (16 digits); older files use milliseconds, both are handled |

## Pipeline layers

The full step-by-step description of every layer is in [docs/pipeline-flow.md](docs/pipeline-flow.md).

## Anomaly detection method

1. **Buckets**: the day is split into blocks of `bucket_minutes` (default 5): `[14:00, 14:05)`, `[14:05, 14:10)`...
2. **Metrics**: `trade_count` and `quote_volume` (sums), `bucket_return` (close of the bucket / close of the previous bucket − 1).
3. **Baseline**: each bucket is compared with **the same time slot over the previous N days** (D-N to D-1). The
   evaluated day never enters its own baseline.
4. **Boxplot**: from those N values, Q1, median, Q3 and IQR.
5. **Smoothing**: the quartiles are smoothed along the time of day (LOWESS by default), treating the day as
   circular (23:55 is a neighbour of 00:00). Limits are then derived from the smoothed quartiles, so they never cross.
6. **Limits and floors**:

| Status | Rule |
|---|---|
| `critical_below` | value < Q1 − `k_critical` × IQR |
| `attention_below` | value < Q1 − `k_attention` × IQR |
| `normal` | between the two attention limits |
| `attention_above` | value > Q3 + `k_attention` × IQR |
| `critical_above` | value > Q3 + `k_critical` × IQR |
| `no_baseline` | fewer than N days of history |

   For metrics that cannot be negative, lower limits have a floor: limit = max(calculated, floor).

### Parameters (dbt vars)

All parameters live in `dbt/dbt_project.yml` and can be overridden at run time, for example
`dbt build --vars "{lookback_days: 60, smoothing_method: gaussian}"`. Invalid values stop the run before any model is
built (`macros/validate_vars.sql`).

| Variable | Default | Meaning |
|---|---|---|
| `bucket_minutes` | 5 | Bucket size; must divide 1440. Changing it changes the grain and requires `--full-refresh` |
| `lookback_days` | 30 | Baseline window |
| `k_attention` / `k_critical` | 1.5 / 2.5 | Distance from the box, in IQRs, where each zone starts |
| `smoothing_method` | `lowess` | `none`, `moving_average`, `gaussian`, `savgol` or `lowess` |
| `smoothing_window` | 6 | Neighbours on each side (moving average, gaussian, savgol) |
| `lowess_frac` | 0.10 | Share of the day used by each local fit (LOWESS) |
| `metric_floors` | 3 / 2 | Floors for the attention / critical lower limits of count metrics |

![Smoothing methods compared](docs/images/smoothing_comparison.png)

*The same day with every smoothing method. Without smoothing (top left), limits are jagged because each slot is
estimated separately.*

## Data model

A star schema with two facts sharing conformed dimensions, so one date, time and metric filter applies to both
facts in a BI tool.

| Table | Grain | Content |
|---|---|---|
| `fct_metric_bands` | symbol, metric, date, time slot | Smoothed quartiles and the four limits |
| `fct_metric_values` | symbol, metric, bucket | Measured value, hour, minute and status |
| `dim_date` | date | Year, month, weekday, weekend flag |
| `dim_time_slot` | time slot | Generated from `bucket_minutes` (288 rows for 5-minute buckets), so the axis is complete even if data is missing |
| `dim_metric` | metric | Label and unit |

## Data quality

| Where | Check |
|---|---|
| Landing | SHA-256 checksum of every file |
| Bronze | `FAILFAST` schema parsing; idempotent re-runs verified (same counts) |
| Raw | Reconciliation of row counts per month against bronze; timestamp check (`open_time` = raw value converted) |
| dbt sources | Freshness on `_loaded_at` |
| dbt staging | `unique` + `not_null` on the surrogate key (grain), `accepted_values` on the interval |
| dbt marts | `unique_combination_of_columns` on every fact (grain), `accepted_values` on status, `relationships` to all dimensions |
| dbt singular test | Limits must always be ordered: lower critical ≤ lower attention ≤ upper attention ≤ upper critical |
| Notebook | The pandas implementation must agree with dbt's `fct_metric_values` |

## First results and calibration

Share of evaluated 5-minute buckets per zone, August to November 2026, with the default parameters:

| Metric | Attention | Critical | Lower side |
|---|---|---|---|
| `trade_count` | 3.75% | 3.64% | 0% |
| `quote_volume` | 3.28% | 4.86% | 0% |
| `bucket_return` | 5.88% | 3.04% | 4.41% |

What this shows:

- The baseline learns the daily rhythm: the volume peak around the US market open (about 14:30 UTC) is inside the
  normal band instead of being flagged every day.
- **Critical alerts are too frequent** for an alerting system (the target is around 1%). Crypto volume has heavy
  tails, and the default k values come from a less volatile business metric.
- **The lower side of volume metrics never fires**: the distribution is very skewed, the calculated lower limit is
  negative and falls back to the floor, so only a drop to zero would be detected.

The calibration notebook (`notebooks/02_calibrate_anomaly_params.ipynb`) compares windows, k values and smoothing
methods on the same period. The next calibration step is in the roadmap: a log transform for volume metrics.

## How to run

**Prerequisites:** Docker Desktop, Git, a Snowflake account (the 30-day trial is enough).

```bash
# 1. Clone and configure
git clone https://github.com/freireflavioliveira/crypto-anomaly-detection-warehouse.git
cd crypto-anomaly-detection-warehouse
cp .env.example .env          # then fill in your own values

# 2. Key pair for the Snowflake service user (never committed: .secrets/ is git-ignored)
mkdir -p .secrets
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out .secrets/rsa_key.p8 -nocrypt
openssl rsa -in .secrets/rsa_key.p8 -pubout -out .secrets/rsa_key.pub
```

3. In Snowflake, run `snowflake/01_setup.sql` (as `ACCOUNTADMIN`), register the public key with
   `ALTER USER SVC_PIPELINE SET RSA_PUBLIC_KEY = '...'`, then run `snowflake/02_raw_objects.sql`.

```bash
# 4. Build and start the container
docker compose up -d --build

# 5. Landing, bronze and raw
docker compose exec spark python work/ingestion/download_klines.py --months 2026-08 2026-09 2026-10 2026-11
docker compose exec spark spark-submit work/ingestion/klines_to_bronze.py --months 2026-08 2026-09 2026-10 2026-11
docker compose exec spark python work/ingestion/load_bronze_to_snowflake.py --months 2026-08 2026-09 2026-10 2026-11

# 6. dbt
docker compose exec -w /home/jovyan/work/dbt spark dbt deps
docker compose exec -w /home/jovyan/work/dbt spark dbt build
```

7. Open Jupyter at http://localhost:8888 (token from `.env`) and run the calibration notebook.

Every step is idempotent: running it again replaces the same months instead of duplicating data.

## Design decisions

| Decision | Why |
|---|---|
| Bronze written by Spark to Parquet, then loaded into Snowflake | Mirrors a Spark → object storage → warehouse architecture and keeps a replayable copy of the source |
| Separate `LOADER` and `TRANSFORMER` roles | dbt can read raw data but never change it |
| Key-pair service user | No passwords; the pipeline never uses a personal login |
| Boxplot (IQR) instead of mean and standard deviation | Quartiles are robust to the spikes they are meant to detect |
| Same-slot baseline, D-N to D-1 | Respects the daily rhythm and never lets a day hide its own anomaly |
| Smoothing on quartiles, limits derived afterwards | Smoother bands with limits that can never cross |
| Long format for metrics | One detection logic for every metric; adding a metric is one `union all` |
| Generated `dim_time_slot` | Complete time axis even when buckets are missing |
| Parameters as dbt vars, validated on run start | Tunable without touching SQL, safe against invalid values |

## Known limitations

- **Single rolling baseline**: weekdays and weekends share the same baseline, so weekends may show more
  `attention_below` on volume.
- **Volume skew**: the lower limits of volume metrics fall back to the floor (see results).
- **Recurring spikes and smoothing**: if a metric has a spike at the same time every day, strong smoothing flattens
  it and turns routine into alerts. The smoothing method is a parameter for this reason.
- **Full rebuilds**: models are rebuilt in full on every run; fine for months of data, not for years.

## Roadmap

- [ ] **Log transform** for `trade_count` and `quote_volume` before the boxplot, to make the distribution symmetric
      and detect real drops, not only zero
- [ ] **Power BI dashboard** on the star schema (bands and measured value per day, alert list)
- [ ] Per-metric parameters (window, k, smoothing), chosen with the calibration notebook
- [ ] Weekday-aware baseline as an option, compared per metric
- [ ] Group consecutive critical buckets into **incidents** (start, end, peak)
- [ ] **Alert notifications** to Slack or email when a value crosses the critical limits
- [ ] Incremental models (`merge` with a lookback window) and orchestration (Airflow or Prefect)
- [ ] Incremental ingestion from the Binance REST API (pagination, retries with backoff)
- [ ] CI with GitHub Actions (`dbt build` on changed models, slim CI)
- [ ] More symbols (ETH, SOL)

---

**Author:** Flávio Freire · [LinkedIn](https://www.linkedin.com/in/flavio-freire-51848b94/)

Market data: [Binance public data](https://github.com/binance/binance-public-data).
