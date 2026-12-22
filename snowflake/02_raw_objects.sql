-- =====================================================================
-- 02_raw_objects.sql: bronze objects (owned by LOADER)
-- =====================================================================
USE ROLE LOADER;
USE WAREHOUSE WH_DEV;
USE SCHEMA CRYPTO.RAW;

CREATE FILE FORMAT IF NOT EXISTS FF_PARQUET
  TYPE = PARQUET
  USE_LOGICAL_TYPE = TRUE;

CREATE STAGE IF NOT EXISTS BRONZE_STAGE
  FILE_FORMAT = FF_PARQUET;

CREATE TABLE IF NOT EXISTS BINANCE_KLINES (
  open_time_raw           NUMBER(38,0),
  open                    NUMBER(38,8),
  high                    NUMBER(38,8),
  low                     NUMBER(38,8),
  close                   NUMBER(38,8),
  volume                  NUMBER(38,8),
  close_time_raw          NUMBER(38,0),
  quote_volume            NUMBER(38,8),
  trade_count             NUMBER(38,0),
  taker_buy_base_volume   NUMBER(38,8),
  taker_buy_quote_volume  NUMBER(38,8),
  open_time               TIMESTAMP_NTZ,
  close_time              TIMESTAMP_NTZ,
  symbol                  VARCHAR,
  kline_interval          VARCHAR,
  _source_file            VARCHAR,
  _ingested_at            TIMESTAMP_NTZ,
  _stage_file             VARCHAR,
  _loaded_at              TIMESTAMP_NTZ
);