"""Load bronze Parquet files into Snowflake RAW.BINANCE_KLINES.

For each month: upload the files to the internal stage (PUT), then replace that
month in the table (DELETE + COPY INTO) inside one transaction, so re-runs
never duplicate rows.
"""
import argparse
import os

import snowflake.connector
from cryptography.hazmat.primitives import serialization

BRONZE = "/home/jovyan/work/data/bronze/binance_klines"
STAGE = "@CRYPTO.RAW.BRONZE_STAGE/binance_klines"
TABLE = "CRYPTO.RAW.BINANCE_KLINES"

COPY_SQL = """
COPY INTO {table} (
    open_time_raw, open, high, low, close, volume, close_time_raw,
    quote_volume, trade_count, taker_buy_base_volume, taker_buy_quote_volume,
    open_time, close_time, symbol, kline_interval,
    _source_file, _ingested_at, _stage_file, _loaded_at
)
FROM (
    SELECT
        $1:open_time_raw::NUMBER(38,0),
        $1:open::NUMBER(38,8),
        $1:high::NUMBER(38,8),
        $1:low::NUMBER(38,8),
        $1:close::NUMBER(38,8),
        $1:volume::NUMBER(38,8),
        $1:close_time_raw::NUMBER(38,0),
        $1:quote_volume::NUMBER(38,8),
        $1:trade_count::NUMBER(38,0),
        $1:taker_buy_base_volume::NUMBER(38,8),
        $1:taker_buy_quote_volume::NUMBER(38,8),
        $1:open_time::TIMESTAMP_NTZ,
        $1:close_time::TIMESTAMP_NTZ,
        $1:symbol::VARCHAR,
        $1:interval::VARCHAR,
        $1:_source_file::VARCHAR,
        $1:_ingested_at::TIMESTAMP_NTZ,
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
    FROM {stage_path}
)
FILE_FORMAT = (FORMAT_NAME = 'CRYPTO.RAW.FF_PARQUET')
FORCE = TRUE
"""

def load_private_key(path: str) -> bytes:
    """Read the PEM key and return it in the DER format the connector expects."""
    with open(path, "rb") as f:
        key = serialization.load_pem_private_key(f.read(), password=None)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

def connect():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        authenticator="SNOWFLAKE_JWT",
        private_key=load_private_key(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        role="LOADER",
        warehouse="WH_DEV",
        database="CRYPTO",
        schema="RAW",
        session_parameters={"TIMEZONE": "UTC"},
    )


def load_month(cur, symbol: str, interval: str, month: str) -> None:
    local_dir = f"{BRONZE}/symbol={symbol}/interval={interval}/month={month}"
    stage_path = f"{STAGE}/{symbol}/{interval}/{month}/"

    # 1. Files: clear this month's folder in the stage, then upload the Parquet files
    cur.execute(f"REMOVE {stage_path}")
    cur.execute(f"PUT 'file://{local_dir}/*.parquet' {stage_path} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

    # 2. Data: replace this month in the table, all or nothing
    cur.execute("BEGIN")
    try:
        cur.execute(
            f"DELETE FROM {TABLE} WHERE symbol = %s AND kline_interval = %s "
            "AND TO_CHAR(open_time, 'YYYY-MM') = %s",
            (symbol, interval, month),
        )
        cur.execute(COPY_SQL.format(table=TABLE, stage_path=stage_path))
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise

    cur.execute(
        f"SELECT COUNT(*) FROM {TABLE} WHERE symbol = %s AND kline_interval = %s "
        "AND TO_CHAR(open_time, 'YYYY-MM') = %s",
        (symbol, interval, month),
    )
    print(f"{month}: {cur.fetchone()[0]} rows in {TABLE}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--interval", default="1m")
    parser.add_argument("--months", nargs="+", required=True)
    args = parser.parse_args()

    with connect() as conn, conn.cursor() as cur:
        for month in args.months:
            load_month(cur, args.symbol, args.interval, month)


if __name__ == "__main__":
    main()