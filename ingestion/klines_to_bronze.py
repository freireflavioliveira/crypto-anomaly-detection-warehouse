"""Load Binance kline CSVs from the landing zone into the bronze layer as Parquet.

Bronze = faithful copy of the source with explicit types and lineage metadata.
No business rules here: those live in dbt.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType

DATA = "/home/jovyan/work/data"
PRICE = DecimalType(38, 8)

SCHEMA = StructType([
    StructField("open_time_raw", LongType()),
    StructField("open", PRICE),
    StructField("high", PRICE),
    StructField("low", PRICE),
    StructField("close", PRICE),
    StructField("volume", PRICE),
    StructField("close_time_raw", LongType()),
    StructField("quote_volume", PRICE),
    StructField("trade_count", LongType()),
    StructField("taker_buy_base_volume", PRICE),
    StructField("taker_buy_quote_volume", PRICE),
    StructField("ignore", StringType()),
])


def to_timestamp(col_name: str):
    """Binance moved from milliseconds (13 digits) to microseconds (16 digits)."""
    digits = F.length(F.col(col_name).cast("string"))
    return (F.when(digits == 16, F.expr(f"timestamp_micros({col_name})"))
             .otherwise(F.expr(f"timestamp_millis({col_name})")))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--interval", default="1m")
    parser.add_argument("--months", nargs="+", required=True)
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("klines-to-bronze")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
             .getOrCreate())

    src = f"{DATA}/landing/binance/klines/symbol={args.symbol}/interval={args.interval}"
    paths = [f"{src}/{args.symbol}-{args.interval}-{m}.csv" for m in args.months]
    dest = f"{DATA}/bronze/binance_klines/symbol={args.symbol}/interval={args.interval}"

    df = (spark.read.csv(paths, schema=SCHEMA, header=False, mode="FAILFAST")
          .drop("ignore")
          .withColumn("open_time", to_timestamp("open_time_raw"))
          .withColumn("close_time", to_timestamp("close_time_raw"))
          .withColumn("symbol", F.lit(args.symbol))
          .withColumn("interval", F.lit(args.interval))
          .withColumn("_source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("month", F.date_format("open_time", "yyyy-MM")))

    df.write.mode("overwrite").partitionBy("month").parquet(dest)

    spark.read.parquet(dest).groupBy("month").count().orderBy("month").show()
    spark.stop()


if __name__ == "__main__":
    main()