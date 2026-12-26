"""NYC Yellow Taxi 원본 데이터를 정제해 curated 레이어로 저장하는 Spark 잡.

raw/taxi/yellow_tripdata_YYYY-MM.parquet  ->  curated/taxi/pickup_date=YYYY-MM-DD/*.parquet

  1. 월별 파일마다 스키마(컬럼 타입)가 조금씩 달라서 파일별로 읽고 타입을 맞춘 뒤 union
  2. 이상치 제거 (요금/거리/승객수/운행시간/기간 밖 데이터)
  3. 파생 컬럼 추가 (운행시간, 픽업 시각/요일)
  4. 택시 존(zone) 룩업 테이블과 broadcast join
  5. pickup_date 로 파티셔닝해서 overwrite (재실행해도 결과가 같다)
"""

import argparse
from datetime import date
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

COLUMNS = {
    "VendorID": "int",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int",
    "trip_distance": "double",
    "PULocationID": "int",
    "DOLocationID": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "tip_amount": "double",
    "total_amount": "double",
}


def month_range(months: list[str]) -> tuple[date, date]:
    first = min(months)
    last = max(months)
    start = date(int(first[:4]), int(first[5:7]), 1)
    y, m = int(last[:4]), int(last[5:7])
    end = date(y + (m == 12), (m % 12) + 1, 1)
    return start, end


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--months", required=True, help="콤마로 구분, 예: 2024-01,2024-02")
    args = parser.parse_args()

    months = [m.strip() for m in args.months.split(",") if m.strip()]
    base = f"s3a://{args.bucket}"

    spark = SparkSession.builder.appName("taxi-clean").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    frames: list[DataFrame] = []
    for month in months:
        df = spark.read.parquet(f"{base}/raw/taxi/yellow_tripdata_{month}.parquet")
        frames.append(df.select([F.col(c).cast(t).alias(c) for c, t in COLUMNS.items()]))
    raw = reduce(DataFrame.unionByName, frames)

    start, end = month_range(months)

    cleaned = (
        raw.withColumnRenamed("tpep_pickup_datetime", "pickup_ts")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_ts")
        .withColumn(
            "trip_duration_min",
            (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0,
        )
        .filter(F.col("pickup_ts") >= F.lit(start.isoformat()).cast("timestamp"))
        .filter(F.col("pickup_ts") < F.lit(end.isoformat()).cast("timestamp"))
        .filter(F.col("fare_amount").between(2.5, 500))
        .filter(F.col("trip_distance").between(0.1, 100))
        .filter(F.col("passenger_count").between(1, 6))
        .filter(F.col("trip_duration_min").between(1, 180))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("pickup_dow", F.dayofweek("pickup_ts"))  # 1=일요일 ... 7=토요일
    )

    zones = (
        spark.read.option("header", True)
        .csv(f"{base}/raw/zones/taxi_zone_lookup.csv")
        .select(
            F.col("LocationID").cast("int").alias("LocationID"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
        )
    )
    pu = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
    )
    do = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
    )

    curated = cleaned.join(F.broadcast(pu), "PULocationID", "left").join(
        F.broadcast(do), "DOLocationID", "left"
    )

    (
        curated.repartition("pickup_date")
        .write.mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(f"{base}/curated/taxi/")
    )

    raw_count = raw.count()
    out_count = spark.read.parquet(f"{base}/curated/taxi/").count()
    print("=" * 60)
    print(f"months        : {months}")
    print(f"raw rows      : {raw_count:,}")
    print(f"curated rows  : {out_count:,}")
    print(f"dropped ratio : {1 - out_count / raw_count:.2%}")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
