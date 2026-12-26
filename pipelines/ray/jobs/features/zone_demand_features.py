"""Lab A: Ray Data 분산 처리 (ML 없이 피처 엔지니어링).

Spark 가 만든 curated/taxi 를 읽어
  1. trip 단위 파생 피처 계산 (map_batches, pandas)       -> features/taxi_trips/<run_id>/
  2. (픽업 존, 시간대) 단위 수요 집계 (groupby + aggregate) -> features/zone_hourly/<run_id>/
를 만든다.
"""

import argparse
import sys
import os

import numpy as np
import pandas as pd
import ray

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from job_runner import run  # noqa: E402
from ray.data.aggregate import Count, Mean, Sum

TIME_OF_DAY_BINS = [-1, 5, 10, 15, 19, 23]
TIME_OF_DAY_LABELS = ["night", "morning", "midday", "evening", "late"]


def add_trip_features(df: pd.DataFrame) -> pd.DataFrame:
    for col in ["pu_borough", "pu_zone", "do_borough", "do_zone"]:
        df[col] = df[col].fillna("Unknown")
    hours = df["trip_duration_min"] / 60.0
    df["avg_speed_mph"] = np.where(hours > 0, df["trip_distance"] / hours, 0.0)
    df["fare_per_mile"] = np.where(df["trip_distance"] > 0, df["fare_amount"] / df["trip_distance"], 0.0)
    df["tip_pct"] = np.where(df["fare_amount"] > 0, df["tip_amount"] / df["fare_amount"], 0.0)
    df["is_weekend"] = df["pickup_dow"].isin([1, 7])  # Spark dayofweek: 1=일, 7=토
    df["is_airport_trip"] = df["pu_zone"].str.contains("Airport") | df["do_zone"].str.contains("Airport")
    df["time_of_day"] = pd.cut(df["pickup_hour"], bins=TIME_OF_DAY_BINS, labels=TIME_OF_DAY_LABELS).astype(str)
    # 비정상 속도 (GPS 오류 등) 제거
    return df[df["avg_speed_mph"] <= 80]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    base = f"s3://{args.bucket}"
    ray.init()
    print("cluster resources:", ray.cluster_resources())

    trips = ray.data.read_parquet(f"{base}/curated/taxi/")
    features = trips.map_batches(add_trip_features, batch_format="pandas", batch_size=50_000).materialize()

    features.write_parquet(f"{base}/features/taxi_trips/{args.run_id}/")

    zone_hourly = features.groupby(["PULocationID", "pu_borough", "pu_zone", "pickup_hour"]).aggregate(
        Count(alias_name="trips"),
        Sum("total_amount", alias_name="revenue"),
        Mean("fare_amount", alias_name="avg_fare"),
        Mean("tip_pct", alias_name="avg_tip_pct"),
        Mean("avg_speed_mph", alias_name="avg_speed_mph"),
        Mean("trip_duration_min", alias_name="avg_duration_min"),
    )
    zone_hourly = zone_hourly.materialize()
    zone_hourly.write_parquet(f"{base}/features/zone_hourly/{args.run_id}/")

    print("=" * 80)
    print(f"trip features rows : {features.count():,}")
    print(f"zone-hour rows     : {zone_hourly.count():,}")
    print("Top 10 busiest (zone, hour):")
    for r in zone_hourly.sort("trips", descending=True).take(10):
        print(
            f"  {r['pu_borough']:<10} {str(r['pu_zone'])[:35]:<35} {r['pickup_hour']:>2}h"
            f"  trips={r['trips']:>8,}  avg_fare=${r['avg_fare']:.2f}  tip={r['avg_tip_pct']:.1%}"
        )
    print("=" * 80)
    print(features.stats())


if __name__ == "__main__":
    run(main)
