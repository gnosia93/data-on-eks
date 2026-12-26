"""Lab B: Ray Data 배치 추론.

  1. curated/taxi 에서 샘플을 뽑아 XGBoost 요금 예측 모델 학습 (Ray task, worker 에서 실행)
  2. 모델을 S3 에 저장                               -> models/fare_xgb/<run_id>/model.json
  3. 전체 운행 데이터에 대해 분산 배치 추론 (actor pool) -> predictions/fare/<run_id>/
  4. 품질 지표 계산 후 S3 에 저장                     -> metrics/fare/<run_id>.json
     (Airflow 가 이 파일을 읽어 품질 게이트를 건다)
"""

import argparse
import sys
import os
import json
import time

import boto3
import numpy as np
import pandas as pd
import ray

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from job_runner import run  # noqa: E402

FEATURES = [
    "trip_distance",
    "trip_duration_min",
    "pickup_hour",
    "pickup_dow",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
]
TARGET = "fare_amount"


@ray.remote(num_cpus=8)
def train_model(df: pd.DataFrame) -> tuple[bytes, dict]:
    """head 노드(num-cpus=0)가 아니라 CPU worker 위에서 학습한다."""
    import xgboost as xgb

    rng = np.random.default_rng(42)
    mask = rng.random(len(df)) < 0.8
    train, val = df[mask], df[~mask]

    dtrain = xgb.DMatrix(train[FEATURES], label=train[TARGET])
    dval = xgb.DMatrix(val[FEATURES], label=val[TARGET])

    start = time.time()
    booster = xgb.train(
        {"objective": "reg:squarederror", "max_depth": 8, "eta": 0.1, "tree_method": "hist", "nthread": 8},
        dtrain,
        num_boost_round=300,
        evals=[(dval, "val")],
        early_stopping_rounds=20,
        verbose_eval=50,
    )
    pred = booster.predict(dval)
    metrics = {
        "train_rows": int(len(train)),
        "val_rows": int(len(val)),
        "val_mae": float(np.mean(np.abs(pred - val[TARGET].to_numpy()))),
        "val_rmse": float(np.sqrt(np.mean((pred - val[TARGET].to_numpy()) ** 2))),
        "best_iteration": int(booster.best_iteration),
        "train_seconds": round(time.time() - start, 1),
    }
    return bytes(booster.save_raw(raw_format="json")), metrics


class FarePredictor:
    """actor 마다 한 번만 모델을 S3 에서 받아 메모리에 올리고 배치를 계속 처리한다."""

    def __init__(self, bucket: str, model_key: str):
        import xgboost as xgb

        raw = boto3.client("s3").get_object(Bucket=bucket, Key=model_key)["Body"].read()
        self.booster = xgb.Booster()
        self.booster.load_model(bytearray(raw))
        self.xgb = xgb

    def __call__(self, df: pd.DataFrame) -> pd.DataFrame:
        pred = self.booster.predict(self.xgb.DMatrix(df[FEATURES]))
        out = df[["pickup_ts", "PULocationID", "DOLocationID", "trip_distance", TARGET]].copy()
        out["predicted_fare"] = pred.astype("float64")
        out["abs_error"] = (out["predicted_fare"] - out[TARGET]).abs()
        return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--sample-fraction", type=float, default=0.1)
    parser.add_argument("--predictors", type=int, default=8, help="추론 actor 개수")
    args = parser.parse_args()

    base = f"s3://{args.bucket}"
    model_key = f"models/fare_xgb/{args.run_id}/model.json"
    pred_prefix = f"predictions/fare/{args.run_id}"
    metrics_key = f"metrics/fare/{args.run_id}.json"
    s3 = boto3.client("s3")

    ray.init()
    print("cluster resources:", ray.cluster_resources())

    trips = ray.data.read_parquet(f"{base}/curated/taxi/", columns=FEATURES + [TARGET, "pickup_ts"])

    # 1) 학습
    sample = trips.random_sample(args.sample_fraction, seed=7).select_columns(FEATURES + [TARGET]).to_pandas()
    print(f"training sample rows: {len(sample):,}")
    model_bytes, train_metrics = ray.get(train_model.remote(sample))
    print("train metrics:", train_metrics)

    # 2) 모델 저장
    s3.put_object(Bucket=args.bucket, Key=model_key, Body=model_bytes)
    print(f"model saved: s3://{args.bucket}/{model_key}")

    # 3) 분산 배치 추론
    start = time.time()
    # 블록 수가 actor 수보다 적으면 일부 actor 는 놀게 된다 → actor 수의 4배로 블록을 나눈다
    predictions = trips.repartition(args.predictors * 4).map_batches(
        FarePredictor,
        fn_constructor_kwargs={"bucket": args.bucket, "model_key": model_key},
        batch_format="pandas",
        batch_size=20_000,
        concurrency=args.predictors,
        num_cpus=2,
    ).materialize()
    predictions.write_parquet(f"{base}/{pred_prefix}/")
    infer_seconds = round(time.time() - start, 1)

    # 4) 품질 지표
    rows = predictions.count()
    metrics = {
        "run_id": args.run_id,
        "model_uri": f"s3://{args.bucket}/{model_key}",
        "predicted_rows": rows,
        "mae": float(predictions.mean("abs_error")),
        "inference_seconds": infer_seconds,
        "rows_per_second": round(rows / max(infer_seconds, 1e-6)),
        "train": train_metrics,
    }
    s3.put_object(
        Bucket=args.bucket,
        Key=metrics_key,
        Body=json.dumps(metrics, indent=2).encode(),
        ContentType="application/json",
    )
    print("=" * 60)
    print(json.dumps(metrics, indent=2))
    print("=" * 60)
    print(predictions.stats())


if __name__ == "__main__":
    run(main)
