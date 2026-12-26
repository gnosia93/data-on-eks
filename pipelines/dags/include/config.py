"""DAG 공용 설정과 Asset 정의.

값은 Airflow Helm values 의 env 로 주입된다. (platform/airflow/values.yaml)
"""

from __future__ import annotations

import os
import re
from types import SimpleNamespace

from airflow.sdk import Asset

cfg = SimpleNamespace(
    AWS_REGION=os.getenv("AWS_REGION", "us-west-2"),
    BUCKET=os.getenv("DATA_BUCKET", "CHANGE-ME"),
    SPARK_IMAGE=os.getenv("SPARK_IMAGE", "apache/spark:4.3.0"),
    RAY_IMAGE=os.getenv("RAY_IMAGE", "rayproject/ray:2.61.0-py312"),
    RAY_GPU_IMAGE=os.getenv("RAY_GPU_IMAGE", "rayproject/ray:2.61.0-py312-gpu"),
    TAXI_MONTHS=["2024-01", "2024-02", "2024-03"],
    SPARK_NAMESPACE="spark",
    RAY_NAMESPACE="ray",
)

# 원본 데이터 위치
TAXI_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
TAXI_ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
IMDB_URLS = {
    "train": "https://huggingface.co/datasets/stanfordnlp/imdb/resolve/main/plain_text/train-00000-of-00001.parquet",
    "test": "https://huggingface.co/datasets/stanfordnlp/imdb/resolve/main/plain_text/test-00000-of-00001.parquet",
}

# Asset: 어떤 DAG 가 데이터를 "갱신"하면, 그 Asset 을 schedule 로 가진 DAG 가 자동으로 실행된다.
TAXI_CURATED = Asset(f"s3://{cfg.BUCKET}/curated/taxi/")
TAXI_FEATURES = Asset(f"s3://{cfg.BUCKET}/features/zone_hourly/")
FARE_PREDICTIONS = Asset(f"s3://{cfg.BUCKET}/predictions/fare/")
REVIEWS_CHUNKS = Asset(f"s3://{cfg.BUCKET}/curated/imdb_chunks/")
REVIEWS_EMBEDDINGS = Asset(f"s3://{cfg.BUCKET}/embeddings/imdb/")


def safe_id(run_id: str) -> str:
    """Airflow run_id(manual__2025-01-01T00:00:00+00:00 등)를 S3 경로/라벨에 쓸 수 있게 정리."""
    return re.sub(r"[^a-zA-Z0-9_-]+", "-", run_id).strip("-")[-60:]


MACROS = {"cfg": cfg, "safe_id": safe_id}
