"""[모듈 05] NYC Taxi ETL: 원본 적재 → Spark 정제 → 결과 검증.

  ingest_taxi_raw  (Airflow 태스크 파드, Python)
        │  raw/taxi/*.parquet, raw/zones/taxi_zone_lookup.csv
        ▼
  spark_clean_taxi (SparkKubernetesOperator → spark 네임스페이스의 SparkApplication)
        │  curated/taxi/pickup_date=*/   ──►  Asset 갱신: TAXI_CURATED
        ▼
  validate_curated (Airflow 태스크 파드, Python)

TAXI_CURATED Asset 이 갱신되면 taxi_ray_features(Lab A) / taxi_batch_inference(Lab B)
DAG 가 (unpause 되어 있다면) 자동으로 실행된다.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import dag, task

from include.config import MACROS, TAXI_CURATED, TAXI_URL, TAXI_ZONES_URL, cfg


@dag(
    dag_id="taxi_etl",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    user_defined_macros=MACROS,
    tags=["workshop", "spark", "module-05"],
    doc_md=__doc__,
)
def taxi_etl():
    @task
    def ingest_taxi_raw() -> list[str]:
        from include.s3_utils import copy_url_to_s3

        uris = [
            copy_url_to_s3(TAXI_URL.format(month=m), cfg.BUCKET, f"raw/taxi/yellow_tripdata_{m}.parquet")
            for m in cfg.TAXI_MONTHS
        ]
        uris.append(copy_url_to_s3(TAXI_ZONES_URL, cfg.BUCKET, "raw/zones/taxi_zone_lookup.csv"))
        return uris

    spark_clean_taxi = SparkKubernetesOperator(
        task_id="spark_clean_taxi",
        namespace=cfg.SPARK_NAMESPACE,
        application_file="spark_apps/taxi_clean.yaml",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        delete_on_termination=True,
        outlets=[TAXI_CURATED],
    )

    @task
    def validate_curated() -> int:
        from include.s3_utils import count_objects, s3_object_exists

        if not s3_object_exists(cfg.BUCKET, "curated/taxi/_SUCCESS"):
            raise ValueError("curated/taxi/_SUCCESS 가 없다 - Spark 잡 출력이 완료되지 않았다")
        n = count_objects(cfg.BUCKET, "curated/taxi/")
        if n == 0:
            raise ValueError("curated/taxi/ 에 parquet 파일이 없다")
        print(f"curated parquet files: {n}")
        return n

    ingest_taxi_raw() >> spark_clean_taxi >> validate_curated()


taxi_etl()
