"""[Lab C] GPU 임베딩 파이프라인: IMDB 리뷰 적재 → Spark 정제/청크 분할 → Ray Data GPU 임베딩.

  ingest_imdb_raw     (Airflow 태스크 파드)            raw/imdb/{train,test}.parquet
        ▼
  spark_chunk_reviews (SparkApplication)               curated/imdb_chunks/   ──► REVIEWS_CHUNKS
        ▼
  ray_gpu_embeddings  (RayJob: CPU head + GPU worker N) embeddings/imdb/<run_id>/ ──► REVIEWS_EMBEDDINGS
        ▼
  show_search_demo    (검색 데모 결과 출력)
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import Param, dag, get_current_context, task

from include.config import IMDB_URLS, MACROS, REVIEWS_CHUNKS, REVIEWS_EMBEDDINGS, cfg, safe_id
from include.rayjob_operator import RayJobOperator, worker_group

NUM_GPU_WORKERS = 4


@dag(
    dag_id="reviews_embedding",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    user_defined_macros=MACROS,
    params={
        "chunk_words": Param(200, type="integer", minimum=50, maximum=500),
        "overlap": Param(40, type="integer", minimum=0, maximum=200),
        "model": Param("BAAI/bge-base-en-v1.5", type="string", description="sentence-transformers 모델"),
    },
    tags=["workshop", "spark", "ray", "gpu", "lab-c"],
    doc_md=__doc__,
)
def reviews_embedding():
    @task
    def ingest_imdb_raw() -> list[str]:
        from include.s3_utils import copy_url_to_s3

        return [copy_url_to_s3(url, cfg.BUCKET, f"raw/imdb/{split}.parquet") for split, url in IMDB_URLS.items()]

    spark_chunk_reviews = SparkKubernetesOperator(
        task_id="spark_chunk_reviews",
        namespace=cfg.SPARK_NAMESPACE,
        application_file="spark_apps/reviews_clean.yaml",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        delete_on_termination=True,
        outlets=[REVIEWS_CHUNKS],
    )

    ray_gpu_embeddings = RayJobOperator(
        task_id="ray_gpu_embeddings",
        job_name="imdb-embed",
        namespace=cfg.RAY_NAMESPACE,
        image=cfg.RAY_IMAGE,  # head / submitter 는 CPU 이미지
        entrypoint=(
            "python /home/ray/pipelines/embeddings/embed_reviews.py "
            "--bucket {{ cfg.BUCKET }} --run-id {{ safe_id(run_id) }} "
            f"--model {{{{ params.model }}}} --num-gpus {NUM_GPU_WORKERS}"
        ),
        worker_groups=[
            worker_group(
                "gpu",
                replicas=NUM_GPU_WORKERS,
                cpu=6,
                memory="24Gi",
                gpu=1,
                image=cfg.RAY_GPU_IMAGE,
            )
        ],
        env_vars={"AWS_REGION": cfg.AWS_REGION},
        outlets=[REVIEWS_EMBEDDINGS],
    )

    @task
    def show_search_demo() -> dict:
        from include.s3_utils import read_json

        summary = read_json(cfg.BUCKET, f"metrics/embeddings/{safe_id(get_current_context()['run_id'])}.json")
        print(f"model={summary['model']} dim={summary['embedding_dim']} chunks={summary['chunks']:,} "
              f"gpus={summary['gpus']} -> {summary['chunks_per_second']:,} chunks/s")
        for query, hits in summary["search_demo"].items():
            print(f"\nQ: {query}")
            for h in hits:
                print(f"  [{h['score']:.3f}] ({h['sentiment']}) {h['text'][:160]}")
        return {k: v for k, v in summary.items() if k != "search_demo"}

    ingest_imdb_raw() >> spark_chunk_reviews >> ray_gpu_embeddings >> show_search_demo()


reviews_embedding()
