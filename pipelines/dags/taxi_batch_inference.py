"""[Lab B] Ray Data 배치 추론: XGBoost 요금 예측 모델 학습 → 전체 데이터 분산 추론 → 품질 게이트.

schedule=[TAXI_CURATED] → taxi_etl 이 curated 데이터를 갱신하면 자동 실행된다.

  ray_train_and_predict (RayJob: head 1 + CPU worker 4)
        │  models/fare_xgb/<run_id>/model.json
        │  predictions/fare/<run_id>/       ──►  Asset 갱신: FARE_PREDICTIONS
        │  metrics/fare/<run_id>.json
        ▼
  quality_gate  (MAE 가 기준치보다 크면 실패)
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import Param, dag, get_current_context, task

from include.config import FARE_PREDICTIONS, MACROS, TAXI_CURATED, cfg, safe_id
from include.rayjob_operator import RayJobOperator, worker_group


@dag(
    dag_id="taxi_batch_inference",
    schedule=[TAXI_CURATED],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    user_defined_macros=MACROS,
    params={
        "sample_fraction": Param(0.1, type="number", minimum=0.01, maximum=1.0, description="학습 샘플 비율"),
        "predictors": Param(8, type="integer", minimum=1, maximum=32, description="추론 actor 개수"),
        "max_mae": Param(3.0, type="number", description="허용 MAE (달러). 넘으면 품질 게이트 실패"),
    },
    tags=["workshop", "ray", "ml", "lab-b"],
    doc_md=__doc__,
)
def taxi_batch_inference():
    ray_train_and_predict = RayJobOperator(
        task_id="ray_train_and_predict",
        job_name="fare-inference",
        namespace=cfg.RAY_NAMESPACE,
        image=cfg.RAY_IMAGE,
        entrypoint=(
            "python /home/ray/pipelines/batch_inference/train_and_predict.py "
            "--bucket {{ cfg.BUCKET }} --run-id {{ safe_id(run_id) }} "
            "--sample-fraction {{ params.sample_fraction }} --predictors {{ params.predictors }}"
        ),
        worker_groups=[worker_group("cpu", replicas=4, cpu=8, memory="32Gi")],
        env_vars={"AWS_REGION": cfg.AWS_REGION},
        outlets=[FARE_PREDICTIONS],
    )

    @task
    def quality_gate() -> dict:
        from include.s3_utils import read_json

        ctx = get_current_context()
        metrics = read_json(cfg.BUCKET, f"metrics/fare/{safe_id(ctx['run_id'])}.json")
        max_mae = float(ctx["params"]["max_mae"])
        print(f"MAE=${metrics['mae']:.3f} (limit ${max_mae:.2f}), rows={metrics['predicted_rows']:,}, "
              f"throughput={metrics['rows_per_second']:,} rows/s")
        if metrics["mae"] > max_mae:
            raise ValueError(f"모델 품질 기준 미달: MAE {metrics['mae']:.3f} > {max_mae}")
        return metrics

    ray_train_and_predict >> quality_gate()


taxi_batch_inference()
