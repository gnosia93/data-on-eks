"""[Lab A] Ray Data 분산 처리: 운행 피처 + 존/시간대 수요 집계 (CPU 전용, ML 없음).

schedule=[TAXI_CURATED] → taxi_etl 이 curated 데이터를 갱신하면 자동 실행된다.
(수동으로 Trigger 해도 된다.)

  ray_zone_features (RayJob: head 1 + CPU worker 4)
        │  features/taxi_trips/<run_id>/, features/zone_hourly/<run_id>/
        ▼
  check_outputs
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, get_current_context, task

from include.config import MACROS, TAXI_CURATED, TAXI_FEATURES, cfg, safe_id
from include.rayjob_operator import RayJobOperator, worker_group


@dag(
    dag_id="taxi_ray_features",
    schedule=[TAXI_CURATED],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    user_defined_macros=MACROS,
    tags=["workshop", "ray", "lab-a"],
    doc_md=__doc__,
)
def taxi_ray_features():
    ray_zone_features = RayJobOperator(
        task_id="ray_zone_features",
        job_name="zone-features",
        namespace=cfg.RAY_NAMESPACE,
        image=cfg.RAY_IMAGE,
        entrypoint=(
            "python /home/ray/pipelines/features/zone_demand_features.py "
            "--bucket {{ cfg.BUCKET }} --run-id {{ safe_id(run_id) }}"
        ),
        worker_groups=[worker_group("cpu", replicas=4, cpu=8, memory="32Gi")],
        env_vars={"AWS_REGION": cfg.AWS_REGION},
        outlets=[TAXI_FEATURES],
    )

    @task
    def check_outputs() -> dict:
        from include.s3_utils import count_objects

        run = safe_id(get_current_context()["run_id"])
        result = {
            "taxi_trips_files": count_objects(cfg.BUCKET, f"features/taxi_trips/{run}/"),
            "zone_hourly_files": count_objects(cfg.BUCKET, f"features/zone_hourly/{run}/"),
        }
        print(result)
        if not all(result.values()):
            raise ValueError(f"Ray 잡 출력이 비어 있다: {result}")
        return result

    ray_zone_features >> check_outputs()


taxi_ray_features()
