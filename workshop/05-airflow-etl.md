# 05. Airflow ETL 파이프라인 (`taxi_etl`)

## 1. DAG 구조

[`pipelines/dags/taxi_etl.py`](../pipelines/dags/taxi_etl.py)

```
ingest_taxi_raw ──► spark_clean_taxi ──► validate_curated
 (@task, Python)    (SparkKubernetesOperator)  (@task, Python)
                         │
                         └─ outlets=[TAXI_CURATED]  ← Asset 갱신 이벤트
```

| 태스크 | 실행 위치 | 하는 일 |
|---|---|---|
| `ingest_taxi_raw` | Airflow 태스크 파드 (airflow ns) | NYC TLC 사이트의 parquet 3개 + 존 CSV 를 S3 로 스트리밍 업로드 (이미 있으면 건너뜀) |
| `spark_clean_taxi` | SparkApplication (spark ns) | [`taxi_clean.yaml`](../pipelines/dags/spark_apps/taxi_clean.yaml) 을 Jinja 렌더링 → 생성 → 완료 대기 → driver 로그 수집 → 삭제 |
| `validate_curated` | Airflow 태스크 파드 | `_SUCCESS` 마커와 parquet 파일 수 확인 |

### SparkKubernetesOperator

```python
SparkKubernetesOperator(
    task_id="spark_clean_taxi",
    namespace="spark",
    application_file="spark_apps/taxi_clean.yaml",   # DAG 폴더 기준 상대 경로, Jinja 템플릿
    kubernetes_conn_id="kubernetes_default",          # in_cluster=true (Helm values 의 env 로 정의)
    get_logs=True,                                    # driver 로그를 Airflow 로그로
    delete_on_termination=True,
    outlets=[TAXI_CURATED],
)
```

YAML 안의 `{{ cfg.SPARK_IMAGE }}`, `{{ cfg.BUCKET }}` 은 DAG 의 `user_defined_macros` 에서 옵니다.

### Asset (데이터 인식 스케줄링)

```python
# include/config.py
TAXI_CURATED = Asset(f"s3://{BUCKET}/curated/taxi/")

# taxi_etl.py        → outlets=[TAXI_CURATED]   (생산자)
# taxi_ray_features  → schedule=[TAXI_CURATED]  (소비자, Lab A)
# taxi_batch_inference → schedule=[TAXI_CURATED] (소비자, Lab B)
```

`spark_clean_taxi` 가 성공하면 Asset 이벤트가 기록되고, 그 Asset 을 schedule 로 가진 **unpause 된** DAG 가 자동으로 실행됩니다.
시간 기반 cron 이 아니라 "데이터가 준비되면 실행"하는 방식입니다.

## 2. 실행

1. Airflow UI → **DAGs** → `taxi_etl` → 토글로 **unpause**
2. 오른쪽 위 **Trigger** (▶) 클릭
3. **Graph** 뷰에서 태스크 진행을 지켜봅니다.

동시에 터미널에서 쿠버네티스 쪽 움직임을 확인합니다.

```bash
kubectl -n airflow get pods -w                 # 태스크마다 파드가 생겼다 사라짐
kubectl -n spark get sparkapplications,pods -w # taxi-clean-xxxxx driver / executor 6개
kubectl get nodeclaims                         # cpu-compute 노드
```

## 3. 결과 확인

- `spark_clean_taxi` 태스크 → **Logs**: driver 출력의 `raw rows / curated rows / dropped ratio`

  ```
  raw rows      : 9,554,778
  curated rows  : 8,441,641
  dropped ratio : 11.65%
  ```
- S3:

```bash
aws s3 ls s3://$DATA_BUCKET/curated/taxi/ | head
aws s3 ls s3://$DATA_BUCKET/curated/taxi/ --recursive --summarize | tail -2
```

- Airflow UI → **Assets** → `s3://.../curated/taxi/` 에 이벤트가 하나 생겼습니다.

## 4. 실습 과제

1. `include/config.py` 의 `TAXI_MONTHS` 에 `"2024-04"` 를 추가하고 fork 에 push 해 보세요.
   30초 뒤 git-sync 로 반영되고, 다시 실행하면 4월 데이터까지 적재, 정제됩니다.
2. `taxi_clean.yaml` 의 `executor.instances` 를 6 에서 2, 12 로 바꿔 실행 시간을 비교해 보세요.
3. 이상치 필터 기준(`fare_amount.between(2.5, 500)`)을 바꾸면 Spark 이미지를 다시 빌드해야 합니다. 왜일까요?
   (힌트: 잡 코드는 이미지 안에 있고, DAG 와 YAML 만 git-sync 됩니다.)

다음: [06. Lab A: Ray Data 분산 처리](06-lab-a-ray-data-processing.md)
