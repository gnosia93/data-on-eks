# 07. Lab B: 배치 추론 (`taxi_batch_inference`)

**배치 추론**은 학습된 모델로 쌓인 데이터를 한꺼번에 예측하는 작업입니다. 실시간 API 서빙과 달리 정해진 시점에 대량으로 처리하고 결과를 저장합니다.
이 실습에서는 택시 운행 844만 건의 **요금(fare_amount)** 을 XGBoost 로 예측합니다.

## 1. 흐름

[`pipelines/ray/jobs/batch_inference/train_and_predict.py`](../pipelines/ray/jobs/batch_inference/train_and_predict.py)

```
curated/taxi ──random_sample(10%)──► train_model (Ray task, num_cpus=8, worker 에서 실행)
                                          │ XGBoost hist, early stopping
                                          ▼
                              models/fare_xgb/<run>/model.json (S3)
                                          │
curated/taxi ──map_batches(FarePredictor, concurrency=8, num_cpus=2)──► predictions/fare/<run>/
                                          │
                                          ▼
                              metrics/fare/<run>.json  ──► Airflow quality_gate (MAE ≤ max_mae ?)
```

### 왜 클래스(actor)로 추론하나?

```python
class FarePredictor:
    def __init__(self, bucket, model_key):     # actor 당 1번: S3 에서 모델 다운로드 + 로드
        ...
    def __call__(self, df):                    # 배치마다: 예측만
        ...

trips.repartition(32).map_batches(FarePredictor, concurrency=8, num_cpus=2, batch_size=20_000)
```

`repartition` 이 필요한 이유: 블록 하나는 actor 하나가 처리합니다. curated 데이터는 읽으면 블록 4개가 되는데,
그대로 두면 actor 8개 중 4개만 일합니다. actor 수보다 블록을 넉넉하게(4배) 나눠 줍니다.

함수로 넘기면 배치마다 모델을 다시 로드해야 합니다. **클래스로 넘기면 Ray 가 actor 8개를 띄워 모델을 한 번만 올려 두고**
배치를 나눠 줍니다. GPU 모델이라면 이 차이가 훨씬 큽니다. (Lab C)

## 2. DAG

[`pipelines/dags/taxi_batch_inference.py`](../pipelines/dags/taxi_batch_inference.py)

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `sample_fraction` | 0.1 | 학습 샘플 비율 |
| `predictors` | 8 | 추론 actor 수 |
| `max_mae` | 3.0 | 품질 게이트 기준 (달러) |

`quality_gate` 태스크는 Ray 잡이 남긴 `metrics/fare/<run>.json` 을 읽어 MAE 가 기준을 넘으면 **DAG 를 실패**시킵니다.
나쁜 모델의 예측 결과가 다음 단계로 넘어가지 않도록 막는 장치입니다.

## 3. 실행

1. `taxi_batch_inference` **unpause**
2. **Trigger** (▶). 파라미터 입력 폼이 뜨면 기본값으로 실행합니다.

## 4. 관찰 포인트

- `ray_train_and_predict` 로그:
  - XGBoost `val-rmse` 가 50 라운드마다 줄어드는 모습
  - 최종 `mae`, `rows_per_second`
- `quality_gate` 로그 (실측 예): `MAE=$0.801 (limit $3.00), rows=8,441,641, throughput=803,966 rows/s`
- 결과 확인:

```bash
aws s3 ls s3://$DATA_BUCKET/models/fare_xgb/ --recursive
aws s3 ls s3://$DATA_BUCKET/metrics/fare/
aws s3 cp s3://$DATA_BUCKET/metrics/fare/<run_id>.json - | jq
```

## 5. 실습 과제

1. **품질 게이트 실패 만들기**: Trigger 할 때 `max_mae` 를 `0.5` 로 주면 어떻게 되나요? Graph 뷰에서 확인하세요.
2. **스케일링**: `predictors` 를 2 / 8 / 16 으로 바꿔 `rows_per_second` 를 비교하세요.
   worker 가 4대 × 8 vCPU = 32 CPU 이고 actor 하나가 2 CPU 이므로 16 이 최대입니다. 그 이상이면 어떻게 될까요?
3. **학습 샘플 크기**: `sample_fraction` 을 0.01 / 0.1 / 0.5 로 바꿔 MAE 와 학습 시간을 비교하세요.
4. (심화) 학습을 `ray.train.xgboost.XGBoostTrainer` 로 바꿔 여러 worker 에서 분산 학습해 보세요.

다음: [08. Lab C: GPU 임베딩](08-lab-c-gpu-embeddings.md)
