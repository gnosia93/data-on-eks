# 06. Lab A: Ray Data 분산 처리 (`taxi_ray_features`)

ML 없이 **Ray Data 자체**를 익히는 실습입니다. Spark 가 만든 curated 데이터를 읽어 피처를 만들고 집계합니다.

## 1. 무엇을 하나

[`pipelines/ray/jobs/features/zone_demand_features.py`](../pipelines/ray/jobs/features/zone_demand_features.py)

```python
trips = ray.data.read_parquet("s3://.../curated/taxi/")          # 파일 단위로 블록 분할 → 병렬 읽기

features = trips.map_batches(add_trip_features,                 # pandas DataFrame 배치 단위 변환
                             batch_format="pandas",
                             batch_size=50_000).materialize()

zone_hourly = features.groupby(["PULocationID", "pu_borough", "pu_zone", "pickup_hour"]).aggregate(
    Count(alias_name="trips"),
    Sum("total_amount", alias_name="revenue"),
    Mean("fare_amount", alias_name="avg_fare"),
    ...
)
```

| 개념 | 설명 |
|---|---|
| **Block** | Ray Data 의 분산 단위 (Arrow 테이블). 여러 worker 의 object store 에 흩어져 있다 |
| **map_batches** | 블록을 배치로 잘라 함수/클래스에 넘긴다. 함수는 Ray task, 클래스는 actor 로 실행 |
| **스트리밍 실행** | read → map → write 가 파이프라인처럼 겹쳐서 흐른다. 전체를 메모리에 올리지 않는다 |
| **materialize()** | 결과를 object store 에 고정한다. 같은 결과를 두 번(쓰기 + 집계) 쓰므로 재계산을 막는다 |

만들어지는 피처: `avg_speed_mph`, `fare_per_mile`, `tip_pct`, `is_weekend`, `is_airport_trip`, `time_of_day`
(80mph 를 넘는 비정상 운행은 제거)

## 2. DAG

[`pipelines/dags/taxi_ray_features.py`](../pipelines/dags/taxi_ray_features.py)

```
(TAXI_CURATED 갱신) ──► ray_zone_features (RayJob: head + CPU worker 8vCPU/32Gi × 4) ──► check_outputs
```

## 3. 실행

1. Airflow UI 에서 `taxi_ray_features` **unpause**
2. 둘 중 하나로 실행합니다.
   - **Trigger** 버튼으로 수동 실행
   - 또는 `taxi_etl` 을 다시 실행해서 Asset 이벤트로 **자동 실행**되는지 확인

```bash
kubectl -n ray get rayjobs,pods -w
```

## 4. 관찰 포인트

- `ray_zone_features` 태스크 로그 → `----- Ray driver output -----` 아래에
  - `Top 10 busiest (zone, hour)`: JFK/맨해튼 미드타운 저녁 시간대가 상위에 나옵니다.
  - `features.stats()`: 연산자별 처리 시간, 처리량, 메모리 사용량
- Ray Dashboard (잡 실행 중):

```bash
RJ=$(kubectl -n ray get rayjob -l workshop/job=zone-features -o jsonpath='{.items[0].status.rayClusterName}')
kubectl -n ray port-forward svc/${RJ}-head-svc 8265:8265
```

  **Jobs → Ray Data Overview** 에서 연산자별로 블록이 흘러가는 모습을 볼 수 있습니다.

- 결과:

```bash
aws s3 ls s3://$DATA_BUCKET/features/zone_hourly/
```

## 5. 실습 과제

1. `taxi_ray_features.py` 에서 worker `replicas` 를 4 → 8 로 바꿔 push 하고 실행 시간을 비교해 보세요.
   Karpenter 가 노드를 더 띄우는 것도 확인하세요.
2. `add_trip_features` 에 "출퇴근 시간(7~9시, 17~19시) 여부" 피처를 추가해 보세요.
   (잡 코드를 바꾼 것이므로 `./scripts/build-images.sh ray` 로 이미지를 다시 빌드해야 합니다.)
3. 같은 집계를 Spark 로 한다면 어떻게 쓸지 생각해 보세요. 어떤 작업에 어떤 엔진이 더 편한가요?

다음: [07. Lab B: 배치 추론](07-lab-b-batch-inference.md)
