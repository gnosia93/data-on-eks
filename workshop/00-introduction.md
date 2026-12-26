# 00. 소개와 아키텍처

## 워크샵 목표

이 워크샵을 마치면 다음을 직접 해 본 상태가 됩니다.

- EKS 위에 Airflow, Spark Operator, KubeRay Operator 를 올리고 **Karpenter** 로 필요할 때만 노드를 띄우는 데이터 플랫폼 구성
- Airflow DAG 에서 **SparkApplication** 과 **RayJob** 을 만들어 실행하고, 끝날 때까지 기다리고, 로그를 모으는 방법
- Airflow 3 의 **Asset(데이터 인식 스케줄링)** 으로 "데이터가 갱신되면 다음 파이프라인이 자동 실행"되게 만드는 방법
- Ray Data 로 **분산 데이터 처리**, **배치 추론**, **GPU 임베딩**을 하는 세 가지 패턴

## 구성 요소

| 구성 요소 | 역할 | 실행 위치 |
|---|---|---|
| **Airflow 3** | 파이프라인 정의(DAG), 스케줄링, 재시도, 모니터링 | 시스템 노드 (managed node group) |
| **Spark Operator** | `SparkApplication` CR 을 받아 driver/executor 파드 생성 | 시스템 노드 |
| **KubeRay Operator** | `RayJob` CR 을 받아 RayCluster 생성 → 잡 제출 → 정리 | 시스템 노드 |
| **Karpenter** | 대기 중(pending) 파드를 보고 알맞은 EC2 를 띄우고, 비면 회수 | 시스템 노드 |
| **NVIDIA device plugin** | GPU 노드의 `nvidia.com/gpu` 리소스 노출 | GPU 노드 |
| **Amazon S3** | 데이터 레이크 + Airflow 원격 로그 | – |
| **Amazon ECR** | Spark / Ray CPU / Ray GPU 이미지 | – |

노드는 두 종류입니다.

- **시스템 노드** (`node-role=system`, m6i.2xlarge × 3): 항상 떠 있는 컨트롤 플레인 성격의 파드
- **Karpenter 노드**: 잡이 뜰 때만 생성
  - `cpu-compute` NodePool: Spark driver/executor, Ray head/CPU worker
  - `gpu` NodePool: Ray GPU worker (g6e → g6 → g5, `nvidia.com/gpu` taint)

## 데이터 흐름

```
 [taxi_etl]
   ingest  ─► raw/taxi/*.parquet, raw/zones/*.csv
   Spark   ─► curated/taxi/pickup_date=.../          ══ Asset: TAXI_CURATED ══╗
                                                                             ║
             ╔═══════════════════════════════════════════════════════════════╣
             ▼                                                               ▼
 [taxi_ray_features]  (Lab A)                             [taxi_batch_inference]  (Lab B)
   Ray Data ─► features/taxi_trips/<run>/                   Ray  ─► models/fare_xgb/<run>/model.json
           ─► features/zone_hourly/<run>/                        ─► predictions/fare/<run>/
                                                                 ─► metrics/fare/<run>.json → 품질 게이트

 [reviews_embedding]  (Lab C)
   ingest  ─► raw/imdb/{train,test}.parquet
   Spark   ─► curated/imdb_chunks/split=.../
   Ray GPU ─► embeddings/imdb/<run>/  +  metrics/embeddings/<run>.json (시맨틱 검색 데모)
```

## 왜 이렇게 나누나요?

- **Spark**: 대용량 정형 데이터의 정제, 조인, 파티셔닝 같은 SQL 성격의 작업에 강합니다.
- **Ray Data**: Python 함수나 클래스(모델)를 그대로 분산 실행할 수 있습니다. 모델을 actor 마다 **한 번만 로드**해 두고 배치를 계속 흘려보낼 수 있고, `num_gpus=1` 처럼 **GPU 를 선언적으로 할당**할 수 있어서 ML 단계에 잘 맞습니다.
- **Airflow**: 두 엔진을 순서, 의존성, 재시도, 데이터 이벤트로 엮는 오케스트레이터입니다. 무거운 연산은 하지 않고 **CR 을 만들고 기다리는 역할**만 합니다.

## 인증 (IRSA)

Airflow, Spark, Ray 파드는 모두 IAM Role `<cluster>-pipeline` 을 **IRSA** 로 assume 해서 S3 에 접근합니다.
액세스 키를 코드나 시크릿에 넣지 않습니다.

| 네임스페이스 | ServiceAccount | 만드는 곳 |
|---|---|---|
| airflow | airflow-worker, airflow-scheduler, ... | Airflow Helm 차트 |
| spark | spark | Spark Operator Helm 차트 |
| ray | ray | `platform/namespaces.yaml` |

다음: [01. 사전 준비와 인프라 배포](01-infrastructure.md)
