# Data on EKS 워크샵: Airflow × Spark × Ray Data

Amazon EKS 위에서 **Apache Airflow** 로 **Apache Spark** 와 **Ray Data(KubeRay)** 잡을 엮어
데이터 파이프라인을 만들고 돌려 보는 실습 워크샵입니다.
원본 적재 → Spark 정제 → Ray 분산 처리 / 배치 추론 / GPU 임베딩까지 한 흐름으로 다룹니다.

```
                         ┌──────────────────────── Amazon EKS ────────────────────────┐
                         │                                                            │
   GitHub (DAG) ──git-sync──►  Airflow 3 (KubernetesExecutor)                         │
                         │        │ SparkKubernetesOperator        │ RayJobOperator   │
                         │        ▼                                ▼                  │
                         │   Spark Operator                   KubeRay Operator        │
                         │   SparkApplication                 RayJob → RayCluster     │
                         │   (driver + executors)             (head + CPU/GPU workers)│
                         │        │                                │                  │
                         │        └──────── Karpenter (cpu-compute / gpu NodePool) ───┤
                         └────────┼────────────────────────────────┼──────────────────┘
                                  ▼                                ▼
                       Amazon S3 데이터 레이크  raw/ → curated/ → features/ · predictions/ · embeddings/
```

## 무엇을 실습하나요

| 파이프라인 (DAG) | 데이터 | Spark | Ray Data | 리소스 |
|---|---|---|---|---|
| `taxi_etl` | NYC Taxi 2024 1~3월 (955만 건 → 정제 후 844만 건) | 정제, 존 조인, 파티셔닝 | – | CPU |
| `taxi_ray_features` **Lab A** | Spark 결과 (Asset 트리거) | – | 피처 엔지니어링, groupby 집계 | CPU |
| `taxi_batch_inference` **Lab B** | Spark 결과 (Asset 트리거) | – | XGBoost 학습 + 액터 풀 배치 추론 + 품질 게이트 | CPU |
| `reviews_embedding` **Lab C** | IMDB 리뷰 5만 건 (→ 청크 8.3만 개) | HTML 정리, 중복 제거, 청크 분할 | 문장 임베딩 + 시맨틱 검색 | **GPU × 4** |

## 실습 순서

| # | 모듈 | 내용 | 시간 |
|---|---|---|---|
| 00 | [소개와 아키텍처](workshop/00-introduction.md) | 구성 요소, 데이터 흐름 | 10분 |
| 01 | [사전 준비와 인프라 배포](workshop/01-infrastructure.md) | Terraform 으로 VPC/EKS/Karpenter/S3/ECR | 30분 |
| 02 | [데이터 플랫폼 설치](workshop/02-platform.md) | 이미지 빌드, Spark Operator, KubeRay, NVIDIA, Airflow | 30분 |
| 03 | [Spark on EKS](workshop/03-spark-on-eks.md) | SparkApplication 직접 실행, Spark UI | 20분 |
| 04 | [Ray on EKS](workshop/04-ray-on-eks.md) | RayJob 직접 실행, Ray Dashboard | 20분 |
| 05 | [Airflow ETL 파이프라인](workshop/05-airflow-etl.md) | `taxi_etl` DAG, Asset 기반 스케줄링 | 30분 |
| 06 | [Lab A: Ray Data 분산 처리](workshop/06-lab-a-ray-data-processing.md) | `taxi_ray_features` | 25분 |
| 07 | [Lab B: 배치 추론](workshop/07-lab-b-batch-inference.md) | `taxi_batch_inference` | 30분 |
| 08 | [Lab C: GPU 임베딩](workshop/08-lab-c-gpu-embeddings.md) | `reviews_embedding` | 35분 |
| 09 | [관측과 트러블슈팅](workshop/09-observability-troubleshooting.md) | 로그, UI, 자주 나는 오류 | 15분 |
| 99 | [정리](workshop/99-cleanup.md) | 리소스 삭제 | 15분 |

## 빠른 시작

```bash
# 0) 이 저장소를 fork 한 뒤 clone (Airflow 가 fork 에서 DAG 를 git-sync 한다)
git clone https://github.com/<YOUR_ID>/data-on-eks.git && cd data-on-eks

# 1) 인프라
terraform -chdir=infra/terraform init
terraform -chdir=infra/terraform apply

# 2) 환경 변수 → 이미지 → 플랫폼
./scripts/env.sh && source .workshop.env
./scripts/build-images.sh
./scripts/install-platform.sh

# 3) Airflow UI
kubectl -n airflow port-forward svc/airflow-api-server 8080:8080
```

## 저장소 구조

```
infra/terraform/        VPC, EKS, Karpenter, S3, ECR, IRSA (Terraform)
infra/karpenter/        NodePool: cpu-compute, gpu
platform/               Helm values / 매니페스트: Spark Operator, KubeRay, NVIDIA, Airflow, Postgres
pipelines/dags/         Airflow DAG + RayJobOperator + SparkApplication 템플릿
pipelines/spark/        Spark 이미지와 PySpark 잡
pipelines/ray/          Ray CPU/GPU 이미지와 Ray Data 잡
scripts/                env.sh, build-images.sh, install-platform.sh, cleanup.sh
workshop/               모듈별 실습 가이드
```

## 버전

| 컴포넌트 | 버전 |
|---|---|
| Amazon EKS | 1.36 |
| Karpenter | 1.16.0 |
| Apache Airflow | 3.2.2 (Helm chart 1.22.0) |
| Apache Spark / Spark Operator | 4.3.0 / chart 2.6.1 |
| Ray / KubeRay | 2.61.0 / 1.8.0 |
| NVIDIA device plugin | 0.20.2 |

버전은 `scripts/versions.env` 와 `infra/terraform/variables.tf` 에서 바꿀 수 있습니다.

> 실습이 끝나면 [정리](workshop/99-cleanup.md) 단계에서 모든 리소스를 삭제하세요.
