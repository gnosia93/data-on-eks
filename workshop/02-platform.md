# 02. 데이터 플랫폼 설치

## 1. 환경 변수 파일 만들기

Terraform 출력값(버킷, ECR 주소, Role ARN 등)을 `.workshop.env` 로 정리합니다.

```bash
./scripts/env.sh
source .workshop.env        # 새 터미널을 열 때마다 실행
echo $DATA_BUCKET $SPARK_IMAGE
```

## 2. 컨테이너 이미지 빌드 & push

| 이미지 | 베이스 | 추가 내용 | 크기 |
|---|---|---|---|
| `spark` | `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` | hadoop-aws 3.5.0 + AWS SDK v2 bundle, `pipelines/spark/jobs/` | ~1GB |
| `ray` | `rayproject/ray:2.61.0-py312` | xgboost, boto3, `pipelines/ray/jobs/` | ~3GB |
| `ray-gpu` | `rayproject/ray:2.61.0-py312-gpu` | torch, sentence-transformers, 임베딩 모델 가중치 | ~12GB |

```bash
./scripts/build-images.sh              # 전부 (GPU 이미지가 오래 걸린다)
# ./scripts/build-images.sh spark ray  # 일부만 다시 빌드할 때
```

> **Apple Silicon 맥**에서는 amd64 에뮬레이션 때문에 GPU 이미지 빌드가 30분 이상 걸릴 수 있습니다.
> x86_64 EC2 나 Cloud9 에서 빌드하면 훨씬 빠릅니다. GPU 이미지는 Lab C 전까지만 준비되면 되므로
> `./scripts/build-images.sh spark ray` 로 먼저 진행하고 `ray-gpu` 는 백그라운드로 빌드해도 됩니다.

## 3. 플랫폼 설치

```bash
./scripts/install-platform.sh       # 약 10분
```

스크립트가 하는 일을 하나씩 살펴봅니다.

### 3-1. Karpenter NodePool

[`infra/karpenter/nodepools.yaml`](../infra/karpenter/nodepools.yaml)

```yaml
# cpu-compute: c/m/r 6세대 이상, 8~32 vCPU, on-demand
# gpu        : g6e/g6/g5 2xlarge~4xlarge, taint nvidia.com/gpu=true:NoSchedule
```

Spark 와 Ray 파드는 `nodeSelector: karpenter.sh/nodepool: cpu-compute` (또는 `gpu`) 로 어느 풀에 뜰지 고릅니다.
배치 잡이 도중에 끊기지 않도록 `consolidationPolicy: WhenEmpty`, 즉 노드가 완전히 비었을 때만 회수합니다.

### 3-2. Spark Operator

[`platform/spark-operator/values.yaml`](../platform/spark-operator/values.yaml)

- `spark.jobNamespaces: [spark]`: spark 네임스페이스의 `SparkApplication` 만 감시
- `spark.serviceAccount`: driver 가 쓸 `spark` SA 를 만들고 IRSA Role 을 annotation 으로 붙임

### 3-3. KubeRay Operator

`RayCluster`, `RayJob`, `RayService` CRD 와 컨트롤러를 설치합니다. 이 워크샵에서는 `RayJob` 만 씁니다.

### 3-4. NVIDIA device plugin

GPU 노드가 뜨면 데몬셋이 붙어 `nvidia.com/gpu` 리소스를 노출합니다.
GPU 노드는 Karpenter 가 **AL2023 NVIDIA AMI**(드라이버 포함)로 자동 선택합니다.

### 3-5. Airflow

[`platform/airflow/values.yaml`](../platform/airflow/values.yaml) 의 핵심 설정:

| 설정 | 값 | 이유 |
|---|---|---|
| `executor` | `KubernetesExecutor` | 태스크마다 파드 하나. 워커 상주 비용 없음 |
| `dags.gitSync` | fork 저장소의 `pipelines/dags` | push 하면 30초 안에 반영 |
| `logging.remote_base_log_folder` | `s3://$DATA_BUCKET/airflow-logs` | 태스크 파드가 지워져도 로그 유지 |
| `env` | `DATA_BUCKET`, `SPARK_IMAGE`, `RAY_IMAGE`, ... | DAG 코드가 읽는 설정 ([`include/config.py`](../pipelines/dags/include/config.py)) |
| `AIRFLOW_CONN_KUBERNETES_DEFAULT` | `in_cluster: true` | SparkKubernetesOperator 가 클러스터 API 사용 |

메타데이터 DB 는 [`platform/airflow/postgres.yaml`](../platform/airflow/postgres.yaml) 의 단일 Postgres(EBS gp3)를 씁니다.
[`platform/airflow/rbac.yaml`](../platform/airflow/rbac.yaml) 은 `airflow-worker` SA 가 spark/ray 네임스페이스에
CR 을 만들고 로그를 읽을 수 있게 해 줍니다.

## 4. 설치 확인

```bash
kubectl get pods -n spark-operator
kubectl get pods -n kuberay-operator
kubectl get pods -n airflow
kubectl get crd | grep -E 'sparkapplications|rayjobs'
```

## 5. Airflow UI 접속

```bash
kubectl -n airflow port-forward svc/airflow-api-server 8080:8080
```

브라우저에서 http://localhost:8080 에 접속해 **admin / admin** 으로 로그인합니다.
DAG 목록에 `taxi_etl`, `taxi_ray_features`, `taxi_batch_inference`, `reviews_embedding` 이 보이면 성공입니다.
(처음에는 모두 일시정지 상태입니다.)

DAG 가 보이지 않으면 git-sync 를 확인하세요.

```bash
kubectl -n airflow logs deploy/airflow-dag-processor -c git-sync --tail=20
```

다음: [03. Spark on EKS](03-spark-on-eks.md)
