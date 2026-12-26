# 03. Spark on EKS

Airflow 에 붙이기 전에 **SparkApplication 을 직접 만들어** Spark Operator 가 어떻게 동작하는지 확인합니다.

## 1. SparkApplication 이란

```
kubectl apply (SparkApplication)
      │
      ▼
Spark Operator ──spark-submit──► driver 파드 ──► executor 파드 × N
      │                                 (Karpenter 가 cpu-compute 노드 생성)
      └─ status.applicationState: SUBMITTED → RUNNING → COMPLETED / FAILED
```

[`pipelines/spark/manifests/spark-pi.yaml`](../pipelines/spark/manifests/spark-pi.yaml) 의 핵심:

```yaml
spec:
  type: Python
  image: ${SPARK_IMAGE}
  mainApplicationFile: local:///opt/spark/examples/src/main/python/pi.py
  driver:   { cores: 1, memory: 2g, serviceAccount: spark, nodeSelector: {karpenter.sh/nodepool: cpu-compute} }
  executor: { instances: 4, cores: 2, memory: 4g, nodeSelector: {karpenter.sh/nodepool: cpu-compute} }
```

## 2. 실행

```bash
source .workshop.env
envsubst '${SPARK_IMAGE}' < pipelines/spark/manifests/spark-pi.yaml | kubectl apply -f -
```

다른 터미널에서 진행 상황을 지켜봅니다.

```bash
kubectl -n spark get sparkapplications -w
kubectl -n spark get pods -w
kubectl get nodeclaims -w          # Karpenter 가 노드를 띄우는 모습
```

처음에는 노드가 없어서 executor 가 `Pending` 이고, 약 1분 뒤 Karpenter 가 노드를 띄우면 `Running` 이 됩니다.

## 3. 결과와 로그

```bash
kubectl -n spark logs spark-pi-driver | grep "Pi is roughly"
kubectl -n spark describe sparkapplication spark-pi | tail -20
```

## 4. Spark UI

driver 가 실행 중일 때만 볼 수 있습니다.

```bash
kubectl -n spark port-forward spark-pi-driver 4040:4040
# http://localhost:4040
```

## 5. 실제 ETL 잡 살펴보기

워크샵 파이프라인에서 쓰는 Spark 잡은 두 개입니다. 둘 다 이미지 안 `/opt/spark/work-dir/jobs/` 에 들어 있습니다.

| 잡 | 입력 → 출력 | 포인트 |
|---|---|---|
| [`taxi_clean.py`](../pipelines/spark/jobs/taxi_clean.py) | `raw/taxi/` → `curated/taxi/` | 월별 스키마 차이 흡수, 이상치 필터, broadcast join, `partitionBy("pickup_date")` |
| [`reviews_clean.py`](../pipelines/spark/jobs/reviews_clean.py) | `raw/imdb/` → `curated/imdb_chunks/` | 정규식 정리, sha2 로 중복 제거, `sequence/slice/transform` 고차 함수로 UDF 없이 청크 분할 |

S3 접근 설정은 SparkApplication 템플릿([`taxi_clean.yaml`](../pipelines/dags/spark_apps/taxi_clean.yaml))에 있습니다.

```yaml
sparkConf:
  spark.hadoop.fs.s3a.aws.credentials.provider: software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider
```

`spark` ServiceAccount 에 붙은 IRSA 토큰으로 S3A 가 인증합니다. 노드 IAM Role 은 쓰지 않습니다.

## 6. 정리

```bash
kubectl -n spark delete sparkapplication spark-pi
```

빈 노드는 2분 뒤 Karpenter 가 자동으로 회수합니다. (`consolidateAfter: 2m`)

다음: [04. Ray on EKS](04-ray-on-eks.md)
