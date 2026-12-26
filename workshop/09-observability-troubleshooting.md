# 09. 관측과 트러블슈팅

## 어디를 보면 되나

| 보고 싶은 것 | 위치 |
|---|---|
| 파이프라인 진행 / 재시도 / 소요 시간 | Airflow UI → DAG → Grid / Graph / Gantt |
| Spark driver 출력 | Airflow 태스크 로그 (`get_logs=True`) 또는 `kubectl -n spark logs <app>-driver` |
| Spark 스테이지 / 셔플 | Spark UI: `kubectl -n spark port-forward <app>-driver 4040` |
| Ray 드라이버 출력 | Airflow 태스크 로그 (`Ray driver output`) 또는 `kubectl -n ray logs job/<rayjob>` |
| Ray Data 연산자별 처리량 | Ray Dashboard: `kubectl -n ray port-forward svc/<cluster>-head-svc 8265` |
| 노드가 왜 안 뜨나 | `kubectl get nodeclaims`, `kubectl -n kube-system logs -l app.kubernetes.io/name=karpenter` |
| 파드가 왜 Pending 인가 | `kubectl describe pod <pod>` → Events |
| Airflow 태스크 로그 원본 | `s3://$DATA_BUCKET/airflow-logs/` |

## 자주 나는 문제

### DAG 가 Airflow 에 안 보인다

```bash
kubectl -n airflow logs deploy/airflow-dag-processor -c git-sync --tail=30
kubectl -n airflow logs deploy/airflow-dag-processor -c dag-processor --tail=50 | grep -i error
```

- fork 가 private 이거나 `GIT_REPO_URL` 이 SSH 형식인 경우 → public + https 로 바꾸고 `install-platform.sh` 를 다시 실행
- import 오류 → UI 상단의 *DAG Import Errors* 확인

### `spark_clean_taxi` 가 403 / AccessDenied

- `kubectl -n spark get sa spark -o yaml` 에 `eks.amazonaws.com/role-arn` annotation 이 있는지
- driver 파드에 `AWS_WEB_IDENTITY_TOKEN_FILE` 환경 변수가 주입됐는지: `kubectl -n spark exec <driver> -- env | grep AWS_`
- annotation 을 나중에 붙였다면 파드를 다시 만들어야 합니다 (잡 재실행).

### Spark/Ray 파드가 계속 Pending

```bash
kubectl describe pod <pod> | tail -20
kubectl -n kube-system logs -l app.kubernetes.io/name=karpenter --tail=50 | grep -iE "error|insufficient|quota"
```

- `InsufficientInstanceCapacity`: 해당 AZ 에 인스턴스가 없음 → NodePool 의 instance-family 범위를 넓히세요.
- `VcpuLimitExceeded`: 계정 쿼터 부족 (특히 GPU) → 쿼터 증설 또는 GPU worker 수 축소
- NodePool `limits` 초과: `kubectl get nodepool gpu -o yaml` 의 `status.resources` 확인

### GPU 파드가 `Insufficient nvidia.com/gpu`

```bash
kubectl -n nvidia-device-plugin get pods -o wide
kubectl get node -l workload=gpu -o jsonpath='{.items[*].status.allocatable.nvidia\.com/gpu}'
```

device plugin 데몬셋이 GPU 노드에 떠 있지 않다면, 노드에 `nvidia.com/gpu.present=true` 라벨이 있는지 확인하세요.

### RayJob 이 `Failed` / `DeadlineExceeded`

```bash
kubectl -n ray get rayjob <name> -o jsonpath='{.status}' | jq
kubectl -n ray logs job/<name>
kubectl -n ray logs <head-pod> -c ray-head | tail -50
```

- 이미지 pull 이 오래 걸려 `activeDeadlineSeconds`(기본 3시간)를 넘긴 경우는 드뭅니다. 보통은 스크립트 예외이니 드라이버 로그를 먼저 보세요.
- `OOMKilled`: worker `memory` 를 늘리거나 `batch_size` 를 줄이세요.

### RayJob 이 결과를 다 출력했는데 계속 RUNNING 이다

Ray 2.61 + pyarrow 25 에서는 S3 를 읽은 드라이버 프로세스가 `main()` 이 끝난 뒤 인터프리터 종료 단계
(Arrow S3 finalize)에서 멈춥니다. 워크샵 잡은 [`job_runner.run()`](../pipelines/ray/jobs/job_runner.py) 으로
감싸서 결과를 flush 한 뒤 `os._exit()` 로 종료하므로 이 문제가 없습니다. 새 Ray 스크립트를 만들 때도
`if __name__ == "__main__": run(main)` 패턴을 쓰세요.

### GPU(또는 actor)를 늘렸는데 빨라지지 않는다

`ds.stats()` 에서 `MapBatches(...): N tasks executed` 의 N 을 보세요. 블록 하나는 actor 하나가 처리하므로
N 이 actor 수보다 작으면 나머지 actor 는 놉니다. `ds.repartition(actor 수 × 4~8)` 로 블록을 나눠 주세요.

### Terraform 이 노드 그룹 생성에서 멈춘다 (`AddressLimitExceeded`)

리전 EIP 쿼터(기본 5개)가 부족해 NAT Gateway 를 못 만든 경우입니다. 노드가 EC2 API 에 접근하지 못해 클러스터에 조인하지 못합니다.
`aws ec2 describe-addresses` 로 남는 EIP 를 정리하거나 쿼터를 늘린 뒤 다시 `terraform apply` 하세요.

### Airflow 태스크 로그가 비어 있다

원격 로그는 S3 에 쓰입니다. 태스크 파드의 IRSA 를 확인하세요.
(Airflow chart 1.22 는 `workers.kubernetes.serviceAccount` 에 annotation 을 넣어도 `airflow-worker` SA 에 반영되지 않습니다.
이 워크샵은 `workers.serviceAccount.annotations` 를 씁니다.)

```bash
kubectl -n airflow get sa airflow-worker -o yaml | grep role-arn
aws s3 ls s3://$DATA_BUCKET/airflow-logs/ --recursive | tail
```

Airflow 3 에서는 태스크가 실패해도 태스크 파드 자체는 정상 종료되므로 파드가 지워집니다. 원격 로그(S3)가 없으면 로그를 볼 방법이 없으니
워커 SA 의 IRSA 를 먼저 확인하세요. 로그를 CLI 로 보고 싶다면 REST API 를 씁니다.

```bash
kubectl -n airflow port-forward svc/airflow-api-server 8080:8080 &
TOKEN=$(curl -s -X POST localhost:8080/auth/token -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"admin"}' | jq -r .access_token)
curl -s -H "Authorization: Bearer $TOKEN" \
  "localhost:8080/api/v2/dags/taxi_etl/dagRuns?order_by=-start_date&limit=1" | jq -r '.dag_runs[0].dag_run_id'
# → .../dagRuns/<run_id>/taskInstances/<task_id>/logs/1?full_content=true
```

### Karpenter 가 spot 을 쓰지 않는다

워크샵 NodePool 은 잡 안정성을 위해 **on-demand 만** 쓰도록 되어 있습니다. spot 을 쓰려면
`karpenter.sh/capacity-type` 값에 `spot` 을 추가하세요. 계정에서 spot 을 처음 쓴다면 아래 명령이 필요할 수 있습니다.

```bash
aws iam create-service-linked-role --aws-service-name spot.amazonaws.com
```

다음: [99. 정리](99-cleanup.md)
