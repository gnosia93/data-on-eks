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

### Airflow 태스크 로그가 비어 있다

원격 로그는 S3 에 쓰입니다. 태스크 파드의 IRSA 를 확인하세요.

```bash
kubectl -n airflow get sa airflow-worker -o yaml | grep role-arn
aws s3 ls s3://$DATA_BUCKET/airflow-logs/ --recursive | tail
```

실패한 태스크 파드는 `delete_worker_pods_on_failure: False` 라서 남아 있습니다. `kubectl -n airflow logs <pod>` 로 직접 볼 수 있습니다.

### Karpenter 가 spot 을 쓰지 않는다

워크샵 NodePool 은 잡 안정성을 위해 **on-demand 만** 쓰도록 되어 있습니다. spot 을 쓰려면
`karpenter.sh/capacity-type` 값에 `spot` 을 추가하세요. 계정에서 spot 을 처음 쓴다면 아래 명령이 필요할 수 있습니다.

```bash
aws iam create-service-linked-role --aws-service-name spot.amazonaws.com
```

다음: [99. 정리](99-cleanup.md)
