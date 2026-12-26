# 04. Ray on EKS (KubeRay)

## 1. KubeRay 리소스

| CRD | 용도 |
|---|---|
| `RayCluster` | head 1 + worker 그룹으로 이뤄진 Ray 클러스터 (오래 떠 있는 대화형 용도) |
| **`RayJob`** | RayCluster 생성 → entrypoint 제출 → 끝나면 클러스터 삭제. **배치 파이프라인에 적합** |
| `RayService` | Ray Serve 온라인 서빙 |

```
kubectl apply (RayJob)
     │
     ▼
KubeRay ──► RayCluster (head + workers) ──► submitter 파드(K8s Job): ray job submit -- <entrypoint>
     │
     └─ status.jobDeploymentStatus: Initializing → Running → Complete
        status.jobStatus          : PENDING → RUNNING → SUCCEEDED / FAILED
```

## 2. RayJob 실행

[`pipelines/ray/manifests/rayjob-hello.yaml`](../pipelines/ray/manifests/rayjob-hello.yaml) 은 head 1 + CPU worker 3 클러스터에서
[`hello_ray.py`](../pipelines/ray/jobs/hello_ray.py) 를 실행합니다.

```bash
source .workshop.env
envsubst '${RAY_IMAGE}' < pipelines/ray/manifests/rayjob-hello.yaml | kubectl apply -f -

kubectl -n ray get rayjobs -w
kubectl -n ray get pods -w
```

포인트:

- head 의 `rayStartParams.num-cpus: "0"`: head 에는 태스크를 올리지 않아 드라이버와 GCS 가 안정적으로 동작합니다.
- `submitterPodTemplate`: submitter 도 `cpu-compute` 노드에 띄웁니다. 지정하지 않으면 시스템 노드에 큰 Ray 이미지를 받게 됩니다.
- `shutdownAfterJobFinishes: true` + `ttlSecondsAfterFinished`: 잡이 끝나면 클러스터가 자동으로 정리됩니다.

## 3. 결과

```bash
kubectl -n ray logs job/hello-ray
```

`rows processed per pod` 에서 행들이 worker 3개에 나뉘어 처리된 것을 볼 수 있습니다.

## 4. Ray Dashboard

잡이 도는 동안(또는 TTL 300초 안에):

```bash
CLUSTER=$(kubectl -n ray get rayjob hello-ray -o jsonpath='{.status.rayClusterName}')
kubectl -n ray port-forward svc/${CLUSTER}-head-svc 8265:8265
# http://localhost:8265 → Jobs, Cluster, Ray Data 탭
```

## 5. Airflow 는 RayJob 을 어떻게 다루나?

Airflow 에는 KubeRay 공식 오퍼레이터가 없어서, 워크샵용 [`RayJobOperator`](../pipelines/dags/include/rayjob_operator.py) 를 직접 만들었습니다.

```python
RayJobOperator(
    task_id="ray_zone_features",
    job_name="zone-features",
    image=cfg.RAY_IMAGE,
    entrypoint="python /home/ray/pipelines/features/zone_demand_features.py --bucket ... --run-id ...",
    worker_groups=[worker_group("cpu", replicas=4, cpu=8, memory="32Gi")],
)
```

하는 일:

1. 위 매니페스트와 같은 `RayJob` 을 Python dict 로 만들어 생성 (이름에 랜덤 접미사)
2. `status.jobStatus` 를 15초마다 확인
3. 끝나면 submitter 파드 로그(드라이버 stdout)를 **Airflow 태스크 로그에 복사**
4. RayJob 삭제. 실패하면 `AirflowException`, Airflow 태스크가 중간에 kill 되면 `on_kill` 에서 RayJob 삭제

`worker_group(..., gpu=1, image=cfg.RAY_GPU_IMAGE)` 처럼 GPU 를 지정하면 `gpu` NodePool 의 nodeSelector 와
`nvidia.com/gpu` toleration, 리소스가 자동으로 들어갑니다.

## 6. 정리

```bash
kubectl -n ray delete rayjob hello-ray
```

다음: [05. Airflow ETL 파이프라인](05-airflow-etl.md)
