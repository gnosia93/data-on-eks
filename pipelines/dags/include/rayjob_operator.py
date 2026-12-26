"""KubeRay RayJob 을 만들고 끝날 때까지 기다리는 Airflow 오퍼레이터.

Spark 는 공식 SparkKubernetesOperator 가 있지만, KubeRay RayJob 용 공식 오퍼레이터는 없어서
kubernetes 파이썬 클라이언트로 직접 구현했다. 동작 순서:

  1. RayJob CR 생성 (RayCluster 스펙 포함)  →  KubeRay 가 head/worker 파드를 띄움
  2. status.jobStatus / jobDeploymentStatus 를 poll
  3. 끝나면 submitter 파드 로그(= 드라이버 출력)를 Airflow 태스크 로그로 복사
  4. RayJob 삭제 (RayCluster 는 shutdownAfterJobFinishes 로 이미 정리됨)
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from typing import Any

from airflow.exceptions import AirflowException
from airflow.sdk import BaseOperator

GROUP, VERSION, PLURAL = "ray.io", "v1", "rayjobs"
TERMINAL_JOB_STATUS = {"SUCCEEDED", "FAILED", "STOPPED"}
TERMINAL_DEPLOYMENT_STATUS = {"Complete", "Failed"}

GPU_TOLERATIONS = [{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}]


def worker_group(
    name: str,
    replicas: int,
    cpu: int | str,
    memory: str,
    gpu: int = 0,
    image: str | None = None,
    node_pool: str | None = None,
) -> dict[str, Any]:
    """RayJobOperator(worker_groups=[...]) 에 넘길 worker 그룹 정의를 만든다."""
    return {
        "name": name,
        "replicas": replicas,
        "cpu": str(cpu),
        "memory": memory,
        "gpu": gpu,
        "image": image,
        "node_pool": node_pool or ("gpu" if gpu else "cpu-compute"),
    }


class RayJobOperator(BaseOperator):
    template_fields: Sequence[str] = ("entrypoint", "image", "env_vars")
    ui_color = "#e3f2fd"

    def __init__(
        self,
        *,
        job_name: str,
        entrypoint: str,
        image: str,
        worker_groups: list[dict[str, Any]],
        namespace: str = "ray",
        service_account: str = "ray",
        head_cpu: int | str = 4,
        head_memory: str = "16Gi",
        env_vars: dict[str, str] | None = None,
        poll_interval: int = 15,
        timeout_seconds: int = 3 * 3600,
        ttl_seconds_after_finished: int = 120,
        delete_on_finish: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.job_name = job_name
        self.entrypoint = entrypoint
        self.image = image
        self.worker_groups = worker_groups
        self.namespace = namespace
        self.service_account = service_account
        self.head_cpu = str(head_cpu)
        self.head_memory = head_memory
        self.env_vars = env_vars or {}
        self.poll_interval = poll_interval
        self.timeout_seconds = timeout_seconds
        self.ttl_seconds_after_finished = ttl_seconds_after_finished
        self.delete_on_finish = delete_on_finish
        self._rayjob_name: str | None = None

    # ------------------------------------------------------------------ spec
    def _container(self, name: str, image: str, cpu: str, memory: str, gpu: int = 0) -> dict[str, Any]:
        resources: dict[str, str] = {"cpu": cpu, "memory": memory}
        if gpu:
            resources["nvidia.com/gpu"] = str(gpu)
        return {
            "name": name,
            "image": image,
            "imagePullPolicy": "Always",
            "resources": {"requests": dict(resources), "limits": dict(resources)},
            "env": [{"name": k, "value": str(v)} for k, v in self.env_vars.items()],
            "volumeMounts": [{"name": "shm", "mountPath": "/dev/shm"}],
        }

    def _pod_spec(self, container: dict[str, Any], node_pool: str, gpu: bool = False) -> dict[str, Any]:
        spec: dict[str, Any] = {
            "serviceAccountName": self.service_account,
            "nodeSelector": {"karpenter.sh/nodepool": node_pool},
            "containers": [container],
            "volumes": [{"name": "shm", "emptyDir": {"medium": "Memory"}}],
        }
        if gpu:
            spec["tolerations"] = GPU_TOLERATIONS
        return spec

    def build_body(self, name: str, context: Any = None) -> dict[str, Any]:
        head = self._container("ray-head", self.image, self.head_cpu, self.head_memory)
        workers = []
        for g in self.worker_groups:
            c = self._container("ray-worker", g.get("image") or self.image, g["cpu"], g["memory"], g.get("gpu", 0))
            workers.append(
                {
                    "groupName": g["name"],
                    "replicas": g["replicas"],
                    "minReplicas": g["replicas"],
                    "maxReplicas": g["replicas"],
                    "rayStartParams": {},
                    "template": {"spec": self._pod_spec(c, g["node_pool"], gpu=bool(g.get("gpu")))},
                }
            )

        annotations = {}
        if context:
            annotations = {
                "airflow.apache.org/dag-id": context["dag"].dag_id,
                "airflow.apache.org/task-id": context["ti"].task_id,
                "airflow.apache.org/run-id": context["run_id"],
            }

        return {
            "apiVersion": f"{GROUP}/{VERSION}",
            "kind": "RayJob",
            "metadata": {
                "name": name,
                "namespace": self.namespace,
                "labels": {"app.kubernetes.io/managed-by": "airflow", "workshop/job": self.job_name},
                "annotations": annotations,
            },
            "spec": {
                "entrypoint": self.entrypoint,
                "shutdownAfterJobFinishes": True,
                "ttlSecondsAfterFinished": self.ttl_seconds_after_finished,
                "activeDeadlineSeconds": self.timeout_seconds,
                "submitterPodTemplate": {
                    "spec": {
                        "restartPolicy": "Never",
                        "serviceAccountName": self.service_account,
                        "nodeSelector": {"karpenter.sh/nodepool": "cpu-compute"},
                        "containers": [
                            {
                                "name": "ray-job-submitter",
                                "image": self.image,
                                "resources": {
                                    "requests": {"cpu": "500m", "memory": "1Gi"},
                                    "limits": {"memory": "1Gi"},
                                },
                            }
                        ],
                    }
                },
                "rayClusterSpec": {
                    "headGroupSpec": {
                        "rayStartParams": {"dashboard-host": "0.0.0.0", "num-cpus": "0"},
                        "template": {"spec": self._pod_spec(head, "cpu-compute")},
                    },
                    "workerGroupSpecs": workers,
                },
            },
        }

    # --------------------------------------------------------------- execute
    def _clients(self):
        from kubernetes import client, config

        config.load_incluster_config()
        return client, client.CustomObjectsApi(), client.CoreV1Api()

    def execute(self, context: Any) -> dict[str, Any]:
        client, custom, core = self._clients()
        name = f"{self.job_name}-{uuid.uuid4().hex[:6]}"
        self._rayjob_name = name

        body = self.build_body(name, context)
        self.log.info("Creating RayJob %s/%s", self.namespace, name)
        custom.create_namespaced_custom_object(GROUP, VERSION, self.namespace, PLURAL, body)
        self.log.info(
            "Ray dashboard: kubectl -n %s port-forward svc/$(kubectl -n %s get rayjob %s "
            "-o jsonpath='{.status.rayClusterName}')-head-svc 8265:8265",
            self.namespace,
            self.namespace,
            name,
        )

        status: dict[str, Any] = {}
        last: tuple[str, str] | None = None
        deadline = time.monotonic() + self.timeout_seconds + 600
        while True:
            obj = custom.get_namespaced_custom_object(GROUP, VERSION, self.namespace, PLURAL, name)
            status = obj.get("status") or {}
            job_status = status.get("jobStatus", "")
            deploy_status = status.get("jobDeploymentStatus", "")
            if (job_status, deploy_status) != last:
                self.log.info("RayJob %s: jobDeploymentStatus=%s jobStatus=%s", name, deploy_status, job_status)
                last = (job_status, deploy_status)
            if job_status in TERMINAL_JOB_STATUS or deploy_status in TERMINAL_DEPLOYMENT_STATUS:
                break
            if time.monotonic() > deadline:
                raise AirflowException(f"RayJob {name} timed out")
            time.sleep(self.poll_interval)

        self._dump_submitter_logs(core, name)

        if self.delete_on_finish:
            self._delete(client, custom, name)

        if status.get("jobStatus") != "SUCCEEDED":
            raise AirflowException(
                f"RayJob {name} failed: jobStatus={status.get('jobStatus')} "
                f"deployment={status.get('jobDeploymentStatus')} reason={status.get('reason')} "
                f"message={status.get('message')}"
            )
        return {"rayjob": name, "ray_job_id": status.get("jobId"), "ray_cluster": status.get("rayClusterName")}

    def _dump_submitter_logs(self, core: Any, name: str) -> None:
        try:
            pods = core.list_namespaced_pod(self.namespace, label_selector=f"job-name={name}").items
            for pod in pods:
                logs = core.read_namespaced_pod_log(
                    pod.metadata.name, self.namespace, container="ray-job-submitter", tail_lines=2000
                )
                self.log.info("----- Ray driver output (%s) -----\n%s", pod.metadata.name, logs)
        except Exception as e:  # 로그 수집 실패가 태스크 실패로 이어지지 않게
            self.log.warning("could not fetch submitter logs: %s", e)

    def _delete(self, client: Any, custom: Any, name: str) -> None:
        try:
            custom.delete_namespaced_custom_object(
                GROUP,
                VERSION,
                self.namespace,
                PLURAL,
                name,
                body=client.V1DeleteOptions(propagation_policy="Background"),
            )
            self.log.info("Deleted RayJob %s", name)
        except Exception as e:
            self.log.warning("could not delete RayJob %s: %s", name, e)

    def on_kill(self) -> None:
        if self._rayjob_name:
            client, custom, _ = self._clients()
            self._delete(client, custom, self._rayjob_name)
