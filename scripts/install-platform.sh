#!/usr/bin/env bash
# EKS 위에 데이터 플랫폼 컴포넌트를 설치한다. (여러 번 실행해도 된다)
#   Karpenter NodePool → StorageClass/Namespace → Spark Operator → KubeRay → NVIDIA plugin → Airflow
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck disable=SC1091
source "$ROOT/.workshop.env"

VARS='${AWS_REGION} ${CLUSTER_NAME} ${KARPENTER_NODE_ROLE} ${DATA_BUCKET} ${PIPELINE_ROLE_ARN} ${SPARK_IMAGE} ${RAY_IMAGE} ${RAY_GPU_IMAGE} ${GIT_REPO_URL} ${GIT_BRANCH}'
render() { envsubst "$VARS" < "$1"; }

step() { echo; echo "==> $*"; }

step "kubeconfig"
aws eks update-kubeconfig --region "$AWS_REGION" --name "$CLUSTER_NAME"

step "Karpenter NodePool / EC2NodeClass"
render "$ROOT/infra/karpenter/nodepools.yaml" | kubectl apply -f -

step "StorageClass / Namespaces / ServiceAccount"
kubectl apply -f "$ROOT/platform/storage/gp3-storageclass.yaml"
# EKS 기본 gp2 가 default 로 잡혀 있으면 해제
kubectl annotate storageclass gp2 storageclass.kubernetes.io/is-default-class=false --overwrite 2>/dev/null || true
render "$ROOT/platform/namespaces.yaml" | kubectl apply -f -

step "Helm repositories"
helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null
helm repo add kuberay https://ray-project.github.io/kuberay-helm/ >/dev/null
helm repo add nvdp https://nvidia.github.io/k8s-device-plugin >/dev/null
helm repo add apache-airflow https://airflow.apache.org >/dev/null
helm repo update >/dev/null

step "Spark Operator ${SPARK_OPERATOR_CHART_VERSION}"
helm upgrade --install spark-operator spark-operator/spark-operator \
  --namespace spark-operator --create-namespace \
  --version "$SPARK_OPERATOR_CHART_VERSION" \
  -f <(render "$ROOT/platform/spark-operator/values.yaml") \
  --wait

step "KubeRay Operator ${KUBERAY_CHART_VERSION}"
helm upgrade --install kuberay-operator kuberay/kuberay-operator \
  --namespace kuberay-operator --create-namespace \
  --version "$KUBERAY_CHART_VERSION" \
  -f "$ROOT/platform/kuberay/values.yaml" \
  --wait

step "NVIDIA device plugin ${NVIDIA_DEVICE_PLUGIN_VERSION}"
helm upgrade --install nvidia-device-plugin nvdp/nvidia-device-plugin \
  --namespace nvidia-device-plugin --create-namespace \
  --version "$NVIDIA_DEVICE_PLUGIN_VERSION" \
  -f "$ROOT/platform/nvidia/values.yaml"

step "Airflow metadata DB (Postgres)"
kubectl apply -f "$ROOT/platform/airflow/postgres.yaml"
kubectl -n airflow rollout status statefulset/airflow-postgres --timeout=10m

step "Airflow RBAC (spark / ray 네임스페이스 접근)"
kubectl apply -f "$ROOT/platform/airflow/rbac.yaml"

step "Airflow ${AIRFLOW_CHART_VERSION}"
helm upgrade --install airflow apache-airflow/airflow \
  --namespace airflow \
  --version "$AIRFLOW_CHART_VERSION" \
  -f <(render "$ROOT/platform/airflow/values.yaml") \
  --timeout 20m

kubectl -n airflow wait --for=condition=available deployment --all --timeout=15m

step "설치 완료"
kubectl get nodepools
helm list -A
echo
echo "Airflow UI:  kubectl -n airflow port-forward svc/airflow-api-server 8080:8080   → http://localhost:8080 (admin / admin)"
