#!/usr/bin/env bash
# 워크샵 리소스 전체 삭제.
# Karpenter 가 만든 EC2 노드를 먼저 정리해야 terraform destroy 가 VPC/서브넷 삭제에서 막히지 않는다.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck disable=SC1091
source "$ROOT/.workshop.env"

echo "==> 실행 중인 Spark / Ray 잡 삭제"
kubectl delete sparkapplications --all -n spark --ignore-not-found || true
kubectl delete rayjobs,rayclusters --all -n ray --ignore-not-found || true

echo "==> Helm 릴리스 삭제"
helm uninstall airflow -n airflow || true
helm uninstall nvidia-device-plugin -n nvidia-device-plugin || true
helm uninstall kuberay-operator -n kuberay-operator || true
helm uninstall spark-operator -n spark-operator || true
kubectl delete -f "$ROOT/platform/airflow/postgres.yaml" --ignore-not-found || true
kubectl delete pvc --all -n airflow --ignore-not-found || true

echo "==> Karpenter NodePool 삭제 (노드 종료 대기)"
kubectl delete nodepools --all --ignore-not-found || true
kubectl delete ec2nodeclasses --all --ignore-not-found || true
kubectl wait --for=delete nodeclaims --all --timeout=10m 2>/dev/null || true

echo "==> terraform destroy"
terraform -chdir="$ROOT/infra/terraform" destroy -auto-approve

rm -f "$ROOT/.workshop.env"
echo "done."
