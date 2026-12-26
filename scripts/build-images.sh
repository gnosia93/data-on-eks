#!/usr/bin/env bash
# Spark / Ray CPU / Ray GPU 이미지를 빌드해서 ECR 에 push 한다.
#   ./scripts/build-images.sh            # 전부
#   ./scripts/build-images.sh spark ray  # 일부만
#
# EKS 노드가 x86_64 이므로 linux/amd64 로 빌드한다.
# Apple Silicon 맥에서는 에뮬레이션이라 GPU 이미지(10GB+) 빌드가 오래 걸린다.
# 가능하면 x86_64 EC2 / Cloud9 / CodeBuild 에서 실행하는 것을 권장한다.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck disable=SC1091
source "$ROOT/.workshop.env"

TARGETS=("$@")
[ ${#TARGETS[@]} -eq 0 ] && TARGETS=(spark ray ray-gpu)

REGISTRY="${SPARK_IMAGE%%/*}"
aws ecr get-login-password --region "$AWS_REGION" | docker login --username AWS --password-stdin "$REGISTRY"

build() {
  local image="$1" context="$2" dockerfile="$3"; shift 3
  echo "==> building $image"
  docker buildx build --platform linux/amd64 --provenance=false \
    -f "$dockerfile" "$@" -t "$image" --push "$context"
}

for t in "${TARGETS[@]}"; do
  case "$t" in
    spark)
      build "$SPARK_IMAGE" "$ROOT/pipelines/spark" "$ROOT/pipelines/spark/Dockerfile" \
        --build-arg SPARK_VERSION="$SPARK_VERSION" ;;
    ray)
      build "$RAY_IMAGE" "$ROOT/pipelines/ray" "$ROOT/pipelines/ray/Dockerfile" \
        --build-arg RAY_VERSION="$RAY_VERSION" ;;
    ray-gpu)
      build "$RAY_GPU_IMAGE" "$ROOT/pipelines/ray" "$ROOT/pipelines/ray/Dockerfile.gpu" \
        --build-arg RAY_VERSION="$RAY_VERSION" ;;
    *) echo "unknown target: $t (spark | ray | ray-gpu)"; exit 1 ;;
  esac
done

echo "done."
