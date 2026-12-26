#!/usr/bin/env bash
# Terraform 출력값으로 워크샵 환경 변수 파일(.workshop.env)을 만든다.
#   ./scripts/env.sh            # 생성
#   source .workshop.env        # 이후 모든 터미널에서 실행
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF_DIR="$ROOT/infra/terraform"
OUT="$ROOT/.workshop.env"

tf() { terraform -chdir="$TF_DIR" output -raw "$1"; }

# Airflow git-sync 가 DAG 를 가져올 저장소 (본인 fork). 기본값은 현재 git remote origin.
GIT_REPO_URL="${GIT_REPO_URL:-$(git -C "$ROOT" remote get-url origin)}"
GIT_BRANCH="${GIT_BRANCH:-$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)}"

cat > "$OUT" <<EOF
export AWS_REGION=$(tf region)
export AWS_DEFAULT_REGION=$(tf region)
export CLUSTER_NAME=$(tf cluster_name)
export KARPENTER_NODE_ROLE=$(tf karpenter_node_role)
export DATA_BUCKET=$(tf data_bucket)
export PIPELINE_ROLE_ARN=$(tf pipeline_role_arn)
export SPARK_IMAGE=$(tf ecr_spark):latest
export RAY_IMAGE=$(tf ecr_ray):latest
export RAY_GPU_IMAGE=$(tf ecr_ray_gpu):latest
export GIT_REPO_URL=$GIT_REPO_URL
export GIT_BRANCH=$GIT_BRANCH
EOF

# 컴포넌트 버전도 같이 export
sed -e 's/^\([A-Z_]*=\)/export \1/' -e '/^#/d' -e '/^$/d' "$ROOT/scripts/versions.env" >> "$OUT"

echo "wrote $OUT"
cat "$OUT"
