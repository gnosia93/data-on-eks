# 01. 사전 준비와 인프라 배포

## 1. 도구 설치

| 도구 | 확인 명령 | 비고 |
|---|---|---|
| AWS CLI v2 | `aws --version` | 관리자 권한 자격 증명 |
| Terraform ≥ 1.5 | `terraform version` | |
| kubectl | `kubectl version --client` | EKS 버전 ±1 |
| Helm 3 | `helm version` | |
| Docker (buildx) | `docker buildx version` | x86_64 환경 권장 |
| jq, envsubst | `jq --version`, `envsubst --version` | macOS: `brew install jq gettext` |

```bash
aws sts get-caller-identity   # 계정/권한 확인
```

## 2. 저장소 fork & clone

Airflow 는 **git-sync** 로 GitHub 저장소의 `pipelines/dags/` 를 30초마다 가져옵니다.
DAG 를 고쳐 보려면 본인 저장소가 필요하니 먼저 **fork** 하세요.

```bash
git clone https://github.com/<YOUR_ID>/data-on-eks.git
cd data-on-eks
```

> git-sync 는 인증 없이 clone 하므로 fork 는 **public** 이어야 하고, remote URL 은 `https://` 형식이어야 합니다.
> (SSH remote 를 쓰고 있다면 `export GIT_REPO_URL=https://github.com/<YOUR_ID>/data-on-eks.git` 을 먼저 설정하세요.)

## 3. GPU 쿼터 확인

Lab C 는 GPU 워커 4대(g6e/g6/g5 2xlarge, 각 8 vCPU)를 씁니다. **G 인스턴스 온디맨드 vCPU 쿼터가 최소 32** 는 있어야 합니다.

```bash
aws service-quotas get-service-quota --region us-west-2 \
  --service-code ec2 --quota-code L-DB2E81BA \
  --query 'Quota.Value'
```

부족하면 Service Quotas 콘솔에서 *Running On-Demand G and VT instances* 증설을 요청하세요.
쿼터를 늘릴 수 없으면 `pipelines/dags/reviews_embedding.py` 의 `NUM_GPU_WORKERS` 를 줄이면 됩니다.

## 4. Elastic IP 쿼터 확인

NAT Gateway 에 EIP 1개가 필요합니다. 리전 기본 쿼터는 5개이니 이미 5개를 쓰고 있다면 하나를 정리하세요.

```bash
aws ec2 describe-addresses --query 'length(Addresses)'
```

## 5. Terraform 으로 인프라 배포

```bash
cd infra/terraform
terraform init
terraform apply          # 약 20~25분
```

만들어지는 리소스:

| 파일 | 리소스 |
|---|---|
| `main.tf` | VPC (3 AZ, NAT Gateway 1개), EKS 클러스터, 시스템 노드 그룹 m6i.2xlarge × 3, EBS CSI 애드온 |
| `karpenter.tf` | Karpenter 컨트롤러 IAM(Pod Identity), 인터럽션 SQS, 노드 IAM Role, Karpenter Helm 릴리스 |
| `data.tf` | S3 데이터 버킷, ECR 저장소 3개(spark, ray, ray-gpu), 파이프라인 IRSA Role |

변수를 바꾸고 싶다면:

```bash
terraform apply -var region=us-east-1 -var cluster_name=my-data-on-eks
```

## 6. 클러스터 접속 확인

```bash
$(terraform output -raw configure_kubectl)
cd ../..

kubectl get nodes -L node-role
kubectl -n kube-system get pods -l app.kubernetes.io/name=karpenter
```

시스템 노드 3대가 `Ready` 이고 Karpenter 파드가 `Running` 이면 다음 모듈로 넘어갑니다.

다음: [02. 데이터 플랫폼 설치](02-platform.md)
