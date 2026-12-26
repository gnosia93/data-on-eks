# 99. 정리

GPU 노드와 NAT Gateway 등은 켜 두는 동안 계속 과금됩니다. 실습이 끝나면 모두 삭제하세요.

```bash
source .workshop.env
./scripts/cleanup.sh
```

스크립트 순서:

1. 실행 중인 SparkApplication / RayJob 삭제
2. Helm 릴리스 삭제 (Airflow, NVIDIA plugin, KubeRay, Spark Operator), Postgres 와 PVC 삭제
3. Karpenter NodePool / EC2NodeClass 삭제 후 Karpenter 노드가 종료될 때까지 대기
4. `terraform destroy`: EKS, VPC, S3 버킷(`force_destroy`), ECR(`force_delete`), IAM

> Karpenter 노드를 먼저 지우지 않으면 ENI/보안 그룹이 남아 VPC 삭제가 실패할 수 있습니다.
> 그런 경우 EC2 콘솔에서 `karpenter.sh/nodepool` 태그가 있는 인스턴스를 종료한 뒤 `terraform destroy` 를 다시 실행하세요.

남은 리소스 확인:

```bash
aws ec2 describe-instances --filters "Name=tag-key,Values=karpenter.sh/nodepool" \
  "Name=instance-state-name,Values=running" --query 'Reservations[].Instances[].InstanceId'
aws eks list-clusters
```
