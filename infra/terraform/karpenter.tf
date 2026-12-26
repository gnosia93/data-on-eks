################################################################################
# Karpenter (컨트롤러 IAM, SQS 인터럽션 큐, 노드 IAM Role)
################################################################################

module "karpenter" {
  source  = "terraform-aws-modules/eks/aws//modules/karpenter"
  version = "~> 20.37"

  cluster_name = module.eks.cluster_name

  enable_v1_permissions = true

  # Karpenter 1.16 은 EC2NodeClass 를 지울 때 iam:ListInstanceProfiles 를 호출하는데
  # eks 모듈 v20 의 기본 컨트롤러 정책에는 없다. 없으면 EC2NodeClass 삭제(정리 단계)가 끝나지 않는다.
  iam_policy_statements = [
    {
      sid       = "KarpenterListInstanceProfiles"
      actions   = ["iam:ListInstanceProfiles"]
      resources = ["*"]
    }
  ]

  enable_pod_identity             = true
  create_pod_identity_association = true

  node_iam_role_use_name_prefix = false
  node_iam_role_name            = "${local.name}-karpenter-node"
  node_iam_role_additional_policies = {
    AmazonSSMManagedInstanceCore = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
  }

  tags = local.tags
}

data "aws_ecrpublic_authorization_token" "token" {
  provider = aws.virginia
}

resource "helm_release" "karpenter" {
  namespace           = "kube-system"
  name                = "karpenter"
  repository          = "oci://public.ecr.aws/karpenter"
  repository_username = data.aws_ecrpublic_authorization_token.token.user_name
  repository_password = data.aws_ecrpublic_authorization_token.token.password
  chart               = "karpenter"
  version             = var.karpenter_version
  wait                = true

  values = [
    yamlencode({
      nodeSelector = {
        "karpenter.sh/controller" = "true"
      }
      dnsPolicy = "Default"
      settings = {
        clusterName       = module.eks.cluster_name
        clusterEndpoint   = module.eks.cluster_endpoint
        interruptionQueue = module.karpenter.queue_name
      }
    })
  ]

  depends_on = [module.eks]
}
