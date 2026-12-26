variable "region" {
  description = "AWS 리전 (GPU 인스턴스 g6/g6e 를 쓸 수 있는 리전을 고른다)"
  type        = string
  default     = "us-west-2"
}

variable "cluster_name" {
  description = "EKS 클러스터 이름 (S3 버킷, ECR, IAM 이름 접두사로도 쓰인다)"
  type        = string
  default     = "data-on-eks"
}

variable "cluster_version" {
  description = "EKS Kubernetes 버전"
  type        = string
  default     = "1.36"
}

variable "karpenter_version" {
  description = "Karpenter Helm 차트 버전"
  type        = string
  default     = "1.16.0"
}

variable "vpc_cidr" {
  type    = string
  default = "10.0.0.0/16"
}
