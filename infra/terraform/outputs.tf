output "region" {
  value = var.region
}

output "cluster_name" {
  value = module.eks.cluster_name
}

output "configure_kubectl" {
  value = "aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name}"
}

output "karpenter_node_role" {
  value = module.karpenter.node_iam_role_name
}

output "data_bucket" {
  value = aws_s3_bucket.data.bucket
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}

output "ecr_spark" {
  value = aws_ecr_repository.images["spark"].repository_url
}

output "ecr_ray" {
  value = aws_ecr_repository.images["ray"].repository_url
}

output "ecr_ray_gpu" {
  value = aws_ecr_repository.images["ray-gpu"].repository_url
}
