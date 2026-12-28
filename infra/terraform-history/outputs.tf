output "bucket_name" {
  value = aws_s3_bucket.history.id
}

output "consumer_policy_json" {
  description = "Review before attaching to a workload role; scoped to the warehouse prefix."
  value       = data.aws_iam_policy_document.consumer_access.json
}

output "consumer_role_arn" {
  description = "Temporary credentials for this role are scoped to the history bucket."
  value       = aws_iam_role.consumer.arn
}
