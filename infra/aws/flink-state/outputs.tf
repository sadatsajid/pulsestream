output "bucket_name" {
  description = "Name of the bucket dedicated to Flink state."
  value       = aws_s3_bucket.state.bucket
}

output "flink_state_policy_arn" {
  description = "ARN of the managed policy for the Flink workload role."
  value       = aws_iam_policy.flink_state.arn
}

output "flink_state_uris" {
  description = "S3 locations for Flink checkpoints, savepoints, and HA state."
  value = {
    for prefix in local.state_prefixes : prefix => "s3://${aws_s3_bucket.state.bucket}/${prefix}"
  }
}
