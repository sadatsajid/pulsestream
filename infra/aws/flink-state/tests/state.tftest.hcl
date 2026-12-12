mock_provider "aws" {
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::pulsestream-test-flink-state"
    }
  }

  mock_resource "aws_iam_policy" {
    defaults = {
      arn = "arn:aws:iam::123456789012:policy/pulsestream-test-flink-state"
    }
  }
}

variables {
  aws_region  = "us-east-1"
  bucket_name = "pulsestream-test-flink-state"
}

run "protect_the_bucket_and_scope_the_workload_policy" {
  command = apply

  assert {
    condition = (
      aws_s3_bucket_public_access_block.state.block_public_acls &&
      aws_s3_bucket_public_access_block.state.block_public_policy &&
      aws_s3_bucket_public_access_block.state.ignore_public_acls &&
      aws_s3_bucket_public_access_block.state.restrict_public_buckets
    )
    error_message = "The state bucket must block public access."
  }

  assert {
    condition     = one(one(aws_s3_bucket_server_side_encryption_configuration.state.rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    error_message = "The state bucket must use S3-managed encryption."
  }

  assert {
    condition = (
      jsondecode(aws_s3_bucket_policy.require_tls.policy).Statement[0].Effect == "Deny" &&
      jsondecode(aws_s3_bucket_policy.require_tls.policy).Statement[0].Principal == "*" &&
      jsondecode(aws_s3_bucket_policy.require_tls.policy).Statement[0].Action == "s3:*" &&
      jsondecode(aws_s3_bucket_policy.require_tls.policy).Statement[0].Condition.Bool["aws:SecureTransport"] == "false" &&
      toset(jsondecode(aws_s3_bucket_policy.require_tls.policy).Statement[0].Resource) == toset([
        aws_s3_bucket.state.arn,
        "${aws_s3_bucket.state.arn}/*",
      ])
    )
    error_message = "The state bucket must deny plaintext S3 requests."
  }

  assert {
    condition = (
      length(jsondecode(aws_iam_policy.flink_state.policy).Statement) == 2 &&
      jsondecode(aws_iam_policy.flink_state.policy).Statement[0].Effect == "Allow" &&
      jsondecode(aws_iam_policy.flink_state.policy).Statement[0].Resource == aws_s3_bucket.state.arn &&
      toset(jsondecode(aws_iam_policy.flink_state.policy).Statement[0].Action) == toset([
        "s3:GetBucketLocation",
        "s3:ListBucket",
      ])
    )
    error_message = "Bucket permissions must be limited to discovery and listing for the state bucket."
  }

  assert {
    condition = (
      jsondecode(aws_iam_policy.flink_state.policy).Statement[1].Effect == "Allow" &&
      toset(jsondecode(aws_iam_policy.flink_state.policy).Statement[1].Action) == toset([
        "s3:AbortMultipartUpload",
        "s3:DeleteObject",
        "s3:GetObject",
        "s3:PutObject",
      ]) &&
      toset(jsondecode(aws_iam_policy.flink_state.policy).Statement[1].Resource) == toset([
        "arn:aws:s3:::pulsestream-test-flink-state/checkpoints",
        "arn:aws:s3:::pulsestream-test-flink-state/checkpoints/*",
        "arn:aws:s3:::pulsestream-test-flink-state/savepoints",
        "arn:aws:s3:::pulsestream-test-flink-state/savepoints/*",
        "arn:aws:s3:::pulsestream-test-flink-state/ha",
        "arn:aws:s3:::pulsestream-test-flink-state/ha/*",
      ])
    )
    error_message = "Object access must contain only the S3 state operations scoped to the three state prefixes."
  }

  assert {
    condition = (
      length(aws_iam_role_policy_attachment.flink_state) == 0 &&
      output.flink_state_uris.checkpoints == "s3://pulsestream-test-flink-state/checkpoints" &&
      output.flink_state_uris.savepoints == "s3://pulsestream-test-flink-state/savepoints" &&
      output.flink_state_uris.ha == "s3://pulsestream-test-flink-state/ha"
    )
    error_message = "The default plan must expose the three state URIs and leave role attachment explicit."
  }
}

run "attach_to_the_supplied_workload_role" {
  command = apply

  variables {
    flink_role_name = "pulsestream-flink-runtime"
  }

  assert {
    condition = (
      length(aws_iam_role_policy_attachment.flink_state) == 1 &&
      aws_iam_role_policy_attachment.flink_state[0].role == "pulsestream-flink-runtime" &&
      aws_iam_role_policy_attachment.flink_state[0].policy_arn == output.flink_state_policy_arn
    )
    error_message = "The managed policy must attach only to the supplied workload role."
  }
}
