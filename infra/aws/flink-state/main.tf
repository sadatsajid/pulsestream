terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

locals {
  state_prefixes = ["checkpoints", "savepoints", "ha"]
}

resource "aws_s3_bucket" "state" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket = aws_s3_bucket.state.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "require_tls" {
  bucket = aws_s3_bucket.state.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.state.arn, "${aws_s3_bucket.state.arn}/*"]
      Condition = {
        Bool = { "aws:SecureTransport" = "false" }
      }
    }]
  })
}

resource "aws_iam_policy" "flink_state" {
  name        = "${var.bucket_name}-flink-state"
  description = "Allow Flink to manage checkpoints, savepoints, and HA state in its dedicated bucket."
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "InspectStateBucket"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation", "s3:ListBucket"]
        Resource = aws_s3_bucket.state.arn
      },
      {
        Sid    = "ManageStateObjects"
        Effect = "Allow"
        Action = ["s3:AbortMultipartUpload", "s3:DeleteObject", "s3:GetObject", "s3:PutObject"]
        # S3A can probe each directory key before listing or writing below it.
        Resource = flatten([
          for prefix in local.state_prefixes : [
            "${aws_s3_bucket.state.arn}/${prefix}",
            "${aws_s3_bucket.state.arn}/${prefix}/*",
          ]
        ])
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "flink_state" {
  count = var.flink_role_name == null ? 0 : 1

  role       = var.flink_role_name
  policy_arn = aws_iam_policy.flink_state.arn
}
