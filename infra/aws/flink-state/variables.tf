variable "aws_region" {
  description = "AWS Region for the Flink state bucket."
  type        = string
}

variable "bucket_name" {
  description = "Globally unique name for the dedicated Flink state bucket."
  type        = string
}

variable "flink_role_name" {
  description = "Optional name of an existing Flink workload role in this AWS account."
  type        = string
  default     = null
}
