variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "lambda_role_name" {
  type    = string
  default = "my-lambda-role-name-ex"
}

variable "lambda_policy_name" {
  type    = string
  default = "my-lambda-policy-name-ex"
}

variable "sqs_queue_arn" {
  type    = string
  default = "arn:aws:sqs:us-east-1:000000000000:my-queue"
}

variable "s3_bucket_name" {
  type    = string
  default = "csv-files"
}

variable "sns_topic_name" {
  type    = string
  default = "sns-file-uploaded"
}

variable "sqs_file_refiner" {
  type    = string
  default = "sqs-file-refiner-consumer"
}

variable "sqs_file_metadata" {
  type    = string
  default = "sqs-file-metadata-consumer"
}

variable "dynamodb_file_refiner_idempotency_table" {
  type    = string
  default = "ddb-file-refiner-idempotency"
}

variable "dynamodb_file_metadata_idempotency_table" {
  type    = string
  default = "ddb-file-metadata-idempotency"
}
