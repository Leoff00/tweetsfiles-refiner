provider "aws" {
  region     = var.aws_region
  access_key = "test"
  secret_key = "test"

  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    s3       = "http://localhost:4566"
    sqs      = "http://localhost:4566"
    sns      = "http://localhost:4566"
    sts      = "http://localhost:4566"
    iam      = "http://localhost:4566"
    dynamodb = "http://localhost:4566"
  }
}

resource "aws_s3_bucket" "example-bucket" {
  bucket = var.s3_bucket_name
}

resource "aws_sns_topic" "file_uploaded" {
  name = var.sns_topic_name
}

resource "aws_sns_topic_policy" "file_uploaded_from_s3" {
  arn = aws_sns_topic.file_uploaded.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowS3PublishObjectCreated"
        Effect = "Allow"
        Principal = {
          Service = "s3.amazonaws.com"
        }
        Action   = "sns:Publish"
        Resource = aws_sns_topic.file_uploaded.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_s3_bucket.example-bucket.arn
          }
        }
      }
    ]
  })
}

resource "aws_s3_bucket_notification" "file_uploaded_events" {
  bucket = aws_s3_bucket.example-bucket.id

  topic {
    topic_arn     = aws_sns_topic.file_uploaded.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "raw/"
    filter_suffix = ".csv"
  }

  depends_on = [aws_sns_topic_policy.file_uploaded_from_s3]
}

resource "aws_sns_topic_subscription" "file_refiner_subscription" {
  topic_arn = aws_sns_topic.file_uploaded.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.sqs_file_refiner_consumer.arn

  raw_message_delivery = true
}

resource "aws_sns_topic_subscription" "file_metadata_subscription" {
  topic_arn = aws_sns_topic.file_uploaded.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.sqs_file_metadata_consumer.arn

  raw_message_delivery = true
}

resource "aws_sqs_queue" "sqs_file_refiner_consumer" {
  name                      = var.sqs_file_refiner
  delay_seconds             = 0
  max_message_size          = 2048
  message_retention_seconds = 86400
  receive_wait_time_seconds = 0

  tags = {
    created_by = "terraform"
    author     = "leozinn"
  }
}

resource "aws_sqs_queue" "sqs_file_metadata_consumer" {
  name                      = var.sqs_file_metadata
  delay_seconds             = 0
  max_message_size          = 2048
  message_retention_seconds = 86400
  receive_wait_time_seconds = 0

  tags = {
    created_by = "terraform"
    author     = "leozinn"
  }
}

resource "aws_dynamodb_table" "file_refiner_idempotency" {
  name         = var.dynamodb_file_refiner_idempotency_table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "idempotency_key"
  range_key    = "record_type"

  attribute {
    name = "idempotency_key"
    type = "S"
  }

  attribute {
    name = "record_type"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  tags = {
    created_by = "terraform"
    author     = "leozinn"
    consumer   = "file-refiner"
  }
}

resource "aws_dynamodb_table" "file_metadata_idempotency" {
  name         = var.dynamodb_file_metadata_idempotency_table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "idempotency_key"
  range_key    = "record_type"

  attribute {
    name = "idempotency_key"
    type = "S"
  }

  attribute {
    name = "record_type"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  tags = {
    created_by = "terraform"
    author     = "leozinn"
    consumer   = "file-metadata"
  }
}

resource "aws_sqs_queue_policy" "file_refiner_policy" {
  queue_url = aws_sqs_queue.sqs_file_refiner_consumer.id
  policy = jsonencode({
    Version = "2012-10-17"
    Id      = "${aws_sqs_queue.sqs_file_refiner_consumer.arn}/SQSDefaultPolicy"
    Statement = [
      {
        Sid    = "Allow-SNS-SendMessage-To-Refiner"
        Effect = "Allow"
        Principal = {
          Service = "sns.amazonaws.com"
        }
        Action   = "sqs:SendMessage"
        Resource = aws_sqs_queue.sqs_file_refiner_consumer.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_sns_topic.file_uploaded.arn
          }
        }
      }
    ]
  })
}

resource "aws_sqs_queue_policy" "file_metadata_policy" {
  queue_url = aws_sqs_queue.sqs_file_metadata_consumer.id
  policy = jsonencode({
    Version = "2012-10-17"
    Id      = "${aws_sqs_queue.sqs_file_metadata_consumer.arn}/SQSDefaultPolicy"
    Statement = [
      {
        Sid    = "Allow-SNS-SendMessage-To-Metadata"
        Effect = "Allow"
        Principal = {
          Service = "sns.amazonaws.com"
        }
        Action   = "sqs:SendMessage"
        Resource = aws_sqs_queue.sqs_file_metadata_consumer.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_sns_topic.file_uploaded.arn
          }
        }
      }
    ]
  })
}
