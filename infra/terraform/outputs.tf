output "sns_topic_arn" {
  value = aws_sns_topic.file_uploaded.arn
}

output "sqs_file_refiner_arn" {
  value = aws_sqs_queue.sqs_file_refiner_consumer.arn
}

output "sqs_file_metadata_arn" {
  value = aws_sqs_queue.sqs_file_metadata_consumer.arn
}

output "dynamodb_file_refiner_idempotency_table_name" {
  value = aws_dynamodb_table.file_refiner_idempotency.name
}

output "dynamodb_file_refiner_idempotency_table_arn" {
  value = aws_dynamodb_table.file_refiner_idempotency.arn
}

output "dynamodb_file_metadata_idempotency_table_name" {
  value = aws_dynamodb_table.file_metadata_idempotency.name
}

output "dynamodb_file_metadata_idempotency_table_arn" {
  value = aws_dynamodb_table.file_metadata_idempotency.arn
}
