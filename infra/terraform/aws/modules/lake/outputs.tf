output "bucket" {
  description = "Lake bucket name (Lakekeeper's warehouse storage profile)"
  value       = aws_s3_bucket.lake.id
}

output "bucket_arn" {
  description = "Lake bucket ARN"
  value       = aws_s3_bucket.lake.arn
}
