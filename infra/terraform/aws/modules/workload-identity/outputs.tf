output "role_arns" {
  description = "IAM role ARN per principal"
  value       = { for k, r in aws_iam_role.this : k => r.arn }
}
