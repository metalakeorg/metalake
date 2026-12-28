output "region" {
  value = var.region
}

output "state_bucket" {
  description = "Terraform's state, this stack's and the testbed's."
  value       = aws_s3_bucket.this["state"].id
}

output "data_bucket" {
  description = "The generated Parquet files, their manifests and seeding reports."
  value       = aws_s3_bucket.this["data"].id
}

output "results_bucket" {
  description = "Every session's raw log, analysis and figures."
  value       = aws_s3_bucket.this["results"].id
}
