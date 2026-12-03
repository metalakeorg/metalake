output "engine_instance_id" {
  description = "The engine host, reached through SSM."
  value       = aws_instance.engine.id
}

output "catalog_host" {
  description = "The catalog's address, from the engine host."
  value       = aws_db_instance.catalog.address
}

output "catalog_secret_arn" {
  description = "The catalog's master password, in Secrets Manager."
  value       = aws_db_instance.catalog.master_user_secret[0].secret_arn
}

output "data_bucket" {
  value = local.data_bucket
}

output "results_bucket" {
  value = local.results_bucket
}

output "region" {
  value = var.region
}
