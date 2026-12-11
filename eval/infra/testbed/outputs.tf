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

output "service_instance_id" {
  description = "The service host, reached through SSM; null without one."
  value       = var.service_host ? aws_instance.service[0].id : null
}

output "service_private_ip" {
  description = "The service host's address, from the engine host; null without one."
  value       = var.service_host ? aws_instance.service[0].private_ip : null
}
