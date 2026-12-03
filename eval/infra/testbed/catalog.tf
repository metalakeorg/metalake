# The catalog: RDS for PostgreSQL 17 with the pre-registration's parameters. Its password is AWS's to keep, in
# Secrets Manager: it is never in this code nor in the state. A testbed's catalog is disposable: no backups, no final
# snapshot, no deletion protection.

resource "aws_db_parameter_group" "catalog" {
  name        = local.name
  family      = "postgres17"
  description = "MetaLake's catalog for ${var.experiment}: commit timestamps and pg_stat_statements"

  # TT-1: MetaLake refuses a PostgreSQL that keeps no commit timestamps.
  parameter {
    name         = "track_commit_timestamp"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "shared_preload_libraries"
    value        = "pg_stat_statements"
    apply_method = "pending-reboot"
  }

  # The statements the client sends; those nested in the protocol's functions are timed in their caller.
  parameter {
    name  = "pg_stat_statements.track"
    value = "top"
  }
}

resource "aws_db_subnet_group" "catalog" {
  name       = local.name
  subnet_ids = [for subnet in aws_subnet.catalog : subnet.id]
}

resource "aws_db_instance" "catalog" {
  identifier     = local.name
  engine         = "postgres"
  engine_version = var.postgres_version
  instance_class = var.catalog_instance_class

  allocated_storage = var.catalog_storage_gb
  storage_type      = "gp3"
  storage_encrypted = true

  db_name                     = "lake"
  username                    = "metalake"
  manage_master_user_password = true

  availability_zone      = var.availability_zone
  multi_az               = false
  db_subnet_group_name   = aws_db_subnet_group.catalog.name
  vpc_security_group_ids = [aws_security_group.catalog.id]
  publicly_accessible    = false
  parameter_group_name   = aws_db_parameter_group.catalog.name

  auto_minor_version_upgrade   = false
  backup_retention_period      = 0
  skip_final_snapshot          = true
  deletion_protection          = false
  performance_insights_enabled = false
  apply_immediately            = true
}
