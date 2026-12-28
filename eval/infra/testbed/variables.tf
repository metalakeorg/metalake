variable "region" {
  description = "The foundation's region."
  type        = string
  default     = "us-east-1"
}

variable "experiment" {
  description = "The experiment this testbed serves, in its name and tags: q1, q2..."
  type        = string
  default     = "q1"

  validation {
    condition     = can(regex("^q[0-9]+$", var.experiment))
    error_message = "experiment is q followed by its number, as q1."
  }
}

variable "availability_zone" {
  description = "The zone of the engine host and of the catalog: the same one, so that no query crosses zones."
  type        = string
  default     = "us-east-1a"
}

variable "second_availability_zone" {
  description = "A second zone, only for the second subnet RDS requires in its subnet group."
  type        = string
  default     = "us-east-1b"
}

variable "engine_instance_type" {
  description = "The engine host (preregistration.toml [environment])."
  type        = string
  default     = "i3.2xlarge"
}

variable "engine_ami" {
  description = "The engine host's image. Pinned for a session; the AL2023 image current on 2026-12-03 by default."
  type        = string
  default     = "ami-000d209a4fc9822c4"
}

variable "max_lifetime_minutes" {
  description = "The engine host powers off after this long, whatever the session does; powering off terminates it."
  type        = number
  default     = 360

  validation {
    condition     = var.max_lifetime_minutes >= 30 && var.max_lifetime_minutes <= 720
    error_message = "max_lifetime_minutes is between 30 and 720."
  }
}

variable "catalog_instance_class" {
  description = "The catalog's class (preregistration.toml [environment])."
  type        = string
  default     = "db.r7g.2xlarge"
}

variable "catalog_monitoring_interval" {
  description = "Seconds between RDS Enhanced Monitoring's samples of the catalog's host; 0, the default, turns it off."
  type        = number
  default     = 0

  validation {
    condition     = contains([0, 1, 5, 10, 15, 30, 60], var.catalog_monitoring_interval)
    error_message = "catalog_monitoring_interval is one of 0, 1, 5, 10, 15, 30 or 60."
  }
}

variable "postgres_version" {
  description = "PostgreSQL's version, minor included: pinned, with no automatic minor upgrade."
  type        = string
  default     = "17.12"

  validation {
    condition     = can(regex("^17\\.[0-9]+$", var.postgres_version))
    error_message = "postgres_version is a PostgreSQL 17 minor version, as 17.12."
  }
}

variable "catalog_storage_gb" {
  description = "The catalog's gp3 storage, in GB. It holds metadata alone: the files are in S3."
  type        = number
  default     = 50
}

variable "service_host" {
  description = "A second host for a catalog service the experiment measures (Q5's Polaris); off for Q1 to Q4."
  type        = bool
  default     = false
}

variable "service_instance_type" {
  description = "The service host (preregistration.toml [environment])."
  type        = string
  default     = "i3.2xlarge"
}

variable "service_ports" {
  description = "The ports the service host takes from the engine host: Polaris's REST API and the counters sidecar."
  type        = list(number)
  default     = [8181, 9100]
}
