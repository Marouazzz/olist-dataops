# Values that Terraform reads from terraform.tfvars.
variable "postgres_user" {
  description = "PostgreSQL user name"
  type        = string
  default     = "olist"
}

variable "postgres_db" {
  description = "PostgreSQL database name"
  type        = string
  default     = "olist"
}

variable "postgres_password" {
  description = "PostgreSQL password"
  type        = string
  sensitive   = true

  # Airflow puts this password inside a connection URL, where symbols can break it.
  validation {
    condition     = can(regex("^[A-Za-z0-9]{12,}$", var.postgres_password))
    error_message = "Use at least 12 characters, with only letters and numbers."
  }
}

variable "discord_webhook_url" {
  description = "Discord address for Grafana alerts (can stay empty until step 3)"
  type        = string
  sensitive   = true
  default     = ""
}
