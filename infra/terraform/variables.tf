variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "env" {
  type    = string
  default = "prod"
}

variable "project" {
  type    = string
  default = "nyc-mobility"
}

variable "databricks_host" {
  type        = string
  description = "Workspace URL, e.g. https://dbc-xxxx.cloud.databricks.com"
}

variable "catalog_name" {
  type    = string
  default = "mobility"
}

variable "powerbi_group" {
  type        = string
  default     = "powerbi-readers"
  description = "Databricks account group granted read access to gold"
}

variable "monthly_budget_usd" {
  type    = number
  default = 150
}

variable "budget_alert_emails" {
  type = list(string)
}
