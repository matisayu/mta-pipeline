variable "workspace_url" {
  description = "Workspace URL (infra/databricks output)."
  type        = string
}

variable "access_connector_id" {
  description = "Lake access connector (infra/databricks output)."
  type        = string
}

variable "lake_storage_account_name" {
  description = "Lake storage account (infra/data output)."
  type        = string
}
