variable "subscription_id" {
  description = "Azure subscription ID (TF_VAR_subscription_id)."
  type        = string
}

variable "location" {
  description = "Workspace region, same as the lake."
  type        = string
  default     = "eastus2"
}

variable "project" {
  description = "Short name used in resource names."
  type        = string
  default     = "mtapipe"
}

variable "lake_storage_account_name" {
  description = "Lake storage account (infra/data output)."
  type        = string
}

variable "lake_resource_group_name" {
  description = "Lake resource group (infra/data output)."
  type        = string
}
