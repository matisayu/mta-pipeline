variable "subscription_id" {
  description = "Azure subscription ID (TF_VAR_subscription_id)."
  type        = string
}

variable "location" {
  description = "Collector region. Y1 quota was unavailable in eastus2."
  type        = string
  default     = "westus2"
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

variable "alert_email" {
  description = "Stale-data alert recipient."
  type        = string
}

variable "feed_url" {
  description = "NQRW feed URL."
  type        = string
  default     = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-nqrw"
}
