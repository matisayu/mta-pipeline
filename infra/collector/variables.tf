variable "subscription_id" {
  description = "Azure subscription ID. Set with the TF_VAR_subscription_id environment variable."
  type        = string
}

variable "location" {
  description = "Azure region for the collector. West US 2 because the Y1 plan quota was not usable in East US 2. The lake stays in East US 2 and the Function writes to it across regions."
  type        = string
  default     = "westus2"
}

variable "project" {
  description = "Short project name used in resource names. Lowercase letters and numbers only."
  type        = string
  default     = "mtapipe"
}

variable "lake_storage_account_name" {
  description = "Output storage_account_name from infra/data."
  type        = string
}

variable "lake_resource_group_name" {
  description = "Output resource_group_name from infra/data."
  type        = string
}

variable "alert_email" {
  description = "Where the stale-data alert is emailed."
  type        = string
}

variable "feed_url" {
  description = "MTA NQRW GTFS-Realtime feed URL."
  type        = string
  default     = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-nqrw"
}
