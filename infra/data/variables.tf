variable "subscription_id" {
  description = "Azure subscription ID (TF_VAR_subscription_id)."
  type        = string
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "eastus2"
}

variable "project" {
  description = "Short name used in resource names."
  type        = string
  default     = "mtapipe"
}

variable "lake_replication_type" {
  description = "LRS (cheapest), ZRS or GRS."
  type        = string
  default     = "LRS"

  validation {
    condition     = contains(["LRS", "ZRS", "GRS"], var.lake_replication_type)
    error_message = "Use LRS, ZRS or GRS."
  }
}
