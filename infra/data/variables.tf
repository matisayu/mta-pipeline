variable "subscription_id" {
  description = "Azure subscription ID. Set with the TF_VAR_subscription_id environment variable."
  type        = string
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "eastus2"
}

variable "project" {
  description = "Short project name used in resource names. Lowercase letters and numbers only."
  type        = string
  default     = "mtapipe"
}

variable "lake_replication_type" {
  description = "LRS keeps 3 copies in one datacenter (cheapest). GRS also copies to a second region (about double the storage price)."
  type        = string
  default     = "LRS"

  validation {
    condition     = contains(["LRS", "ZRS", "GRS"], var.lake_replication_type)
    error_message = "Use LRS, ZRS or GRS."
  }
}
