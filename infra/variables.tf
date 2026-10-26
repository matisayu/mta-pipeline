variable "subscription_id" {
  description = "Azure subscription ID. Set with the TF_VAR_subscription_id environment variable."
  type        = string
}

variable "location" {
  description = "Azure region for all resources."
  type        = string
  default     = "eastus2"
}

variable "project" {
  description = "Short project name used in resource names. Lowercase letters and numbers only."
  type        = string
  default     = "mtapipe"
}

variable "environment" {
  description = "Environment name used in resource names."
  type        = string
  default     = "dev"
}
