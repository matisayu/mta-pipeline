terraform {
  required_version = ">= 1.6"

  # settings from ../backend.hcl, state key passed per root
  backend "azurerm" {}

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

# signs in with the az login session
provider "databricks" {
  host      = var.workspace_url
  auth_type = "azure-cli"
}
