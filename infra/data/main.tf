# The data lake lives in its own Terraform root and its own resource group, on purpose.
# Compute (the collector) can be destroyed and rebuilt without ever touching the data.

data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 5
  special = false
  upper   = false
}

resource "azurerm_resource_group" "data" {
  name     = "rg-${var.project}-data"
  location = var.location
}

resource "azurerm_storage_account" "lake" {
  name                            = "st${var.project}lake${random_string.suffix.result}"
  resource_group_name             = azurerm_resource_group.data.name
  location                        = azurerm_resource_group.data.location
  account_tier                    = "Standard"
  account_replication_type        = var.lake_replication_type
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true # turns the account into ADLS Gen2
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false

  # Deleted blobs and containers can be recovered for 30 days.
  blob_properties {
    delete_retention_policy {
      days = 30
    }
    container_delete_retention_policy {
      days = 30
    }
  }

  # Terraform refuses to plan a destroy of this resource.
  lifecycle {
    prevent_destroy = true
  }
}

# Medallion layers as containers.
resource "azurerm_storage_data_lake_gen2_filesystem" "layer" {
  for_each           = toset(["bronze", "silver", "gold"])
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}

# Lets you browse and read the lake from the CLI and later from notebooks.
resource "azurerm_role_assignment" "me_blob_contributor" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

# Azure itself refuses to delete the account while this lock exists.
resource "azurerm_management_lock" "lake" {
  name       = "lock-do-not-delete-lake"
  scope      = azurerm_storage_account.lake.id
  lock_level = "CanNotDelete"
  notes      = "Holds the only copy of the raw MTA snapshots. Remove this lock by hand to delete."

  depends_on = [azurerm_storage_data_lake_gen2_filesystem.layer]
}
