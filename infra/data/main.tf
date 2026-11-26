# Own root and resource group: the collector can be rebuilt without touching the data.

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

  # 30 day recovery for deleted blobs and containers
  blob_properties {
    delete_retention_policy {
      days = 30
    }
    container_delete_retention_policy {
      days = 30
    }
  }

  # blocks terraform destroy
  lifecycle {
    prevent_destroy = true
  }
}

# medallion layers
resource "azurerm_storage_data_lake_gen2_filesystem" "layer" {
  for_each           = toset(["bronze", "silver", "gold"])
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}

# owner access for the CLI and notebooks
resource "azurerm_role_assignment" "me_blob_contributor" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

# Azure blocks account deletion while the lock exists
resource "azurerm_management_lock" "lake" {
  name       = "lock-do-not-delete-lake"
  scope      = azurerm_storage_account.lake.id
  lock_level = "CanNotDelete"
  notes      = "Holds the only copy of the raw MTA snapshots. Remove this lock by hand to delete."

  depends_on = [azurerm_storage_data_lake_gen2_filesystem.layer]
}
