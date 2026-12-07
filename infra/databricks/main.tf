# Workspace and lake access only. Jobs are added once the Spark code exists.

# lake is read only here
data "azurerm_storage_account" "lake" {
  name                = var.lake_storage_account_name
  resource_group_name = var.lake_resource_group_name
}

resource "azurerm_resource_group" "databricks" {
  name     = "rg-${var.project}-databricks"
  location = var.location
}

# premium is required for Unity Catalog
resource "azurerm_databricks_workspace" "main" {
  name                        = "dbw-${var.project}"
  resource_group_name         = azurerm_resource_group.databricks.name
  location                    = azurerm_resource_group.databricks.location
  sku                         = "premium"
  managed_resource_group_name = "rg-${var.project}-databricks-managed"

  # secure cluster connectivity adds a NAT gateway that bills while idle
  custom_parameters {
    no_public_ip = false
  }
}

# identity Unity Catalog uses to reach the lake, no keys
resource "azurerm_databricks_access_connector" "lake" {
  name                = "dbac-${var.project}-lake"
  resource_group_name = azurerm_resource_group.databricks.name
  location            = azurerm_resource_group.databricks.location

  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_role_assignment" "connector_blob_contributor" {
  scope                = data.azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.lake.identity[0].principal_id
}
