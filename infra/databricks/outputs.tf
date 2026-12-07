output "workspace_url" {
  value = "https://${azurerm_databricks_workspace.main.workspace_url}"
}

output "access_connector_id" {
  value = azurerm_databricks_access_connector.lake.id
}
