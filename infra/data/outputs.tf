output "resource_group_name" {
  value = azurerm_resource_group.data.name
}

output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "storage_account_id" {
  value = azurerm_storage_account.lake.id
}

output "bronze_blob_url" {
  value = "https://${azurerm_storage_account.lake.name}.blob.core.windows.net/bronze"
}
