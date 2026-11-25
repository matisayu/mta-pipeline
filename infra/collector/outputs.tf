output "function_app_name" {
  value = azurerm_linux_function_app.collector.name
}

output "function_principal_id" {
  value = azurerm_linux_function_app.collector.identity[0].principal_id
}

output "application_insights_name" {
  value = azurerm_application_insights.collector.name
}
