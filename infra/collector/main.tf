# The collector: an Azure Function that saves one raw snapshot to bronze every 30 seconds.
# Everything here can be destroyed and rebuilt. The data lake is in infra/data and is not touched.

resource "random_string" "suffix" {
  length  = 5
  special = false
  upper   = false
}

# The lake is only read, never managed, from this folder.
data "azurerm_storage_account" "lake" {
  name                = var.lake_storage_account_name
  resource_group_name = var.lake_resource_group_name
}

resource "azurerm_resource_group" "collector" {
  name     = "rg-${var.project}-collector"
  location = var.location
}

# The Functions runtime needs its own small storage account for internal bookkeeping.
resource "azurerm_storage_account" "runtime" {
  name                            = "st${var.project}fn${random_string.suffix.result}"
  resource_group_name             = azurerm_resource_group.collector.name
  location                        = azurerm_resource_group.collector.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
}

# Logs. The daily cap stops a bug from running up a bill.
resource "azurerm_log_analytics_workspace" "collector" {
  name                = "log-${var.project}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  sku                 = "PerGB2018"
  retention_in_days   = 30
  daily_quota_gb      = 0.2
}

resource "azurerm_application_insights" "collector" {
  name                = "appi-${var.project}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  workspace_id        = azurerm_log_analytics_workspace.collector.id
  application_type    = "other"
}

# Y1 is the Consumption plan: you pay per execution, with a monthly free grant.
resource "azurerm_service_plan" "collector" {
  name                = "asp-${var.project}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  os_type             = "Linux"
  sku_name            = "Y1"
}

resource "azurerm_linux_function_app" "collector" {
  name                        = "func-${var.project}-collector-${random_string.suffix.result}"
  resource_group_name         = azurerm_resource_group.collector.name
  location                    = azurerm_resource_group.collector.location
  service_plan_id             = azurerm_service_plan.collector.id
  storage_account_name        = azurerm_storage_account.runtime.name
  storage_account_access_key  = azurerm_storage_account.runtime.primary_access_key
  functions_extension_version = "~4"
  https_only                  = true

  # The Function signs in to the lake as itself. No keys or connection strings.
  identity {
    type = "SystemAssigned"
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.collector.connection_string

    application_stack {
      python_version = "3.11"
    }
  }

  app_settings = {
    LAKE_ACCOUNT_URL = "https://${data.azurerm_storage_account.lake.name}.blob.core.windows.net"
    LAKE_CONTAINER   = "bronze"
    FEED_URL         = var.feed_url
  }
}

# The Function may add blobs to the lake. It cannot delete the account or change settings.
resource "azurerm_role_assignment" "collector_blob_contributor" {
  scope                = data.azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_function_app.collector.identity[0].principal_id
}

# Freshness alert: email when no "snapshot_saved" log line appeared in 15 minutes.
# It fires for every kind of failure: the Function stopped, the feed is down, or writes fail.
resource "azurerm_monitor_action_group" "email" {
  name                = "ag-${var.project}-email"
  resource_group_name = azurerm_resource_group.collector.name
  short_name          = "mtapipe"

  email_receiver {
    name          = "owner"
    email_address = var.alert_email
  }
}

resource "azurerm_monitor_scheduled_query_rules_alert_v2" "stale" {
  name                 = "alert-${var.project}-snapshots-stale"
  resource_group_name  = azurerm_resource_group.collector.name
  location             = azurerm_resource_group.collector.location
  description          = "No raw snapshot was saved to bronze in the last 15 minutes."
  severity             = 1
  enabled              = true
  evaluation_frequency = "PT5M"
  window_duration      = "PT15M"
  scopes               = [azurerm_application_insights.collector.id]

  # The table may not exist yet right after the first deploy.
  skip_query_validation = true

  criteria {
    query                   = <<-QUERY
      traces
      | where message startswith "snapshot_saved"
      | summarize saved = count()
    QUERY
    time_aggregation_method = "Total"
    metric_measure_column   = "saved"
    operator                = "LessThan"
    threshold               = 1
  }

  action {
    action_groups = [azurerm_monitor_action_group.email.id]
  }
}
