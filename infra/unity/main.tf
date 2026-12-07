# Unity Catalog access to the lake. Needs the workspace from infra/databricks.

locals {
  lake = { for c in ["bronze", "silver", "gold"] :
    c => "abfss://${c}@${var.lake_storage_account_name}.dfs.core.windows.net"
  }
}

resource "databricks_storage_credential" "lake" {
  name = "mta_lake"

  azure_managed_identity {
    access_connector_id = var.access_connector_id
  }
}

resource "databricks_external_location" "layer" {
  for_each        = local.lake
  name            = "mta_${each.key}"
  url             = "${each.value}/"
  credential_name = databricks_storage_credential.lake.name

  # raw snapshots are never changed from Databricks
  read_only = each.key == "bronze"
}

resource "databricks_catalog" "mta" {
  name         = "mta"
  storage_root = "${local.lake["silver"]}/catalog"

  depends_on = [databricks_external_location.layer]
}

resource "databricks_schema" "layer" {
  for_each     = toset(["silver", "gold"])
  catalog_name = databricks_catalog.mta.name
  name         = each.key
  storage_root = "${local.lake[each.key]}/tables"
}
