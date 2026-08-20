# Snowflake Horizon + Tableflow Iceberg REST Catalog

data "confluent_organization" "main" {}

locals {
  tableflow_irc_endpoint = format(
    "https://tableflow.%s.azure.confluent.cloud/iceberg/catalog/organizations/%s/environments/%s",
    var.kafka_cluster_region,
    data.confluent_organization.main.id,
    confluent_environment.main.id
  )

  snowflake_db_name      = var.snowflake_database_name
  snowflake_schema_name  = var.snowflake_schema_name
  snowflake_volume_name  = var.snowflake_external_volume_name
  snowflake_catalog_name = var.snowflake_catalog_integration_name

  snowflake_iceberg_table_name = upper(replace(var.cdc_topic_name, "-", "_"))

  snowflake_storage_base_url = format(
    "azure://%s.blob.core.windows.net/%s/",
    azurerm_storage_account.adls.name,
    azurerm_storage_container.confluent_data.name
  )

  snowflake_azure_multi_tenant_app_name = try(
    snowflake_external_volume.tableflow.describe_output[0].storage_locations[0].azure_storage_location[0].azure_multi_tenant_app_name,
    null
  )
  snowflake_azure_consent_url = try(
    snowflake_external_volume.tableflow.describe_output[0].storage_locations[0].azure_storage_location[0].azure_consent_url,
    null
  )
  snowflake_azure_app_display_name = local.snowflake_azure_multi_tenant_app_name != null ? split("_", local.snowflake_azure_multi_tenant_app_name)[0] : null
}

resource "snowflake_database" "tableflow" {
  name = local.snowflake_db_name
}

resource "snowflake_schema" "confluent" {
  database = snowflake_database.tableflow.name
  name     = local.snowflake_schema_name
}

resource "snowflake_external_volume" "tableflow" {
  name         = local.snowflake_volume_name
  allow_writes = "false"

  storage_location {
    storage_location_name = "tableflow-azure-location"
    storage_provider      = "AZURE"
    storage_base_url      = local.snowflake_storage_base_url
    azure_tenant_id       = var.customer_azure_tenant_id
  }

  depends_on = [
    azurerm_storage_container.confluent_data,
    azurerm_role_assignment.blob_contributor,
  ]
}

data "azuread_service_principal" "snowflake" {
  count        = var.snowflake_azure_consent_completed ? 1 : 0
  display_name = local.snowflake_azure_app_display_name

  depends_on = [snowflake_external_volume.tableflow]
}

resource "azurerm_role_assignment" "snowflake_blob_contributor" {
  count = var.snowflake_azure_consent_completed ? 1 : 0

  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azuread_service_principal.snowflake[0].object_id
}

resource "snowflake_catalog_integration_iceberg_rest" "tableflow" {
  count = var.snowflake_azure_consent_completed ? 1 : 0

  name                     = local.snowflake_catalog_name
  enabled                  = true
  catalog_namespace        = confluent_kafka_cluster.main.id
  refresh_interval_seconds = var.snowflake_catalog_refresh_interval_seconds
  comment                  = "Tableflow Iceberg REST Catalog"

  rest_config {
    catalog_uri      = local.tableflow_irc_endpoint
    catalog_api_type = "PUBLIC"
  }

  oauth_rest_authentication {
    oauth_client_id      = confluent_api_key.tableflow_api_key.id
    oauth_client_secret  = confluent_api_key.tableflow_api_key.secret
    oauth_allowed_scopes = ["catalog"]
  }

  depends_on = [
    azurerm_role_assignment.snowflake_blob_contributor,
  ]
}

resource "snowflake_grant_privileges_to_account_role" "usage_catalog" {
  count = var.snowflake_azure_consent_completed ? 1 : 0

  account_role_name = var.snowflake_working_role
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "INTEGRATION"
    object_name = snowflake_catalog_integration_iceberg_rest.tableflow[0].name
  }
}

resource "snowflake_grant_privileges_to_account_role" "usage_volume" {
  account_role_name = var.snowflake_working_role
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "EXTERNAL VOLUME"
    object_name = snowflake_external_volume.tableflow.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "usage_database" {
  account_role_name = var.snowflake_working_role
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.tableflow.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "usage_schema" {
  account_role_name = var.snowflake_working_role
  privileges        = ["USAGE"]
  on_schema {
    schema_name = snowflake_schema.confluent.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "create_iceberg_table" {
  account_role_name = var.snowflake_working_role
  privileges        = ["CREATE ICEBERG TABLE"]
  on_schema {
    schema_name = snowflake_schema.confluent.fully_qualified_name
  }
}

resource "time_sleep" "tableflow_irc_ready" {
  count = var.snowflake_azure_consent_completed ? 1 : 0

  create_duration = "${var.tableflow_irc_ready_delay_seconds}s"

  depends_on = [
    confluent_tableflow_topic.cdc,
    snowflake_catalog_integration_iceberg_rest.tableflow,
  ]
}

resource "snowflake_execute" "cdc_iceberg_table" {
  count = var.snowflake_azure_consent_completed ? 1 : 0

  execute = <<-SQL
    CREATE OR REPLACE ICEBERG TABLE ${local.snowflake_db_name}.${local.snowflake_schema_name}.${local.snowflake_iceberg_table_name}
      EXTERNAL_VOLUME    = '${local.snowflake_volume_name}'
      CATALOG            = '${local.snowflake_catalog_name}'
      CATALOG_TABLE_NAME = '${var.cdc_topic_name}'
      AUTO_REFRESH       = TRUE
      COMMENT            = 'Tableflow topic ${var.cdc_topic_name}'
  SQL

  revert = "DROP ICEBERG TABLE IF EXISTS ${local.snowflake_db_name}.${local.snowflake_schema_name}.${local.snowflake_iceberg_table_name}"

  query = "SHOW ICEBERG TABLES LIKE '${local.snowflake_iceberg_table_name}' IN SCHEMA ${local.snowflake_db_name}.${local.snowflake_schema_name}"

  depends_on = [
    snowflake_database.tableflow,
    snowflake_schema.confluent,
    snowflake_grant_privileges_to_account_role.usage_catalog,
    snowflake_grant_privileges_to_account_role.usage_volume,
    snowflake_grant_privileges_to_account_role.create_iceberg_table,
    snowflake_catalog_integration_iceberg_rest.tableflow,
    confluent_tableflow_topic.cdc,
    azurerm_role_assignment.snowflake_blob_contributor,
    time_sleep.tableflow_irc_ready,
  ]
}
