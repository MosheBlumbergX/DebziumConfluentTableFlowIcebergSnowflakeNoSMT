terraform {
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "2.57.0"
    }
    azuread = {
      source = "hashicorp/azuread"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.80"
    }
    local = {
      source  = "hashicorp/local"
      version = "2.4.0"
    }
    null = {
      source  = "hashicorp/null"
      version = "~> 3.2"
    }
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.0"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.13"
    }
  }
}

provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

provider "azurerm" {
  features {}
  subscription_id = var.azure_subscription_id
}

provider "azuread" {
  tenant_id = var.customer_azure_tenant_id
}

# Azure locators like ACCOUNT.region.azure still need the experimental `account` fallback.
provider "snowflake" {
  organization_name             = var.snowflake_organization_name
  account_name                  = var.snowflake_account_name
  account                       = var.snowflake_account
  experimental_features_enabled = ["PROVIDER_CONFIGURATION_ACCOUNT_FALLBACK"]
  user                          = var.snowflake_user
  password                      = var.snowflake_password
  role                          = var.snowflake_role
  authenticator                 = "Snowflake"
}

resource "confluent_environment" "main" {
  display_name = var.confluent_environment_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

data "confluent_schema_registry_cluster" "essentials" {
  environment {
    id = confluent_environment.main.id
  }

  depends_on = [
    confluent_kafka_cluster.main
  ]
}

resource "confluent_kafka_cluster" "main" {
  display_name = var.kafka_cluster_display_name
  availability = var.kafka_cluster_availability
  cloud        = var.kafka_cluster_cloud
  region       = var.kafka_cluster_region
  standard {}
  environment {
    id = confluent_environment.main.id
  }
}

resource "confluent_provider_integration_setup" "azure" {
  environment {
    id = confluent_environment.main.id
  }

  display_name = var.provider_integration_display_name
  cloud        = "AZURE"
}

resource "confluent_provider_integration_authorization" "azure" {
  provider_integration_id = confluent_provider_integration_setup.azure.id

  environment {
    id = confluent_environment.main.id
  }

  azure {
    customer_azure_tenant_id = var.customer_azure_tenant_id
  }
}

# Service accounts
resource "confluent_service_account" "app_manager" {
  display_name = var.service_account_app_manager_display_name
  description  = "Manages Kafka topics, ACLs, and Schema Registry"
}

resource "confluent_role_binding" "app_manager_kafka_cluster_admin" {
  principal   = "User:${confluent_service_account.app_manager.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.main.rbac_crn
}

resource "confluent_role_binding" "app_manager_environment_admin" {
  principal   = "User:${confluent_service_account.app_manager.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

resource "confluent_api_key" "app_manager_kafka_api_key" {
  display_name = var.api_key_app_manager_display_name
  description  = "Kafka API Key owned by app-manager"
  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.app_manager_kafka_cluster_admin
  ]
}

resource "confluent_api_key" "app_manager_schema_registry_api_key" {
  display_name = var.api_key_app_manager_schema_registry_display_name
  description  = "Schema Registry API Key owned by app-manager"
  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.essentials.id
    api_version = data.confluent_schema_registry_cluster.essentials.api_version
    kind        = data.confluent_schema_registry_cluster.essentials.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.app_manager_environment_admin
  ]
}

resource "confluent_service_account" "connector" {
  display_name = var.service_account_connector_display_name
  description  = "Local Kafka Connect worker + Debezium MySQL source producing to Confluent Cloud"
}

resource "confluent_role_binding" "connector_kafka_cluster_admin" {
  principal   = "User:${confluent_service_account.connector.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.main.rbac_crn
}

resource "confluent_role_binding" "connector_sr_resource_owner" {
  principal   = "User:${confluent_service_account.connector.id}"
  role_name   = "ResourceOwner"
  crn_pattern = "${data.confluent_schema_registry_cluster.essentials.resource_name}/subject=*"
}

resource "confluent_api_key" "connector_kafka_api_key" {
  display_name = var.api_key_connector_kafka_display_name
  description  = "Kafka API Key for local Connect / Debezium"
  owner {
    id          = confluent_service_account.connector.id
    api_version = confluent_service_account.connector.api_version
    kind        = confluent_service_account.connector.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.connector_kafka_cluster_admin
  ]
}

resource "confluent_api_key" "connector_schema_registry_api_key" {
  display_name = var.api_key_connector_schema_registry_display_name
  description  = "Schema Registry API Key for local Connect"
  owner {
    id          = confluent_service_account.connector.id
    api_version = confluent_service_account.connector.api_version
    kind        = confluent_service_account.connector.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.essentials.id
    api_version = data.confluent_schema_registry_cluster.essentials.api_version
    kind        = data.confluent_schema_registry_cluster.essentials.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.connector_sr_resource_owner
  ]
}

resource "confluent_service_account" "tableflow" {
  display_name = var.service_account_tableflow_display_name
  description  = "Service account for Tableflow operations"
}

resource "confluent_role_binding" "tableflow_kafka_cluster_admin" {
  principal   = "User:${confluent_service_account.tableflow.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.main.rbac_crn
}

resource "confluent_role_binding" "tableflow_environment_admin" {
  principal   = "User:${confluent_service_account.tableflow.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

resource "confluent_role_binding" "tableflow_schema_registry_developer_read" {
  principal   = "User:${confluent_service_account.tableflow.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_schema_registry_cluster.essentials.resource_name}/subject=*"

  depends_on = [
    data.confluent_schema_registry_cluster.essentials
  ]
}

resource "confluent_api_key" "tableflow_api_key" {
  display_name = var.api_key_tableflow_display_name
  description  = "Tableflow API Key (also used as Snowflake IRC OAuth client)"
  owner {
    id          = confluent_service_account.tableflow.id
    api_version = confluent_service_account.tableflow.api_version
    kind        = confluent_service_account.tableflow.kind
  }

  managed_resource {
    id          = "tableflow"
    api_version = "tableflow/v1"
    kind        = "Tableflow"

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.tableflow_kafka_cluster_admin,
    confluent_role_binding.tableflow_schema_registry_developer_read
  ]
}

# Azure ADLS Gen2
resource "null_resource" "confluent_azure_sp" {
  triggers = {
    app_id = confluent_provider_integration_authorization.azure.azure[0].confluent_multi_tenant_app_id
  }

  provisioner "local-exec" {
    command = <<-EOT
      set -euo pipefail
      APP_ID="${self.triggers.app_id}"
      for i in 1 2 3 4 5 6; do
        if az ad sp show --id "$APP_ID" --query id -o tsv >/dev/null 2>&1; then
          exit 0
        fi
        az ad sp create --id "$APP_ID" && exit 0 || true
        sleep 10
      done
      az ad sp show --id "$APP_ID" --query id -o tsv
    EOT
  }

  depends_on = [
    confluent_provider_integration_authorization.azure
  ]
}

data "azuread_service_principal" "confluent" {
  client_id = confluent_provider_integration_authorization.azure.azure[0].confluent_multi_tenant_app_id

  depends_on = [
    null_resource.confluent_azure_sp
  ]
}

resource "azurerm_resource_group" "confluent" {
  name     = var.azure_resource_group_name
  location = var.kafka_cluster_region
}

resource "azurerm_storage_account" "adls" {
  name                     = var.storage_account_name_confluent
  resource_group_name      = azurerm_resource_group.confluent.name
  location                 = azurerm_resource_group.confluent.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true
}

resource "azurerm_storage_container" "confluent_data" {
  name                  = var.storage_container_name_confluent
  storage_account_name  = azurerm_storage_account.adls.name
  container_access_type = "private"
}

resource "azurerm_role_assignment" "blob_contributor" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azuread_service_principal.confluent.object_id
}

resource "azurerm_role_assignment" "reader" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Reader"
  principal_id         = data.azuread_service_principal.confluent.object_id
}

# Kafka topics
resource "confluent_kafka_topic" "cdc" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = var.cdc_topic_name
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

resource "confluent_kafka_topic" "schema_history" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = var.schema_history_topic_name
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  # Unkeyed Debezium DDL records are rejected on compacted topics.
  config = {
    "cleanup.policy" = "delete"
  }
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

resource "confluent_kafka_topic" "connect_configs" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = "${var.connect_group_id}-configs"
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  config = {
    "cleanup.policy" = "compact"
  }
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

resource "confluent_kafka_topic" "connect_offsets" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = "${var.connect_group_id}-offsets"
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  config = {
    "cleanup.policy" = "compact"
  }
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

resource "confluent_kafka_topic" "connect_status" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = "${var.connect_group_id}-status"
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  config = {
    "cleanup.policy" = "compact"
  }
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

resource "confluent_kafka_acl" "connector_write_cdc" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  resource_type = "TOPIC"
  resource_name = confluent_kafka_topic.cdc.topic_name
  pattern_type  = "LITERAL"
  principal     = "User:${confluent_service_account.connector.id}"
  host          = "*"
  operation     = "WRITE"
  permission    = "ALLOW"
  rest_endpoint = confluent_kafka_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.app_manager_kafka_api_key.id
    secret = confluent_api_key.app_manager_kafka_api_key.secret
  }
}

# Generic value schema so Tableflow can enable before CDC. No key subject.
# FORWARD: the connector later adds optional source fields.
resource "confluent_schema" "placeholder_value" {
  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.essentials.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.essentials.rest_endpoint
  subject_name  = "${confluent_kafka_topic.cdc.topic_name}-value"
  format        = "AVRO"
  schema        = file("${path.module}/schemas/placeholder-value.avsc")
  hard_delete   = true
  credentials {
    key    = confluent_api_key.app_manager_schema_registry_api_key.id
    secret = confluent_api_key.app_manager_schema_registry_api_key.secret
  }

  lifecycle {
    ignore_changes = [schema]
  }
}

resource "null_resource" "subject_compatibility_forward" {
  triggers = {
    value_schema_id = confluent_schema.placeholder_value.id
    compatibility   = "FORWARD"
  }

  provisioner "local-exec" {
    command = <<-EOT
      set -euo pipefail
      SR="${data.confluent_schema_registry_cluster.essentials.rest_endpoint}"
      AUTH="${confluent_api_key.app_manager_schema_registry_api_key.id}:${confluent_api_key.app_manager_schema_registry_api_key.secret}"
      curl -sf -X PUT -u "$AUTH" \
        -H "Content-Type: application/vnd.schemaregistry.v1+json" \
        --data '{"compatibility":"FORWARD"}' \
        "$SR/config/${confluent_kafka_topic.cdc.topic_name}-value"
      echo
    EOT
  }

  depends_on = [confluent_schema.placeholder_value]
}

resource "confluent_tableflow_topic" "cdc" {
  environment {
    id = confluent_environment.main.id
  }
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  credentials {
    key    = confluent_api_key.tableflow_api_key.id
    secret = confluent_api_key.tableflow_api_key.secret
  }
  display_name  = var.cdc_topic_name
  table_formats = ["ICEBERG"]
  azure_data_lake_storage_gen_2 {
    provider_integration_id = confluent_provider_integration_authorization.azure.id
    container_name          = var.storage_container_name_confluent
    storage_account_name    = azurerm_storage_account.adls.name
  }

  depends_on = [
    confluent_provider_integration_authorization.azure,
    azurerm_storage_account.adls,
    azurerm_storage_container.confluent_data,
    azurerm_role_assignment.blob_contributor,
    azurerm_role_assignment.reader,
    data.azuread_service_principal.confluent,
    confluent_schema.placeholder_value,
    null_resource.subject_compatibility_forward,
    confluent_role_binding.tableflow_environment_admin
  ]
}
