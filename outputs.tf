output "resource-ids" {
  description = "Resource IDs, API keys, and connection details"
  value       = <<-EOT
  ============================================================================
  CONFLUENT CLOUD
  ============================================================================
  Environment ID:   ${confluent_environment.main.id}
  Kafka Cluster ID: ${confluent_kafka_cluster.main.id}
  Bootstrap:        ${local.bootstrap_servers}
  Schema Registry:  ${local.sr_url}
  CDC topic:        ${confluent_kafka_topic.cdc.topic_name}

  ============================================================================
  SERVICE ACCOUNTS AND API KEYS
  ============================================================================
  ${confluent_service_account.app_manager.display_name}:
    Service Account ID: ${confluent_service_account.app_manager.id}
    Kafka API Key:      "${confluent_api_key.app_manager_kafka_api_key.id}"
    Kafka API Secret:   "${confluent_api_key.app_manager_kafka_api_key.secret}"

  ${confluent_service_account.connector.display_name}:
    Service Account ID: ${confluent_service_account.connector.id}
    Kafka API Key:      "${confluent_api_key.connector_kafka_api_key.id}"
    SR API Key:         "${confluent_api_key.connector_schema_registry_api_key.id}"

  ${confluent_service_account.tableflow.display_name}:
    Service Account ID: ${confluent_service_account.tableflow.id}
    Tableflow API Key:  "${confluent_api_key.tableflow_api_key.id}"
    Tableflow API Secret: "${confluent_api_key.tableflow_api_key.secret}"

  ============================================================================
  AZURE
  ============================================================================
  Resource Group:      ${azurerm_resource_group.confluent.name}
  Storage Account:     ${azurerm_storage_account.adls.name}
  Storage Container:   ${azurerm_storage_container.confluent_data.name}
  EOT

  sensitive = true
}

output "kafka_cluster_id" {
  value       = confluent_kafka_cluster.main.id
  description = "Kafka cluster ID"
}

output "environment_id" {
  value       = confluent_environment.main.id
  description = "Environment ID"
}

output "kafka_bootstrap_servers" {
  value       = local.bootstrap_servers
  description = "Bootstrap servers for the local Connect worker"
}

output "schema_registry_url" {
  value       = local.sr_url
  description = "Schema Registry REST endpoint"
}

output "cdc_topic_name" {
  value       = confluent_kafka_topic.cdc.topic_name
  description = "Tableflow-enabled CDC topic"
}

output "tableflow_irc_endpoint" {
  value       = local.tableflow_irc_endpoint
  description = "Tableflow Iceberg REST Catalog endpoint"
}

output "snowflake_azure_consent_url" {
  value       = local.snowflake_azure_consent_url
  description = "Open once if this tenant has not consented Snowflake's Azure app"
}

output "snowflake_azure_multi_tenant_app_name" {
  value       = local.snowflake_azure_multi_tenant_app_name
  description = "Snowflake Azure multi-tenant app name"
}

output "snowflake_query_example" {
  description = "SQL to query the Tableflow Iceberg table in Snowflake"
  value       = <<-EOT
  ALTER ICEBERG TABLE ${local.snowflake_db_name}.${local.snowflake_schema_name}.${local.snowflake_iceberg_table_name} REFRESH;

  SELECT *
  FROM ${local.snowflake_db_name}.${local.snowflake_schema_name}.${local.snowflake_iceberg_table_name}
  LIMIT 10;
  EOT
}

output "snowflake_horizon_status" {
  description = "Horizon integration status"
  value = var.snowflake_azure_consent_completed ? (
    "Tableflow + Iceberg table should exist. Run ./connect/start.sh to inject the live value schema and data."
    ) : (
    "Open snowflake_azure_consent_url, set snowflake_azure_consent_completed=true, then terraform apply again."
  )
}

output "next_steps" {
  description = "What to do after Terraform"
  value       = <<-EOT
  ./connect/start.sh
  Then query ${local.snowflake_db_name}.${local.snowflake_schema_name}.${local.snowflake_iceberg_table_name}
  EOT
}
