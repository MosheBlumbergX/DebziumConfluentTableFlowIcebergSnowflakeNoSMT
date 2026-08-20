variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret"
  type        = string
  sensitive   = true
}

variable "confluent_environment_name" {
  description = "Confluent environment display name"
  type        = string
  default     = "nosmt-dbz-tableflow"
}

variable "kafka_cluster_display_name" {
  description = "Kafka cluster display name"
  type        = string
  default     = "nosmt-dbz-tableflow"
}

variable "kafka_cluster_availability" {
  description = "SINGLE_ZONE or MULTI_ZONE"
  type        = string
  default     = "MULTI_ZONE"
}

variable "kafka_cluster_cloud" {
  description = "AWS, GCP, or AZURE"
  type        = string
  default     = "AZURE"
}

variable "kafka_cluster_region" {
  description = "Cluster region (must match Azure storage)"
  type        = string
  default     = "eastus2"
}

variable "customer_azure_tenant_id" {
  description = "Azure tenant ID for the Confluent provider integration"
  type        = string
}

variable "azure_subscription_id" {
  description = "Azure subscription for ADLS Gen2"
  type        = string
}

variable "azure_resource_group_name" {
  description = "Azure resource group for Tableflow storage"
  type        = string
  default     = "nosmt-confluent-rg"
}

variable "provider_integration_display_name" {
  description = "Azure provider integration display name"
  type        = string
  default     = "nosmt-azure-integration"
}

variable "storage_account_name_confluent" {
  # Deliberately has no default. Reusing a name from a recently destroyed stack
  # yields a stack where Tableflow writes fine but Snowflake fails with
  # "Unable to download parquet file", so this must be chosen per deployment.
  # Generate one with: echo "nosmttf$(openssl rand -hex 4)"
  description = "ADLS account name (globally unique, 3-24 lowercase alphanumeric, not recently used)"
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{3,24}$", var.storage_account_name_confluent))
    error_message = "Must be 3-24 lowercase alphanumeric characters."
  }
}

variable "storage_container_name_confluent" {
  description = "ADLS container for Iceberg data"
  type        = string
  default     = "nosmt-debezium-data"
}

variable "service_account_app_manager_display_name" {
  type    = string
  default = "nosmt-dbz-app-manager"
}

variable "service_account_connector_display_name" {
  type    = string
  default = "nosmt-dbz-connect-sa"
}

variable "service_account_tableflow_display_name" {
  type    = string
  default = "nosmt-dbz-tableflow-sa"
}

variable "api_key_app_manager_display_name" {
  type    = string
  default = "nosmt-dbz-app-manager-kafka-api-key"
}

variable "api_key_app_manager_schema_registry_display_name" {
  type    = string
  default = "nosmt-dbz-app-manager-sr-api-key"
}

variable "api_key_connector_kafka_display_name" {
  type    = string
  default = "nosmt-dbz-connect-kafka-api-key"
}

variable "api_key_connector_schema_registry_display_name" {
  type    = string
  default = "nosmt-dbz-connect-sr-api-key"
}

variable "api_key_tableflow_display_name" {
  type    = string
  default = "nosmt-dbz-tableflow-api-key"
}

variable "cdc_topic_name" {
  description = "Tableflow-enabled CDC topic"
  type        = string
  default     = "nosmt_mydb_team"
}

variable "schema_history_topic_name" {
  description = "Debezium schema history topic"
  type        = string
  default     = "nosmt-schema-changes.mydb"
}

variable "connect_group_id" {
  description = "Kafka Connect group.id"
  type        = string
  default     = "nosmt-dbz-connect-cluster"
}

variable "debezium_topic_prefix" {
  description = "Debezium topic.prefix. With topic.delimiter=_ the connector publishes to <prefix>_<db>_<table>, which must equal cdc_topic_name."
  type        = string
  default     = "nosmt"
}

variable "snowflake_account" {
  description = "Snowflake account locator (e.g. ACCOUNT.region.azure)"
  type        = string
}

variable "snowflake_organization_name" {
  description = "Optional Snowflake organization name"
  type        = string
  default     = ""
}

variable "snowflake_account_name" {
  description = "Optional Snowflake account name (not the locator)"
  type        = string
  default     = ""
}

variable "snowflake_user" {
  description = "Snowflake user with ACCOUNTADMIN (or equivalent)"
  type        = string
}

variable "snowflake_password" {
  description = "Snowflake password"
  type        = string
  sensitive   = true
}

variable "snowflake_role" {
  description = "Role used by Terraform"
  type        = string
  default     = "ACCOUNTADMIN"
}

variable "snowflake_working_role" {
  description = "Role granted USAGE and CREATE ICEBERG TABLE"
  type        = string
  default     = "SYSADMIN"
}

variable "snowflake_database_name" {
  type    = string
  default = "NOSMT_TABLEFLOW_DB"
}

variable "snowflake_schema_name" {
  type    = string
  default = "CONFLUENT"
}

variable "snowflake_external_volume_name" {
  type    = string
  default = "NOSMT_TABLEFLOW_EXTERNAL_VOLUME"
}

variable "snowflake_catalog_integration_name" {
  type    = string
  default = "NOSMT_TABLEFLOW_CATALOG_INTEGRATION"
}

variable "snowflake_catalog_refresh_interval_seconds" {
  description = "Seconds between Snowflake IRC polls (30–86400)"
  type        = number
  default     = 30
}

variable "tableflow_irc_ready_delay_seconds" {
  description = "Wait after Tableflow is enabled before CREATE ICEBERG TABLE"
  type        = number
  default     = 120
}

variable "snowflake_azure_consent_completed" {
  description = "True after opening snowflake_azure_consent_url once in this tenant"
  type        = bool
  default     = false
}
