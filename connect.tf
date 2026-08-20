locals {
  bootstrap_servers = trimprefix(confluent_kafka_cluster.main.bootstrap_endpoint, "SASL_SSL://")
  sr_url            = data.confluent_schema_registry_cluster.essentials.rest_endpoint
  kafka_api_key     = confluent_api_key.connector_kafka_api_key.id
  kafka_api_secret  = confluent_api_key.connector_kafka_api_key.secret
  sr_api_key        = confluent_api_key.connector_schema_registry_api_key.id
  sr_api_secret     = confluent_api_key.connector_schema_registry_api_key.secret
  jaas              = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${local.kafka_api_key}\" password=\"${local.kafka_api_secret}\";"
  sr_user_info      = "${local.sr_api_key}:${local.sr_api_secret}"

  mysql_database = "mydb"
  mysql_table    = "team"

  # Debezium publishes to <topic.prefix><topic.delimiter><db><topic.delimiter><table>.
  # topic.delimiter defaults to "." — setting it to "_" lands records straight on the
  # Tableflow-enabled topic, so no RegexRouter is needed.
  debezium_topic_delimiter = "_"
  debezium_topic_name = join(local.debezium_topic_delimiter, [
    var.debezium_topic_prefix,
    local.mysql_database,
    local.mysql_table,
  ])
}

resource "local_file" "connect_env" {
  filename        = "${path.module}/connect/.env"
  file_permission = "0600"
  content         = <<-EOT
    BOOTSTRAP_SERVERS=${local.bootstrap_servers}
    SCHEMA_REGISTRY_URL=${local.sr_url}
    SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO=${local.sr_user_info}
    BASIC_AUTH_CREDENTIALS_SOURCE=USER_INFO
    SASL_JAAS_CONFIG=${local.jaas}
    KAFKA_API_KEY=${local.kafka_api_key}
    KAFKA_API_SECRET=${local.kafka_api_secret}
    CONNECT_GROUP_ID=${var.connect_group_id}
    CONNECT_CONFIG_STORAGE_TOPIC=${confluent_kafka_topic.connect_configs.topic_name}
    CONNECT_OFFSET_STORAGE_TOPIC=${confluent_kafka_topic.connect_offsets.topic_name}
    CONNECT_STATUS_STORAGE_TOPIC=${confluent_kafka_topic.connect_status.topic_name}
    CDC_TOPIC_NAME=${var.cdc_topic_name}
    SCHEMA_HISTORY_TOPIC=${var.schema_history_topic_name}
    DEBEZIUM_TOPIC_PREFIX=${var.debezium_topic_prefix}
  EOT
}

resource "local_file" "connector_json" {
  filename        = "${path.module}/connect/connector.json"
  file_permission = "0600"
  content = jsonencode({
    "connector.class"        = "io.debezium.connector.mysql.MySqlConnector"
    "tasks.max"              = "1"
    "database.hostname"      = "mysql"
    "database.port"          = "3306"
    "database.user"          = "debezium"
    "database.password"      = "dbz"
    "database.server.id"     = "223344"
    "database.include.list"  = local.mysql_database
    "table.include.list"     = "${local.mysql_database}.${local.mysql_table}"
    "database.ssl.mode"      = "disabled"
    "topic.prefix"           = var.debezium_topic_prefix
    "topic.delimiter"        = local.debezium_topic_delimiter
    "include.schema.changes" = "false"
    "tombstones.on.delete"   = "false"
    "snapshot.mode"          = "when_needed"
    "time.precision.mode"    = "connect"
    "decimal.handling.mode"  = "double"

    "schema.history.internal.kafka.bootstrap.servers"                        = local.bootstrap_servers
    "schema.history.internal.kafka.topic"                                    = var.schema_history_topic_name
    "schema.history.internal.producer.security.protocol"                     = "SASL_SSL"
    "schema.history.internal.producer.sasl.mechanism"                        = "PLAIN"
    "schema.history.internal.producer.sasl.jaas.config"                      = local.jaas
    "schema.history.internal.producer.ssl.endpoint.identification.algorithm" = "https"
    "schema.history.internal.consumer.security.protocol"                     = "SASL_SSL"
    "schema.history.internal.consumer.sasl.mechanism"                        = "PLAIN"
    "schema.history.internal.consumer.sasl.jaas.config"                      = local.jaas
    "schema.history.internal.consumer.ssl.endpoint.identification.algorithm" = "https"

    "key.converter"                                        = "org.apache.kafka.connect.json.JsonConverter"
    "key.converter.schemas.enable"                         = "false"
    "value.converter"                                      = "io.confluent.connect.avro.AvroConverter"
    "value.converter.schema.registry.url"                  = local.sr_url
    "value.converter.basic.auth.credentials.source"        = "USER_INFO"
    "value.converter.schema.registry.basic.auth.user.info" = local.sr_user_info
    "value.converter.auto.register.schemas"                = "true"
    "value.converter.use.latest.version"                   = "false"
    "value.converter.connect.meta.data"                    = "false"

    #   unwrap      : envelope -> the `after` struct. Debezium builds that struct as an
    #                 OPTIONAL schema (TableSchemaBuilder ends with `valSchemaBuilder.optional()`),
    #                 and ExtractField returns `field.schema()` verbatim, so the flag survives.
    #                 Debezium's own ExtractNewRecordState must NOT be used here: it calls
    #                 addFields() unconditionally on the insert/update path, which rebuilds the
    #                 schema through SchemaUtil.copySchemaBasics(). That helper copies name,
    #                 version, doc and parameters but NOT `optional`, so the flag is lost and
    #                 flatten below has nothing to propagate.
    #   dropdeletes : a delete/truncate envelope has after == null, so unwrap emits a null value.
    #                 Tableflow in APPEND mode suspends on null-valued records, so drop them.
    #   flatten     : rebuilds the struct and pushes ancestor optionality down onto every leaf,
    #                 so MySQL NOT NULL columns land as Avro ["null", T] / default null.
    #                 That optionality is what keeps Tableflow from suspending.
    #   tfb         : re-adds the bootstrap column. Tableflow refuses column DELETIONS just as
    #                 firmly as required additions, so tf_bootstrap has to survive forever once
    #                 the placeholder schema has been materialized. Must run AFTER flatten:
    #                 InsertField rebuilds the schema through copySchemaBasics too, but by then
    #                 each leaf carries its own optional flag, so only the (now irrelevant)
    #                 top-level flag is lost. static.value is mandatory in Kafka 3.6 — an empty
    #                 string keeps the column present and semantically empty.
    "predicates"                       = "isNullValue"
    "predicates.isNullValue.type"      = "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone"
    "transforms"                       = "unwrap,dropdeletes,flatten,tfb"
    "transforms.unwrap.type"           = "org.apache.kafka.connect.transforms.ExtractField$Value"
    "transforms.unwrap.field"          = "after"
    "transforms.dropdeletes.type"      = "org.apache.kafka.connect.transforms.Filter"
    "transforms.dropdeletes.predicate" = "isNullValue"
    "transforms.flatten.type"          = "org.apache.kafka.connect.transforms.Flatten$Value"
    "transforms.flatten.delimiter"     = "_"
    "transforms.tfb.type"              = "org.apache.kafka.connect.transforms.InsertField$Value"
    "transforms.tfb.static.field"      = "tf_bootstrap"
    "transforms.tfb.static.value"      = ""

    "topic.creation.enable"                     = "true"
    "topic.creation.default.replication.factor" = "3"
    "topic.creation.default.partitions"         = "1"
  })

  # Without a RegexRouter the connector writes wherever Debezium's naming strategy points,
  # so that name has to be the topic Tableflow was enabled on.
  lifecycle {
    precondition {
      condition     = var.cdc_topic_name == local.debezium_topic_name
      error_message = "cdc_topic_name must equal ${local.debezium_topic_name}, the topic Debezium publishes to."
    }
  }

  depends_on = [
    confluent_kafka_topic.cdc,
    confluent_kafka_topic.schema_history,
    confluent_tableflow_topic.cdc,
  ]
}
