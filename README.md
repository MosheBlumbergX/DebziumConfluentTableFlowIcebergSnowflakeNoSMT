# Debezium MySQL → Confluent Cloud Tableflow → Snowflake Horizon

Local MySQL CDC into a Confluent Cloud topic that already has Tableflow enabled, queried as Iceberg in Snowflake Horizon. There are no local Kafka brokers; Connect bootstraps the cloud cluster.

```
MySQL (Docker)
      │  binlog CDC
      ▼
Kafka Connect + Debezium  ──SASL_SSL──►  Confluent Cloud  nosmt_mydb_team
                                         Tableflow already enabled
                                                │
                                                ▼
                                         Iceberg on ADLS Gen2
                                                │
                                                ▼
                         Snowflake  NOSMT_TABLEFLOW_DB.CONFLUENT.NOSMT_MYDB_TEAM
```



## How it works

Tableflow cannot be enabled on a schemaless topic, and the source columns are unknown until Debezium starts.

1. **Terraform** registers a generic **value-only** Avro schema (`tableflow.Value` with optional `tf_bootstrap` — not a copy of any table), sets subject compatibility to **FORWARD**, and enables Tableflow. There is no key schema.
2. `./connect/start.sh` starts MySQL and Debezium. The connector unwraps CDC rows, forces every field optional, and auto-registers the live columns onto that value subject. Keys stay JSON without Schema Registry.

Required-field Avro registration suspends Tableflow. FORWARD + optional fields is what lets later `ALTER TABLE` additions succeed. This is not the usual CDC order — see **Typical production vs this demo** below.

## Schema evolution

Confluent Schema Registry checks each new Avro version against the subject’s compatibility mode **before** it is stored. Tableflow then has its own Iceberg rule on top of that.

Think of two roles: a **writer** (Debezium producing records) and a **reader** (Tableflow, already materialized on an older schema).


| Mode                            | What it guarantees                                           | Typical change that is allowed                           | Typical change that is rejected                                      |
| ------------------------------- | ------------------------------------------------------------ | -------------------------------------------------------- | -------------------------------------------------------------------- |
| **BACKWARD** (Registry default) | A consumer on the **new** schema can still read **old** data | Delete a field; add an **optional** field with a default | Add a **required** field (old records have no value for it)          |
| **FORWARD**                     | A consumer on the **old** schema can still read **new** data | Add fields (the old reader skips them)                   | Remove a field the old reader still expects, unless it had a default |
| **NONE**                        | No check                                                     | Anything                                                 | Nothing — incompatible schemas are stored anyway                     |


Adding an optional field with `default: null` is both backward and forward compatible. Adding a **required** field is at most forward compatible in the Registry, and it is the change that breaks Tableflow.

Tableflow Iceberg is stricter than the Registry: **adding a required field suspends the table**, even if the subject is `NONE` and the new schema was stored. Optional fields with defaults are the evolution Tableflow can apply.

### In this demo

Tableflow is enabled **before** Debezium knows the MySQL columns. The topic therefore starts on a generic value schema (`tf_bootstrap` only), not a copy of `mydb.team`. There is no key schema — a required Avro key becomes Iceberg `key_`* columns and suspends Tableflow the same way.

The writer then **adds** columns (`id`, `name`, `email`, `last_modified`). That is a producer-first, add-field evolution, so the subject is set to **FORWARD**: Tableflow’s existing table must keep reading newly produced records.

FORWARD is applied as a **subject-level override** on `nosmt_mydb_team-value` only (`null_resource.subject_compatibility_forward`). The registry’s global default stays `BACKWARD`, so nothing else in the environment is affected.

Debezium would otherwise register MySQL `NOT NULL` columns as required Avro fields. That would:

- fail **BACKWARD** at the Registry (old bootstrap records have no `id` / `name` / …)
- pass **NONE** (and possibly FORWARD) at the Registry, then **suspend Tableflow**

The transform chain forces every source field to `["null", …]` with `default: null` and keeps `tf_bootstrap`. The connector auto-registers that as a new value-schema version. FORWARD accepts the extra optional fields; Tableflow stays RUNNING.

Later `ALTER TABLE … ADD COLUMN` in MySQL follows the same path: optional field, FORWARD, Tableflow evolves. `NONE` is not used — it would let a required-field schema land and take the Iceberg table down.

Be clear about the division of labour, because FORWARD does less than it appears to. Since every field lands optional with `default: null`, these schemas are in fact both forward *and* backward compatible; FORWARD is simply what lets the evolution **through the Registry**. It is not what keeps Tableflow running — the optionality is. Tableflow applies its own rules on top and will suspend on a required-field addition or a column deletion no matter what the subject is set to.

With this configuration the subject should only ever gain optional fields, so Tableflow never suspends:


| Version | Registered by                                            | Fields                                                                 |
| ------- | -------------------------------------------------------- | ---------------------------------------------------------------------- |
| v1      | Terraform                                                | `tf_bootstrap`                                                         |
| v2      | first CDC record                                         | `id`, `name`, `email`, `last_modified` (all optional) + `tf_bootstrap` |
| v3      | `ALTER TABLE … ADD COLUMN nickname VARCHAR(50) NOT NULL` | adds optional `nickname`                                               |


Confirmed against a live stack: every source column lands `NULLABLE` in the Snowflake Iceberg table, `TF_BOOTSTRAP` stays present, an `ALTER TABLE … ADD COLUMN` on a `NOT NULL` column evolves the table without suspending it, and a `DELETE` appends no row.

A suspension on this path means the transform chain is wrong, not that Tableflow is being difficult. The two ways to get there are dropping `tfb` (deletes `tf_bootstrap`) and using Debezium's `ExtractNewRecordState` for `unwrap` (registers required fields) — both are covered above. **Recovering a suspended Tableflow topic** below is a debugging aid, not part of the normal run.

## How every field becomes optional

Stock Kafka Connect transforms only, no custom code:

```
predicates=isNullValue
predicates.isNullValue.type=org.apache.kafka.connect.transforms.predicates.RecordIsTombstone

transforms=unwrap,dropdeletes,flatten,tfb
transforms.unwrap.type=org.apache.kafka.connect.transforms.ExtractField$Value
transforms.unwrap.field=after
transforms.dropdeletes.type=org.apache.kafka.connect.transforms.Filter
transforms.dropdeletes.predicate=isNullValue
transforms.flatten.type=org.apache.kafka.connect.transforms.Flatten$Value
transforms.flatten.delimiter=_
transforms.tfb.type=org.apache.kafka.connect.transforms.InsertField$Value
transforms.tfb.static.field=tf_bootstrap
transforms.tfb.static.value=
```

`Flatten` is here for its optionality handling, not for flattening — the CDC payload is already flat:

- Debezium builds the row struct as **optional** — `TableSchemaBuilder` ends with `valSchemaBuilder.optional().build()` — because the envelope's `before` / `after` may be absent.
- `ExtractField` returns `field.schema()` verbatim, so that optional struct becomes the top-level value schema with the flag intact.
- `Flatten` rebuilds the schema with `buildUpdatedSchema(schema, "", builder, schema.isOptional(), …)` and computes each leaf as `optional || field.schema().isOptional()`. An optional ancestor therefore makes **every** leaf optional, including MySQL `NOT NULL` columns.
- `AvroConverter` writes optional fields as `["null", T]` with `"default": null`, which is exactly the evolution Tableflow accepts.



### Why not Debezium's `ExtractNewRecordState`

The obvious choice for `unwrap` is `io.debezium.transforms.ExtractNewRecordState`, and it **breaks this whole approach**. On the insert/update path it calls `addFields(...)` unconditionally — even when no `add.fields` are configured — and that rebuilds the value schema through `SchemaUtil.copySchemaBasics()`. That helper copies name, version, doc and parameters but **not** `optional`. The struct therefore arrives at `Flatten` as non-optional, nothing propagates, MySQL `NOT NULL` columns register as required Avro fields, and Tableflow suspends with:

```
a required field was added at 'id'. Adding required fields is
currently not compatible with Tableflow.
```

Measured against Debezium 2.5.4 and Kafka 3.6 (cp-kafka-connect 7.6.5):


| unwrap transform        | top-level after unwrap | leaf fields after `Flatten`       |
| ----------------------- | ---------------------- | --------------------------------- |
| `ExtractNewRecordState` | `optional=false`       | required — **Tableflow suspends** |
| `ExtractField$Value`    | `optional=true`        | optional, `default: null`         |


`ExtractField` gives up Debezium's delete/tombstone handling, which is what `dropdeletes` restores: a delete or truncate envelope has `after == null`, so `unwrap` emits a null value and `RecordIsTombstone` filters the record out. Tableflow in APPEND mode suspends on null-valued records, so they must not reach the topic. `include.schema.changes=false` keeps non-envelope records off the topic, which matters because `ExtractField` has no equivalent of Debezium's `isValidEnvelope` guard.

Every transform and predicate used here is on Confluent Cloud's allowed list, so the same chain works on the **fully-managed** Debezium MySQL CDC connector. On that connector `after.state.only=true` is the better `unwrap` — it strips the envelope inside the connector, so `copySchemaBasics` never touches the schema. That property does not exist on the upstream Debezium jar used here.

Caveats:

- A MySQL column with a **DDL default** (`… NOT NULL DEFAULT 'x'`) keeps that default through `Flatten`, producing an Avro default other than `null`. Tableflow does not support non-null defaults on added columns. The seed table in `mysql-init.sql` has no DDL defaults.
- `Flatten` rejects `MAP` fields. `time.precision.mode=connect` and `decimal.handling.mode=double` already keep the CDC payload to scalars.



### Why `tf_bootstrap` can never be dropped

The placeholder column looks like scaffolding that should disappear once the real columns arrive. It cannot. Tableflow refuses column **deletions** exactly as firmly as required additions — dropping it suspends the table with:

```
the field 'tf_bootstrap' was deleted. Deleting fields is
currently not compatible with Tableflow.
```

Schema Registry is not the constraint here: under FORWARD, a version that omits `tf_bootstrap` is perfectly legal, because the older reader falls back to its `null` default. Iceberg supports column drops too. Tableflow is stricter than both, so the `tfb` transform has to keep re-adding the column on every record, forever.

`static.value` is **mandatory** in Kafka 3.6 — `static.field` on its own fails config validation with `No value specified for static field`. An empty string keeps the column present and semantically empty. The inserted field is optional (`InsertField` treats an unsuffixed name as optional), so Avro still writes `["null","string"]` with `"default": null`.

Order matters: `tfb` must run **after** `flatten`. `InsertField` rebuilds the schema through `copySchemaBasics` as well, but by that point every leaf carries its own optional flag, so only the top-level flag — no longer used by anything — is lost.

### Deliberately absent

- **No** `RegexRouter`**.** Debezium publishes to `<topic.prefix><topic.delimiter><db><topic.delimiter><table>`. Setting `topic.delimiter=_` makes that `nosmt_mydb_team`, the Tableflow-enabled topic, directly. A `precondition` in `connect.tf` fails the plan if `cdc_topic_name` ever drifts from that name.
- **No** `SetSchemaMetadata`**.** Avro compatibility compares the *unqualified* record name (`SchemaCompatibility.schemaNameEquals` uses `Schema.getName()`), so Debezium's `nosmt_mydb_team.Value` already matches the bootstrap `tableflow.Value` (verified against the live registry).



### Typical production vs this demo

This repo solves a specific constraint: Tableflow must be on **before** the source columns are known, and the bootstrap schema is not a copy of `mydb.team`. That is why compatibility is FORWARD, why every CDC field is forced optional, and why there is no key schema.

The usual CDC rollout is the opposite order:

1. Start Debezium (or register the real table schema). Version 1 can use **required** fields for MySQL `NOT NULL` columns — that is normal and fine on the first schema.
2. Leave the subject on **BACKWARD** (Schema Registry default).
3. Enable Tableflow once that schema exists.
4. Later `ALTER TABLE` adds **optional** fields with defaults. Teams that run Registry day to day almost never add a required field after the table is live.

Use this demo’s FORWARD + all-optional + placeholder schema only when you cannot register the table schema before Tableflow. If the columns are known, or CDC can start first, do it the usual way.

## Prerequisites

- Terraform ≥ 1.0, Azure CLI (`az login`), Docker
- Confluent Cloud API key, Snowflake `ACCOUNTADMIN`, Azure subscription

Copy `terraform.tfvars.example` to `terraform.tfvars` and fill in credentials.

## 1. Enable Tableflow

```bash
terraform init
terraform apply
```

This creates the Confluent environment and cluster, topic `nosmt_mydb_team`, the bootstrap value schema, Tableflow Iceberg on ADLS, Connect internal topics, and the Snowflake database / volume / catalog / Iceberg table.

Terraform also writes `connect/.env` and `connect/connector.json`.

If Azure has not consented Snowflake’s app in this tenant yet:

1. `terraform output snowflake_azure_consent_url`
2. Open the URL and accept
3. Set `snowflake_azure_consent_completed = true` and apply again



## 2. Start Debezium

```bash
./connect/start.sh
```

Starts MySQL 8 (seed `mydb.team`) and a Connect worker pointed at Confluent Cloud, then creates `nosmt-debezium-mysql-source`. Rows should appear in Snowflake within a few minutes.

Stop with `./connect/stop.sh`.

## 3. Query Snowflake

```sql
ALTER ICEBERG TABLE NOSMT_TABLEFLOW_DB.CONFLUENT.NOSMT_MYDB_TEAM REFRESH;

SELECT *
FROM NOSMT_TABLEFLOW_DB.CONFLUENT.NOSMT_MYDB_TEAM
LIMIT 10;
```

`AUTO_REFRESH` polls every 30 seconds, but that only re-reads the Iceberg metadata Tableflow has already committed. Tableflow's own commit cadence is the real latency, so allow **3–6 minutes** from an insert to a visible row rather than the 30s refresh interval.

## Recovering a suspended Tableflow topic

Any schema change Tableflow rejects — a required field added, a field deleted — leaves the topic suspended, and it does **not** resume on its own once the schema is corrected. Check it with:

```bash
curl -s -u "$TF_KEY:$TF_SECRET" \
  "https://api.confluent.cloud/tableflow/v1/tableflow-topics/nosmt_mydb_team?environment=$ENV&spec.kafka_cluster=$LKC" \
  | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['status']['phase'], d['status']['error_message'])"
```

Register a corrected schema version first, then clear the suspension. Note that `environment` goes **inside** `spec`, unlike the query string:

```bash
curl -s -X PATCH -u "$TF_KEY:$TF_SECRET" \
  "https://api.confluent.cloud/tableflow/v1/tableflow-topics/nosmt_mydb_team?environment=$ENV&spec.kafka_cluster=$LKC" \
  -H 'Content-Type: application/json' \
  -d "{\"spec\":{\"environment\":{\"id\":\"$ENV\"},\"kafka_cluster\":{\"id\":\"$LKC\"},\"suspended\":false}}"
```

The topic goes `PENDING` then `RUNNING`, and backlogged records materialize on the next commit. Because Debezium will not re-snapshot under `snapshot.mode=when_needed`, force a fresh record (any `INSERT`) if you need the corrected schema registered before resuming.

## Cleanup

```bash
./connect/stop.sh
terraform destroy
```

Destroy often returns `409 Conflict` on `confluent_provider_integration_setup.azure` once the cluster is gone. Across several teardowns the pattern was: it 409s while a Tableflow topic still references the integration (once for 10+ minutes of retries), and destroys cleanly when Tableflow was already disabled. A retry sometimes clears it; this always does:

```bash
terraform state rm confluent_provider_integration_setup.azure
terraform destroy
```

Deleting the Confluent environment removes anything still inside it, so this does not orphan billable resources — the Azure resource group and storage account are already gone by this point. Do not bother diagnosing via the API: `GET /pim/v1/integrations/{id}` answers `400 "cloud provider not yet supported"` for Azure, and the list endpoint returns empty whether or not the integration exists.

## Changing the storage account on a live topic

Do not try to swap `storage_account_name_confluent` in place. Terraform will happily plan it, then fail partway through with both halves already destroyed:

```
this topic was previously enabled with another storage account. To switch
storage accounts, please disable Tableflow on this topic, wait for cleanup
to complete, then re-enable Tableflow with the new storage account.
Note: ... there is a 1 hour grace period before deletion begins
```

Snowflake blocks its side too — `The active storage location ... cannot be removed on external volume`. The storage account and Tableflow topic get destroyed before the recreate is rejected, leaving Tableflow disabled and unable to re-enable for up to an hour. Run a full `terraform destroy` / `terraform apply` instead; a new environment and topic have no prior storage association.

## Pick a new storage account name when rebuilding

`storage_account_name_confluent` must be **globally unique, and not a name you used recently**. Reusing one shortly after destroying it produces a stack where Tableflow writes correctly but Snowflake cannot read the data files:

```
100483 (22000): Unable to download parquet file: .../data/....parquet.
Make sure file exists and is accessible.
```

That error is misleading — the file is present, and everything you would suspect checks out: `SYSTEM$VERIFY_EXTERNAL_VOLUME` returns `success: true` with `azureGetUserDelegationKeyResult: PASSED`, the Snowflake principal holds `Storage Blob Data Contributor` at account scope, and the account has `publicNetworkAccess: Enabled` with `defaultAction: Allow`. It does not clear on its own; an hour of retries changed nothing. Rebuilding with a fresh name fixed it immediately.

Snowflake reads data files straight from ADLS through the external volume, while table metadata arrives over the catalog integration's REST API. That is why metadata resolves and only the parquet fetch fails.

The variable has **no default** for this reason — Terraform will refuse to plan until you set it, so a stale name cannot be inherited silently. Generate a fresh one before every `apply` that follows a `destroy`:

```bash
echo "nosmttf$(openssl rand -hex 4)"   # e.g. nosmttf3f9c1a02
```

```hcl
storage_account_name_confluent = "nosmttf3f9c1a02"
```

Do not commit `terraform.tfvars`, `acceessfile`, `connect/.env`, or `connect/connector.json`.