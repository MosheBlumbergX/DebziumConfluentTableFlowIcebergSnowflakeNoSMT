#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

CONNECTOR_NAME="nosmt-debezium-mysql-source"

if [[ ! -f .env || ! -f connector.json ]]; then
  echo "Missing connect/.env or connect/connector.json. Run terraform apply first."
  exit 1
fi

CDC_TOPIC_NAME="$(sed -n 's/^CDC_TOPIC_NAME=//p' .env)"

echo "Starting MySQL + Kafka Connect (Confluent Cloud bootstrap)..."
docker compose up -d --build

echo "Waiting for Kafka Connect REST on :8083..."
for i in $(seq 1 60); do
  if curl -sf http://localhost:8083/ >/dev/null; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "Connect did not become ready. Logs:"
    docker compose logs --tail=80 connect
    exit 1
  fi
  sleep 5
done

echo "Creating / updating ${CONNECTOR_NAME}..."
# -f alone would abort under `set -e` with no clue why; keep the body so config
# validation errors (bad SMT class, unknown property) are actually readable.
http_code="$(curl -s -o /tmp/connector-response.json -w '%{http_code}' \
  -X PUT "http://localhost:8083/connectors/${CONNECTOR_NAME}/config" \
  -H "Content-Type: application/json" \
  --data-binary @connector.json)"
if [[ "$http_code" != 2* ]]; then
  echo "Connect rejected the config (HTTP ${http_code}):"
  python3 -m json.tool /tmp/connector-response.json 2>/dev/null || cat /tmp/connector-response.json
  exit 1
fi
echo

echo "Waiting for connector task to be RUNNING..."
for i in $(seq 1 36); do
  status="$(curl -sf "http://localhost:8083/connectors/${CONNECTOR_NAME}/status" || true)"
  task_state="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get("tasks",[{}])[0].get("state",""))' "$status" 2>/dev/null || true)"
  if [[ "$task_state" == "RUNNING" ]]; then
    break
  fi
  if [[ "$task_state" == "FAILED" ]]; then
    echo "Connector task failed:"
    echo "$status"
    docker compose logs --tail=80 connect
    exit 1
  fi
  if [[ "$i" -eq 36 ]]; then
    echo "Timed out waiting for task RUNNING. Last status:"
    echo "$status"
    exit 1
  fi
  sleep 5
done

echo "Inserting an extra MySQL row so CDC continues after the snapshot..."
docker compose exec -T mysql mysql --protocol=TCP --host=127.0.0.1 --user=root --password=password --database=mydb <<'SQL'
INSERT INTO team (name, email, last_modified) VALUES ('tableflow', 'tableflow@confluent.io', NOW());
SELECT id, name, email FROM team;
SQL

echo
echo "Debezium is injecting the live value schema and rows into ${CDC_TOPIC_NAME} (Tableflow already enabled)."
echo "Query Snowflake after a minute or two:"
echo "  SELECT * FROM NOSMT_TABLEFLOW_DB.CONFLUENT.$(echo "${CDC_TOPIC_NAME}" | tr '[:lower:]-' '[:upper:]_') LIMIT 10;"
