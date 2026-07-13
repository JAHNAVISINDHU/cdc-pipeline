#!/bin/bash
# setup-debezium.sh
# Registers the Debezium PostgreSQL connector with the Kafka Connect REST API.
set -e

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTOR_NAME="${DEBEZIUM_CONNECTOR_NAME:-products-connector}"

POSTGRES_USER="${POSTGRES_USER:-user}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-password}"
POSTGRES_DB="${POSTGRES_DB:-products_db}"

echo "Waiting for Kafka Connect to become available at ${CONNECT_URL} ..."
until curl -s -o /dev/null "${CONNECT_URL}/connectors"; do
  echo "  ...still waiting"
  sleep 3
done
echo "Kafka Connect is available."

echo "Registering Debezium PostgreSQL connector '${CONNECTOR_NAME}' ..."

HTTP_STATUS=$(curl -s -o /tmp/debezium_register_response.json -w "%{http_code}" \
  -X POST \
  -H "Content-Type: application/json" \
  "${CONNECT_URL}/connectors" \
  -d @- <<EOF
{
  "name": "${CONNECTOR_NAME}",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "${POSTGRES_USER}",
    "database.password": "${POSTGRES_PASSWORD}",
    "database.dbname": "${POSTGRES_DB}",
    "database.server.name": "pg-server",
    "topic.prefix": "pg-server",
    "table.include.list": "public.products",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_products_slot",
    "publication.autocreate.mode": "filtered",
    "tombstones.on.delete": "true",
    "decimal.handling.mode": "double",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "include.schema.changes": "false"
  }
}
EOF
)

echo "HTTP status: ${HTTP_STATUS}"
cat /tmp/debezium_register_response.json
echo ""

if [ "${HTTP_STATUS}" = "201" ] || [ "${HTTP_STATUS}" = "200" ]; then
  echo "Connector registered successfully."
elif [ "${HTTP_STATUS}" = "409" ]; then
  echo "Connector already exists (409). Continuing."
else
  echo "WARNING: Unexpected HTTP status ${HTTP_STATUS} while registering connector."
fi

echo ""
echo "Checking connector status ..."
sleep 3
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status"
echo ""
