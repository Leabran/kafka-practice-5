#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

CONNECT_URL="http://localhost:8083"

echo "Registering Debezium connector pg-connector..."
curl -sS -X PUT \
  -H "Content-Type: application/json" \
  --data @connectors/pg-connector-config.json \
  "$CONNECT_URL/connectors/pg-connector/config" >/dev/null

sleep 3
curl -sS "$CONNECT_URL/connectors/pg-connector/status"
echo
