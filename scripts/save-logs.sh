#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p docs
docker compose logs --no-color kafka-connect > docs/debezium-connector.log
echo "Kafka Connect log saved to: docs/debezium-connector.log"
