#!/usr/bin/env bash
set -euo pipefail

K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

echo "==> Creando topic 'iocs' (compactado, estado de indicadores)"
$K --create --if-not-exists --topic iocs \
   --partitions 1 --replication-factor 1 \
   --config cleanup.policy=compact \
   --config min.cleanable.dirty.ratio=0.1 \
   --config segment.ms=60000 \
   --config delete.retention.ms=60000

echo "==> Creando topic 'eventos' (telemetria de red, 24h de retencion)"
$K --create --if-not-exists --topic eventos \
   --partitions 3 --replication-factor 1 \
   --config retention.ms=86400000

echo "==> Creando topic 'alertas' (7 dias de retencion)"
$K --create --if-not-exists --topic alertas \
   --partitions 1 --replication-factor 1 \
   --config retention.ms=604800000

echo "==> Topics existentes:"
$K --list