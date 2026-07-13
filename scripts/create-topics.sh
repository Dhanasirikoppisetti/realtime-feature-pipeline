#!/bin/bash
set -euo pipefail

until kafka-topics --bootstrap-server kafka:29092 --list >/dev/null 2>&1; do
  sleep 2
done

kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic user-events \
  --partitions 3 \
  --replication-factor 1

kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic content-metadata \
  --partitions 1 \
  --replication-factor 1 \
  --config cleanup.policy=compact

kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic feature-store \
  --partitions 1 \
  --replication-factor 1 \
  --config cleanup.policy=compact