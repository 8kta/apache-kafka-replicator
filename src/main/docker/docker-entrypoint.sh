#!/usr/bin/env bash
# Writes the Connect worker config from CONNECT_* environment variables and starts a distributed worker.
#
#   CONNECT_BOOTSTRAP_SERVERS=kafka:9092   ->  bootstrap.servers=kafka:9092
#   CONNECT_OFFSET_FLUSH_INTERVAL_MS=10000 ->  offset.flush.interval.ms=10000
#   One "_" becomes ".", "__" becomes "_" and "___" becomes "-" (for the rare keys that contain them).
#
# METRICS_PORT (default 9404) is where Prometheus metrics are served; set it to "" to turn them off.
set -euo pipefail

CONFIG_FILE=/opt/replicator/connect-worker.properties

if [[ -z "${CONNECT_BOOTSTRAP_SERVERS:-}" ]]; then
    echo "CONNECT_BOOTSTRAP_SERVERS must be set (the Kafka cluster that stores Connect's state; usually the target)" >&2
    exit 1
fi

: "${CONNECT_GROUP_ID:=kafka-replicator}"
: "${CONNECT_CONFIG_STORAGE_TOPIC:=_${CONNECT_GROUP_ID}-configs}"
: "${CONNECT_OFFSET_STORAGE_TOPIC:=_${CONNECT_GROUP_ID}-offsets}"
: "${CONNECT_STATUS_STORAGE_TOPIC:=_${CONNECT_GROUP_ID}-status}"
: "${CONNECT_KEY_CONVERTER:=org.apache.kafka.connect.converters.ByteArrayConverter}"
: "${CONNECT_VALUE_CONVERTER:=org.apache.kafka.connect.converters.ByteArrayConverter}"
: "${CONNECT_HEADER_CONVERTER:=org.apache.kafka.connect.converters.ByteArrayConverter}"
: "${CONNECT_LISTENERS:=http://0.0.0.0:8083}"
: "${CONNECT_REST_ADVERTISED_HOST_NAME:=$(hostname)}"
: "${CONNECT_PLUGIN_PATH:=/opt/connectors}"
export CONNECT_GROUP_ID CONNECT_CONFIG_STORAGE_TOPIC CONNECT_OFFSET_STORAGE_TOPIC CONNECT_STATUS_STORAGE_TOPIC \
    CONNECT_KEY_CONVERTER CONNECT_VALUE_CONVERTER CONNECT_HEADER_CONVERTER CONNECT_LISTENERS \
    CONNECT_REST_ADVERTISED_HOST_NAME CONNECT_PLUGIN_PATH

: > "$CONFIG_FILE"
while IFS='=' read -r name value; do
    key="${name#CONNECT_}"
    key="${key,,}"
    key="${key//___/-}"
    key="${key//__/@@}"
    key="${key//_/.}"
    key="${key//@@/_}"
    printf '%s=%s\n' "$key" "$value" >> "$CONFIG_FILE"
done < <(env | grep -E '^CONNECT_[A-Z0-9_]+=' | sort)

echo "Connect worker configuration:"
grep -viE '(password|secret|jaas)' "$CONFIG_FILE" | sed 's/^/  /'

METRICS_PORT="${METRICS_PORT-9404}"
if [[ -n "$METRICS_PORT" ]]; then
    export KAFKA_OPTS="${KAFKA_OPTS:-} -javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=${METRICS_PORT}:/opt/jmx-exporter/jmx-exporter.yml"
fi

exec /opt/kafka/bin/connect-distributed.sh "$CONFIG_FILE"
