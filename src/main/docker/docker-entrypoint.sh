#!/usr/bin/env bash
# Writes the Connect worker config from CONNECT_* environment variables and starts a distributed worker.
#
#   CONNECT_BOOTSTRAP_SERVERS=kafka:9092   ->  bootstrap.servers=kafka:9092
#   CONNECT_OFFSET_FLUSH_INTERVAL_MS=10000 ->  offset.flush.interval.ms=10000
#   One "_" becomes ".", "__" becomes "_" and "___" becomes "-" (for the rare keys that contain them).
#
# METRICS_PORT (default 9404) is where Prometheus metrics are served; set it to "" to turn them off.
#
# Dedicated mode: connector configs (*.properties or *.json) in REPLICATOR_CONNECTORS_DIR (default
# /etc/replicator/connectors) are created or updated once the worker is up; the container stops if one is
# rejected. Configs can read environment variables with ${env:NAME}.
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
# ${env:NAME} and ${file:path:key} in connector configs, so secrets can stay out of the files
: "${CONNECT_CONFIG_PROVIDERS:=env,file}"
: "${CONNECT_CONFIG_PROVIDERS_ENV_CLASS:=org.apache.kafka.common.config.provider.EnvVarConfigProvider}"
: "${CONNECT_CONFIG_PROVIDERS_FILE_CLASS:=org.apache.kafka.common.config.provider.FileConfigProvider}"
export CONNECT_CONFIG_PROVIDERS CONNECT_CONFIG_PROVIDERS_ENV_CLASS CONNECT_CONFIG_PROVIDERS_FILE_CLASS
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

CONNECTORS_DIR="${REPLICATOR_CONNECTORS_DIR:-/etc/replicator/connectors}"
if ! compgen -G "$CONNECTORS_DIR/*.properties" >/dev/null && ! compgen -G "$CONNECTORS_DIR/*.json" >/dev/null; then
    exec /opt/kafka/bin/connect-distributed.sh "$CONFIG_FILE"
fi

# Dedicated mode: run the worker, submit the connectors, then stay attached to the worker
/opt/kafka/bin/connect-distributed.sh "$CONFIG_FILE" &
WORKER_PID=$!
trap 'kill -TERM "$WORKER_PID" 2>/dev/null' TERM INT
PORT="$(echo "$CONNECT_LISTENERS" | sed -E 's#.*:([0-9]+).*#\1#')"
if ! java -cp "/opt/connectors/kafka-replicator/*" com.octavalo.kafka.connector.tools.ConnectorSubmitter \
        "http://localhost:${PORT}" "$CONNECTORS_DIR"; then
    echo "[replicator] stopping: a connector config was rejected" >&2
    kill -TERM "$WORKER_PID"
    wait "$WORKER_PID"
    exit 1
fi
wait "$WORKER_PID"
