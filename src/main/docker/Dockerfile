# Kafka Connect worker with the replicator plugin and a Prometheus metrics endpoint.
# Built from target/docker by `mvn package` + `docker build -t kafka-replicator target/docker`.
FROM apache/kafka:3.7.0

COPY --chown=appuser:appuser replicator/ /opt/connectors/kafka-replicator/
COPY --chown=appuser:appuser jmx_prometheus_javaagent.jar jmx-exporter.yml /opt/jmx-exporter/
COPY --chown=appuser:appuser docker-entrypoint.sh /opt/replicator/docker-entrypoint.sh

# 8083: Connect REST API, 9404: Prometheus metrics
EXPOSE 8083 9404
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s \
    CMD wget -q -O /dev/null http://localhost:8083/ || exit 1

USER appuser
ENTRYPOINT ["bash", "/opt/replicator/docker-entrypoint.sh"]
