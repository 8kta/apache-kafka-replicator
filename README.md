# Apache Kafka Replicator Connector

A Kafka Connect source connector for replicating data from one Kafka cluster to another. This connector consumes messages from a source Kafka topic and produces them to a target Kafka cluster, preserving message keys, values, headers, partitions, and timestamps.

## Project Structure

```
apache-kafka-replicator/
├── src/
│   ├── main/
│   │   ├── java/com/octavalo/kafka/connector/
│   │   │   ├── CustomSourceConnector.java       # Connector: topic discovery, task configs, validation
│   │   │   ├── CustomSourceTask.java            # Task: consumes from the source, hands records to Connect
│   │   │   ├── CustomSourceConnectorConfig.java # Configuration, including SASL/SSL settings
│   │   │   ├── TopicSelector.java               # Which source topics are replicated
│   │   │   ├── TopicNamer.java                  # Target topic names (topic.rename.format)
│   │   │   ├── TopicManager.java                # Creates, expands and syncs target topics
│   │   │   └── ReplicatorMetrics.java           # JMX metrics per task and partition
│   │   ├── docker/                              # Dockerfile, entrypoint, Prometheus exporter rules
│   │   └── resources/
│   │       └── custom-source-connector.properties
│   └── test/java/com/octavalo/kafka/connector/
│       ├── *Test.java                           # Unit tests (mvn test)
│       └── it/*IT.java                          # End-to-end tests with Docker (mvn verify)
├── pom.xml
└── README.md
```

## Components

### Replication Connector
- **CustomSourceConnector**: Main connector class that manages replication tasks
- **CustomSourceTask**: Task that consumes from source Kafka cluster and produces to target cluster
- **CustomSourceConnectorConfig**: Configuration management with source cluster connection settings

## Features

- **Cross-cluster replication**: Replicate data from one Kafka cluster to another, or between topics of the same cluster
- **Topic selection**: By name, regular expression and exclude list; new matching topics are picked up automatically
- **Topic renaming**: Target topic names from a pattern such as `dc1.${topic}`
- **Exactly-once delivery**: Optional, with Kafka Connect 3.3+ (records and offsets committed in one transaction)
- **Safe by default**: Connectors whose converters would re-encode the data are rejected
- **Target topic management**: Missing target topics are created with the source's partitions, replication factor and configs; too-small topics are expanded; config changes are synced
- **Preserve message integrity**: Maintains original keys, values, and headers
- **Partition preservation**: Option to maintain source partition assignment
- **Timestamp preservation**: Option to keep original message timestamps
- **Offset management**: Automatic offset tracking and resumption
- **Security support**: SASL/SSL authentication for source cluster
- **Configurable performance**: Tunable batch sizes and poll intervals
- **Consumer failover**: Consumer group offsets are translated to the target cluster, so applications can switch clusters and continue where they were
- **Two-way replication**: Provenance headers stop records from looping between clusters that replicate to each other
- **Start position**: Resume from Connect's offsets or from a source consumer group; progress is committed to the source group so lag shows in standard tools
- **Schema Registry translation**: With a registry per cluster, schemas are registered in the target and schema IDs rewritten
- **ACL sync**: Topic ACLs follow the topics to the target cluster (read-only on the copies)
- **Heartbeats**: Replication liveness is measured end to end, even when topics are idle
- **Monitoring**: Replication latency, throughput and lag per task and per source partition, over JMX and Prometheus
- **Dedicated mode**: The Docker image creates connectors from config files at startup; no Connect REST calls needed
- **Docker image**: A Connect worker with the plugin and a Prometheus endpoint, configured through environment variables

## Prerequisites

- Java 11 or higher
- Apache Maven 3.6+
- Apache Kafka 3.6.0 or compatible version
- Kafka Connect runtime environment

## Building the Project

1. Clone the repository:
```bash
cd /Users/octavalo/Documents/projects/apache-kafka-replicator
```

2. Build the project with Maven:
```bash
mvn clean package
```

3. The compiled JAR will be available at:
```
target/kafka-connector-1.0.0-jar-with-dependencies.jar
```

## Configuration

### Connector Configuration

Edit `src/main/resources/custom-source-connector.properties`:

```properties
name=kafka-replicator-connector
connector.class=com.octavalo.kafka.connector.CustomSourceConnector
tasks.max=1

# Source Kafka cluster configuration
source.bootstrap.servers=source-kafka-broker:9092
source.topic=source-topic-name
source.group.id=kafka-replicator-connector
source.security.protocol=PLAINTEXT

# Target topic configuration
target.topic=target-topic-name

# Performance tuning
poll.timeout.ms=1000
max.poll.records=500

# Data preservation options
preserve.partitions=true
preserve.timestamps=true
```

**Configuration Parameters:**

**Required:**
- `source.bootstrap.servers`: Bootstrap servers for the source Kafka cluster
- One or more of `source.topic`, `topics`, `topics.regex` (see topic selection below)

**Converters (required):** the connector hands Kafka Connect raw bytes. These three settings must be in the connector config, otherwise Connect rejects the connector when it is created (the connector can't see the worker's defaults, and any other converter re-encodes the data, e.g. `JsonConverter` wraps every value in JSON):
```properties
key.converter=org.apache.kafka.connect.converters.ByteArrayConverter
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter
header.converter=org.apache.kafka.connect.converters.ByteArrayConverter
```
Set `converter.check=false` to allow other converters anyway.

**Schema Registry:** records are copied byte for byte, including the schema ID that Avro/Protobuf/JSON Schema serializers put in front of each value. There are two ways to set this up:
- **One registry for both clusters** (or the target's registry is a synced copy, e.g. Confluent Schema Linking): nothing to configure.
- **A registry per cluster:** set `schema.registry.source.url` and `schema.registry.target.url` (plus `schema.registry.source.basic.auth.user.info` / `schema.registry.target.basic.auth.user.info` if needed). For each record in Confluent's wire format (byte 0, then a 4-byte schema ID), the connector registers the schema in the target registry and rewrites the ID; the payload is not touched, and records not in that format are copied unchanged.
  - Subjects: a schema registered under `<topic>-key` / `<topic>-value` goes to the renamed topic's subject (`dc1.orders-value`); other subjects (record-name strategies) keep their name. Referenced schemas (Avro references, Protobuf imports, JSON Schema `$ref`) are registered first, under their own subjects.
  - IDs are cached per task, so the registries are only called the first time a schema is seen.
  - Keys are translated too unless `schema.registry.translate.keys=false`.
  - If a registry can't be reached, the task reads the batch again and retries; nothing is skipped. If the target registry rejects a schema (e.g. its compatibility rules), the task fails with the registry's message.
  - A schema ID the source registry doesn't know is left as it is (the bytes only looked like the wire format), with one warning per ID.


**Topic selection and naming:**
- `topics`: Comma-separated source topic names.
- `topics.regex`: Java regular expression; every source topic whose whole name matches is replicated.
- `topics.exclude`: Comma-separated regular expressions; matching topics are never replicated, even when listed or matched. Internal topics (`__*`, `_connect*`, `connect-configs/offsets/status`, `_schemas`, `_confluent*`) are always skipped unless named explicitly in `topics`.
- `topic.rename.format`: Target topic name, with `${topic}` replaced by the source topic name (default `${topic}`), e.g. `dc1.${topic}`. Must contain `${topic}` when more than one topic can be replicated.
- `topic.poll.interval.ms`: How often new, deleted or changed source topics are picked up (default `120000`). Tasks are reconfigured when the set of topics changes.
- `source.topic` / `target.topic`: The original single-topic settings, still supported. `target.topic` only works with `source.topic` alone.

*Changing `topic.rename.format` on an existing connector:* offsets belong to the source partitions, so the connector carries on where it was and only new records go to the new target names; nothing is re-copied and the old target topics are left as they are. To copy everything under the new names, create a new connector (offsets are kept per connector name). On a single cluster, add the old naming pattern to `topics.exclude` first: the connector recognises its own output only by the current format, so a regex like `orders.*` would otherwise pick up the old copies (`orders.copy` → `orders.copy.replica`).

**Target topic management** (active only when `target.bootstrap.servers` is set; enabling one explicitly without it is rejected):
- `topic.auto.create`: Create missing target topics with the source's partition count, replication factor and topic-level configs (default `true`).
- `topic.auto.resize`: With `preserve.partitions=true`, add partitions to target topics that have fewer than their source (default `true`). Partitions are never removed.
- `topic.config.sync`: Copy topic-level config overrides from source to target topics every `topic.poll.interval.ms` (default `true`). Settings only set on the target are kept; a setting removed from the source is not removed from the target.
- `topic.config.sync.exclude`: Extra config names never copied. Throttled-replica lists, `message.format.version`, `message.downconversion.enable` and `confluent.*` are never copied, and `min.insync.replicas` is skipped when it exceeds the target topic's replication factor.
- `topic.replication.factor`: Replication factor for created topics (default `-1`: the source's, capped at the number of target brokers).
- `topic.timestamp.type`: `CreateTime` or `LogAppendTime` for target topics (default: copy the source's setting). When set, config sync enforces it on existing topics too.
- `target.bootstrap.servers`: Bootstrap servers of the target cluster. Also enables the task-side check: a task never writes to a missing or too-small target topic. When the connector is going to create or expand it, the affected partitions are paused until it has (at most `2 × topic.poll.interval.ms + 60 s`); otherwise the task fails with a clear error.
- `target.admin.*`: Client settings for the target cluster, passed through with the prefix removed, e.g. `target.admin.security.protocol=SASL_SSL`, `target.admin.sasl.mechanism=PLAIN`, `target.admin.sasl.jaas.config=...`, `target.admin.ssl.truststore.location=...`.

**Delivery guarantee and partition assignment:**
- `partition.assignment`: `group` (default) or `static`. With `group`, tasks share the source consumer group and Kafka balances partitions between them; partitions of a failed task move to the healthy ones. With `static`, the connector gives each task a fixed set of partitions (round-robin) and reconfigures the tasks when partitions or topics change. Defaults to `static` when `exactly.once.support=required`.
- **Exactly-once** (Connect 3.3+): set `exactly.once.source.support=enabled` on every worker, and `exactly.once.support=required` on the connector (which selects static assignment). Records and their offsets are then committed in one transaction, so restarts and worker crashes cause no duplicates. Consumers of the target topics must use `isolation.level=read_committed` to skip records of aborted transactions. `exactly.once.support=required` together with `partition.assignment=group` is rejected: when partitions move between tasks of a consumer group, a task's open transaction can still hold records of a partition another task has already resumed.
- Without exactly-once, delivery is at-least-once: after a crash, records sent since the last offset commit (`offset.flush.interval.ms` on the worker, default 60 s) are copied again.

**Failover and two-way replication:**
- `offset.start`: `connect` (default) resumes each partition from the offset Kafka Connect stored, else from the offset committed in `source.group.id`, else from `auto.offset.reset` (earliest; change it with `source.consumer.auto.offset.reset`). `consumer` puts the group's committed offset first, to take over from another tool that used that group.
- `source.offset.commit` (default `true`): every few seconds, the offsets of records the target acknowledged are committed to `source.group.id`, so `kafka-consumer-groups.sh --describe --group <source.group.id>` shows the replicator's lag.
- `provenance.header.enable` (default `false`, needs `target.bootstrap.servers`): each copied record gets a `__replicator.origin` header (`<origin cluster ID>,<topic>,<partition>,<offset>`), and records whose origin is the target cluster are skipped. Turn it on for both directions when two clusters replicate the same topics to each other. A record that already has the header, because it came from a third cluster, keeps it. The skipped records count as done only once a later record of the same partition is copied, so after a restart a task may read them again (and skip them again).
- `offset.translation.enable` (default `false`, needs `target.bootstrap.servers` and `preserve.partitions=true`): consumers can fail over to the target cluster.
  - Each task records which target offset its source offsets were copied to, in the topic `_replicator-offset-syncs.<connector name>` on the target (`offset.translation.syncs.topic`; one partition, 1-day retention). It records the first record of each partition and then at most one per `offset.translation.sync.interval.ms` (default 5000).
  - Every `offset.translation.interval.ms` (default 60000), the connector reads the committed offsets of the source consumer groups selected by `offset.translation.groups` / `offset.translation.groups.exclude` (regex lists; the replicator's own group, `connect-*` and `console-consumer-*` are excluded), translates them, and commits them to the same group on the target cluster for the renamed topics.
  - It writes only to groups with no active members on the target, and never moves a group backwards. A translation never skips records: after failing over, a consumer reads again at most about one sync interval of records per partition. A committed offset older than every sync still kept (more than a day behind) is not translated.
  - Failover procedure: stop the consumers on the source, wait one translation interval, start them against the target cluster with the same `group.id`. Use `auto.offset.reset=none` the first time to be sure they start from translated offsets.

**ACL sync** (`acl.sync.enable`, default `false`, needs `target.bootstrap.servers`): every `topic.poll.interval.ms`, the topic ACLs of the replicated topics are added to their copies on the target. Following MirrorMaker 2:
- `ALLOW WRITE` is not copied and `ALLOW ALL` becomes `ALLOW READ`, so only the replicator writes to the copies; `DENY` and other entries are copied as they are.
- Literal ACLs follow the topic renaming; the wildcard `*` stays `*`; prefixed ACLs are copied only when `topic.rename.format` just adds a prefix (`dc1.${topic}`: prefix `ord` becomes `dc1.ord`).
- ACLs are only added. Removing an ACL on the source does not remove it from the target.
- Both clusters need an authorizer, and the replicator's principals need `DESCRIBE` on the source cluster's ACLs and `ALTER` on the target cluster's. Without an authorizer the sync logs a warning and turns itself off.

**Same cluster:** source and target may be the same Kafka cluster (detected by cluster ID, confirmed by shared topic IDs, so clusters with a copied cluster ID are still told apart). `topic.rename.format` must then change the topic name, otherwise the connector refuses to start, and topics the connector produces (anything matching the rename format) are never selected again, so copies are not copied.

**Other options:**
- `source.group.id`: Consumer group ID for source cluster (default: `kafka-replicator-connector`). All tasks of the connector join this one group, so the source partitions are split between them.
- `poll.timeout.ms`: Timeout for polling source cluster (default: `1000`)
- `max.poll.records`: Maximum records per poll (default: `500`)
- `preserve.partitions`: Write each record to the same partition number it had in the source (default: `true`). The target topic needs at least as many partitions as the source; with `target.bootstrap.servers` set the connector expands it or the task fails clearly, without it a too-small target topic makes the task stall silently (it stays `RUNNING` and logs nothing, because the worker's producer waits indefinitely for the partition). Set to `false` to let the target producer choose partitions.
- `preserve.timestamps`: Preserve original message timestamps (default: `true`)
- `source.consumer.*`: Extra source consumer settings, prefix removed, e.g. `source.consumer.fetch.max.bytes`. `group.id`, `enable.auto.commit` and the deserializers are managed by the connector and can't be overridden. `metadata.max.age.ms` defaults to `topic.poll.interval.ms` (at most 5 min) so new source partitions are noticed quickly.

**Security Configuration:**
- `source.security.protocol`: Security protocol - PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL (default: `PLAINTEXT`)
- `source.sasl.mechanism`: SASL mechanism - PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI
- `source.sasl.jaas.config`: Direct JAAS configuration string (most flexible)
- `source.sasl.username`: Username for SASL authentication (auto-builds JAAS config). Must be set together with `source.sasl.password` and requires `source.sasl.mechanism` to be `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; other combinations are rejected at startup. Ignored when `source.sasl.jaas.config` is set.
- `source.sasl.password`: Password for SASL authentication (auto-builds JAAS config). Quotes and backslashes are escaped automatically.
- `source.ssl.truststore.location`: Path to SSL truststore file
- `source.ssl.truststore.password`: Password for SSL truststore
- `source.ssl.keystore.location`: Path to SSL keystore file
- `source.ssl.keystore.password`: Password for SSL keystore
- `source.ssl.key.password`: Password for the key in the keystore

## Deployment

### Standalone Mode

1. Copy the JAR to Kafka Connect's plugin directory:
```bash
mkdir -p /path/to/kafka/plugins/kafka-connector
cp target/kafka-connector-1.0.0-jar-with-dependencies.jar /path/to/kafka/plugins/kafka-connector/
```

2. Update Kafka Connect worker configuration (`connect-standalone.properties`):
```properties
plugin.path=/path/to/kafka/plugins
```

3. Start the connector in standalone mode:
```bash
connect-standalone.sh config/connect-standalone.properties \
    src/main/resources/custom-source-connector.properties
```

### Distributed Mode

1. Copy the JAR to Kafka Connect's plugin directory on all worker nodes.

2. Start Kafka Connect in distributed mode:
```bash
connect-distributed.sh config/connect-distributed.properties
```

3. Deploy the connector via REST API:

**Basic Configuration:**
```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "kafka-replicator-connector",
    "config": {
      "connector.class": "com.octavalo.kafka.connector.CustomSourceConnector",
      "tasks.max": "1",
      "source.bootstrap.servers": "source-kafka:9092",
      "source.topic": "my-source-topic",
      "target.topic": "my-target-topic",
      "source.group.id": "kafka-replicator",
      "poll.timeout.ms": "1000",
      "max.poll.records": "500",
      "preserve.partitions": "true",
      "preserve.timestamps": "true",
      "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
      "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
      "header.converter": "org.apache.kafka.connect.converters.ByteArrayConverter"
    }
  }'
```

**With SASL PLAIN Authentication (Direct JAAS):**
```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "kafka-replicator-connector",
    "config": {
      "connector.class": "com.octavalo.kafka.connector.CustomSourceConnector",
      "tasks.max": "1",
      "source.bootstrap.servers": "source-kafka:9092",
      "source.topic": "my-source-topic",
      "target.topic": "my-target-topic",
      "source.security.protocol": "SASL_SSL",
      "source.sasl.mechanism": "PLAIN",
      "source.sasl.jaas.config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"user\" password=\"password\";"
    }
  }'
```

**With SASL Authentication (Simplified Username/Password):**
```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "kafka-replicator-connector",
    "config": {
      "connector.class": "com.octavalo.kafka.connector.CustomSourceConnector",
      "tasks.max": "1",
      "source.bootstrap.servers": "source-kafka:9092",
      "source.topic": "my-source-topic",
      "target.topic": "my-target-topic",
      "source.security.protocol": "SASL_SSL",
      "source.sasl.mechanism": "PLAIN",
      "source.sasl.username": "myuser",
      "source.sasl.password": "mypassword"
    }
  }'
```

**With SCRAM-SHA-256 Authentication:**
```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "kafka-replicator-connector",
    "config": {
      "connector.class": "com.octavalo.kafka.connector.CustomSourceConnector",
      "tasks.max": "1",
      "source.bootstrap.servers": "source-kafka:9092",
      "source.topic": "my-source-topic",
      "target.topic": "my-target-topic",
      "source.security.protocol": "SASL_SSL",
      "source.sasl.mechanism": "SCRAM-SHA-256",
      "source.sasl.username": "myuser",
      "source.sasl.password": "mypassword",
      "source.ssl.truststore.location": "/path/to/truststore.jks",
      "source.ssl.truststore.password": "truststore-pass"
    }
  }'
```

### Docker

`mvn package` also prepares a Docker build context in `target/docker`: a Kafka Connect worker (`apache/kafka:3.7.0`) with the plugin installed and the Prometheus JMX exporter.
```bash
mvn package -DskipTests
docker build -t kafka-replicator target/docker
docker run -d --name replicator -p 8083:8083 -p 9404:9404 \
  -e CONNECT_BOOTSTRAP_SERVERS=target-kafka:9092 \
  -e CONNECT_GROUP_ID=replicator \
  kafka-replicator
```
Then create connectors through the REST API on port 8083 as shown above.

The worker is configured with `CONNECT_*` environment variables: strip the prefix, lowercase, and `_` becomes `.` (`CONNECT_OFFSET_FLUSH_INTERVAL_MS` → `offset.flush.interval.ms`; `__` becomes `_` and `___` becomes `-` for the rare keys that need them). Only `CONNECT_BOOTSTRAP_SERVERS` is required, the cluster where Connect keeps its state (usually the target). Defaults:

| Setting | Default |
|---|---|
| `group.id` | `kafka-replicator` |
| `config/offset/status.storage.topic` | `_<group.id>-configs`, `-offsets`, `-status` |
| `key/value/header.converter` | `ByteArrayConverter` |
| `listeners` | `http://0.0.0.0:8083` |
| `rest.advertised.host.name` | the container's host name |

Workers started with the same `CONNECT_GROUP_ID` and Kafka cluster form one Connect cluster. For a single-broker test cluster, also set `CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1` (and the same for `OFFSET` and `STATUS`). For exactly-once, set `CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT=enabled`. Prometheus metrics are served on `METRICS_PORT` (default `9404`; set it empty to turn them off). The worker config is printed at startup, without settings whose name contains password, secret or jaas.

#### Dedicated mode

Put connector configs in `/etc/replicator/connectors` (or `REPLICATOR_CONNECTORS_DIR`) and the container creates or updates them once the worker is up; no REST calls needed. Each file is one connector:
- `orders-dr.properties`: connector settings, named after the file unless it sets `name`
- `payments.json`: the settings as a JSON object, or `{"name": "...", "config": {...}}`

```bash
docker run -d --name replicator -p 8083:8083 -p 9404:9404 \
  -e CONNECT_BOOTSTRAP_SERVERS=target-kafka:9092 \
  -e SOURCE_PASSWORD=... \
  -v $PWD/connectors:/etc/replicator/connectors:ro \
  kafka-replicator
```
- Values can come from the environment or files with `${env:SOURCE_PASSWORD}` or `${file:/run/secrets/source.properties:password}` (the image sets up Kafka's `EnvVarConfigProvider` and `FileConfigProvider`), so secrets stay out of the files.
- If Connect rejects a config, the container stops with Connect's message, instead of running half configured.
- Several containers with the same `CONNECT_GROUP_ID` and files form one Connect cluster and share the tasks; if one stops, the others take over its tasks.
- Removing a file does not delete its connector; use `DELETE /connectors/<name>` for that.

## Monitoring

Each task publishes JMX metrics in the `kafka.connect.replicator` domain:

| MBean | Attributes |
|---|---|
| `type=replicator-task-metrics,connector=C,task=N` | `records-replicated-rate`, `records-replicated-total`, `bytes-replicated-rate`, `bytes-replicated-total`, `replication-latency-ms-avg`, `replication-latency-ms-max`, `assigned-partitions`, `last-heartbeat-age-ms` (with heartbeats) |
| `type=replicator-partition-metrics,connector=C,task=N,topic=T,partition=P` | the same rates, totals and latencies for one source partition, plus `records-lag` |

- **Replication latency:** time from the source record's timestamp until the target cluster acknowledged the copy. It is measured from the source timestamp even with `preserve.timestamps=false`. While the connector catches up on old records it shows their age. Average and maximum cover roughly the last minute; with nothing copied in that time they are `NaN`.
- **Records lag:** records in the source partition that the task has not fetched yet (from the consumer's view of the partition's end offset). Records fetched but not yet acknowledged by the target are not included.
- **Bytes** count keys and values; headers are not included.
- Totals belong to a task instance and start again from 0 when Connect restarts a task; use `rate()` / `increase()` in Prometheus.
- **Heartbeats** (`heartbeats.enable=true`): the connector writes a record every `heartbeats.interval.ms` (default 1000) to `_replicator-heartbeats.<connector name>` on the source (`heartbeats.topic`), and it is replicated like any other topic. The task that copies it reports `last-heartbeat-age-ms`: the time since the newest heartbeat that reached the target was written. It keeps growing when anything on the way stalls (source, task, target), even if the source topics are idle, and because heartbeats flow, latency is never `NaN` while replication works. Alert on, for example, `max by (connector) (kafka_replicator_task_last_heartbeat_age_ms) > 30000`. Consumers on the target can read the heartbeats topic too.
- Records and bytes are counted when the target acknowledges them, so with exactly-once they include records of transactions that were later aborted.

With the Docker image, the same metrics are on `http://<host>:9404/metrics`:
```
kafka_replicator_task_records_replicated_total{connector="orders",task="0"} 200.0
kafka_replicator_task_replication_latency_ms_max{connector="orders",task="0"} 174.0
kafka_replicator_partition_records_lag{connector="orders",task="0",topic="orders",partition="1"} 0.0
```
Example alerts: `max by (connector) (kafka_replicator_partition_records_lag) > 10000`, or `kafka_replicator_task_replication_latency_ms_max > 60000`. Kafka Connect's own metrics (task status, errors, offset commits) and the consumer and producer metrics are exported too, under the exporter's default names (`kafka_connect_*`, `kafka_consumer_*`, `kafka_producer_*`). Without the image, attach the [Prometheus JMX exporter](https://github.com/prometheus/jmx_exporter) to your worker with `src/main/docker/jmx-exporter.yml`, or read the MBeans with any JMX tool.

## Managing Connectors

### Check connector status:
```bash
curl http://localhost:8083/connectors/kafka-replicator-connector/status
```

### List all connectors:
```bash
curl http://localhost:8083/connectors
```

### Delete a connector:
```bash
curl -X DELETE http://localhost:8083/connectors/kafka-replicator-connector
```

### Pause a connector:
```bash
curl -X PUT http://localhost:8083/connectors/kafka-replicator-connector/pause
```

### Resume a connector:
```bash
curl -X PUT http://localhost:8083/connectors/kafka-replicator-connector/resume
```

## How It Works

1. **Topic Discovery**: The connector selects source topics (`topics`, `topics.regex`, `topics.exclude`) and checks again every `topic.poll.interval.ms`. When the set changes it reconfigures the tasks
2. **Target Topics**: With `target.bootstrap.servers` set, the connector creates, expands and syncs the target topics before tasks write to them, and again on every check. This runs only in the connector, so tasks never race on topic changes
3. **Task Distribution**: Every task subscribes to the selected topics in the same consumer group (`source.group.id`), so each source partition is read by exactly one task
4. **Offset Management**: Progress is stored in Kafka Connect's offset storage, one entry per source partition (`{source_topic, source_partition}` → `{offset}`). When a task is assigned a partition it resumes from the stored offset; partitions without one start from the earliest offset. Offsets written by earlier versions of the connector (`{source_topic}` → `{partition_N}`) are still read, so upgrading does not re-copy the topic
5. **Message Polling**: Continuously polls messages from the source topics
6. **Data Preservation**: Maintains message keys, values, headers, partitions (optional), and timestamps (optional). Source records without a timestamp get one assigned by the target producer
7. **Production**: Produces messages to the target topics (named by `topic.rename.format`) via the Kafka Connect framework

**Delivery guarantee:** at-least-once by default: after a restart, crash or rebalance, records sent but whose offsets were not yet committed by Kafka Connect are replicated again. Exactly-once is available with `exactly.once.support=required` (see *Delivery guarantee and partition assignment*).

**Error handling:** temporary source-cluster errors (timeouts, broker unavailable) are retried. Permanent errors such as failed authentication or missing ACLs fail the task, so it shows up as `FAILED` in the REST API instead of retrying forever.

## Authentication Methods

### SASL/PLAIN
Simplest authentication method, suitable for development and testing.

**Option 1: Direct JAAS Configuration**
```properties
source.security.protocol=SASL_PLAINTEXT
source.sasl.mechanism=PLAIN
source.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="password";
```

**Option 2: Simplified (Auto-builds JAAS)**
```properties
source.security.protocol=SASL_PLAINTEXT
source.sasl.mechanism=PLAIN
source.sasl.username=user
source.sasl.password=password
```

### SASL/SCRAM
More secure than PLAIN, recommended for production.

```properties
source.security.protocol=SASL_SSL
source.sasl.mechanism=SCRAM-SHA-256
source.sasl.username=user
source.sasl.password=password
source.ssl.truststore.location=/path/to/truststore.jks
source.ssl.truststore.password=truststore-password
```

### SSL/TLS (Mutual Authentication)
Certificate-based authentication.

```properties
source.security.protocol=SSL
source.ssl.truststore.location=/path/to/truststore.jks
source.ssl.truststore.password=truststore-password
source.ssl.keystore.location=/path/to/keystore.jks
source.ssl.keystore.password=keystore-password
source.ssl.key.password=key-password
```

### SASL/GSSAPI (Kerberos)
For enterprise environments with Kerberos.

```properties
source.security.protocol=SASL_PLAINTEXT
source.sasl.mechanism=GSSAPI
source.sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/path/to/kafka.keytab" principal="kafka/hostname@REALM";
```

## Security Best Practices

1. **Use SSL/TLS in Production**: Always use `SASL_SSL` or `SSL` protocols for production environments
2. **Secure Credentials**: Store passwords in external secret management systems (e.g., HashiCorp Vault, AWS Secrets Manager)
3. **Use SCRAM over PLAIN**: SCRAM-SHA-256 or SCRAM-SHA-512 are more secure than PLAIN
4. **Rotate Credentials**: Regularly rotate passwords and certificates
5. **Limit Permissions**: Use Kafka ACLs to restrict connector permissions to only necessary topics
6. **Monitor Authentication**: Enable audit logging for authentication attempts

## Use Cases

- **Disaster Recovery**: Replicate critical topics to a backup cluster
- **Data Migration**: Move data from one Kafka cluster to another
- **Multi-Region Replication**: Sync data across geographically distributed clusters
- **Development/Testing**: Copy production data to non-production environments
- **Cloud Migration**: Migrate from on-premise to cloud Kafka clusters

## Customization

To adapt this connector for specific requirements:

1. **Add Message Filtering**:
   - Modify `CustomSourceTask.poll()` to filter messages based on criteria
   - Add configuration for filter rules

2. **Add Message Transformation**:
   - Implement transformation logic in the task
   - Consider using Kafka Connect SMTs (Single Message Transforms) instead

3. **Multi-Topic Replication**:
   - Extend configuration to support multiple source topics
   - Update task to handle topic routing

4. **Add Dependencies**:
   - Update `pom.xml` with any additional libraries needed

## Upgrading from the original version

Offsets stored by the original version are read automatically, and its `source.topic`/`target.topic` settings keep working, so upgrading is a jar swap. One limitation comes from the original version itself: it stored an offset for only one partition per topic (the last one it read), so for multi-partition topics the other partitions start over from the earliest offset and their records are copied again once. Nothing is lost. Single-partition topics resume exactly.

Also note that the source consumer group changes from `<source.group.id>-task-<n>` to `<source.group.id>`; the old groups can be deleted.

## Testing

Run unit tests (fast, no Docker needed):
```bash
mvn test
```

Run unit tests plus the end-to-end tests (needs Docker, takes a few minutes):
```bash
mvn verify
```

The end-to-end tests (`src/test/java/.../it/`) start two Kafka clusters and a Kafka Connect worker in Docker with Testcontainers (once, shared by all test classes), load the packaged connector jar into the worker, and drive it through the REST API.

`ReplicatorIT` checks record replication:

1. Keys, values, headers, timestamps, null keys and tombstones are copied unchanged, in the same partition and order
2. With `preserve.partitions` / `preserve.timestamps` off, the target producer picks the partition and timestamp
3. With `tasks.max=3` on a 6-partition topic, every record arrives exactly once
4. After restarting the connector mid-stream, nothing is lost or duplicated
5. A smaller target topic with `preserve.partitions=true`, `target.bootstrap.servers` set and `topic.auto.resize=false` fails the task with a clear error and writes nothing

`TopicManagementIT` checks one feature per test:

6. Topic selection: `topics.regex` picks matching topics; excluded and non-matching topics are not replicated
7. Topics created after the connector started are picked up
8. `topic.rename.format` names the target topics
9. Automatic topic creation copies partitions, replication factor and topic configs
10. `topic.timestamp.type=LogAppendTime` is applied to created topics
11. Partition resizing, both for an existing smaller target topic and for partitions added to the source while running
12. Config changes on the source topic are synced to the target topic
13. Same cluster: topics are copied under a new name and the copies are not copied again; without renaming the connector fails clearly

`SourceAuthenticationIT` uses a source cluster that requires SASL/PLAIN:

6a. With the right credentials, records are replicated
6b. A wrong password fails the task with an authentication error instead of retrying forever
6c. With topic management on, a wrong password fails the connector itself at start, before anything is created

`DeliveryIT` checks Phase 3:

14. A connector with a non-byte-array converter is rejected at creation; with `converter.check=false` it is accepted (and the records come out re-encoded, which is why the check exists)
15. Static assignment: fixed partitions per task, every record exactly once, and partitions added to the source are picked up
16. Exactly-once: a Connect worker is killed with `kill -9` while records are flowing; after a new worker takes over, a `read_committed` consumer sees every record exactly once (the same crash without exactly-once re-copies the records sent since the last offset commit)

`FailoverIT` checks Phase 4:

18. Offset translation: a consumer group reads part of a topic on the source, commits, and continues on the target from the translated offsets without losing or re-reading any record. 18b: a group that is active on the target is left alone until its members leave
19. Two-way replication of the same topic between two clusters with provenance headers: every record ends up exactly once on each side (without the headers the records loop and are duplicated)
20. `offset.start=consumer` resumes from the source group's offset instead of Connect's, and the replicator's progress is committed to the source group

`AclSyncIT` (both test clusters run Kafka's `StandardAuthorizer`):

21. Topic ACLs are copied to the renamed topics: `WRITE` dropped, `ALL` turned into `READ`, `DENY` kept, prefixed ACLs translated, and an ACL added later is copied within a poll interval

`SchemaRegistryIT` runs a Schema Registry per cluster (`confluentinc/cp-schema-registry:7.6.1`, override with `-Dschema.registry.image=...`):

22. Keys and values get the target registry's schema IDs (which differ from the source's), payloads are unchanged, the schemas and their references are registered in the target under the renamed topic's subjects, and data not in the wire format is copied as is

`ChaosIT` breaks its own pair of clusters (and two Connect workers, one with exactly-once enabled) while records flow; a record counts as lost if it is in the source topic at the end but not in the target:

23. The source broker is killed and restarted; records written before and after are all replicated
24. The target broker, which also holds Connect's state, is killed and restarted; nothing is lost
25. The source is cut off from the Connect worker for 30 s by a network partition; nothing is lost (at-least-once: a few hundred records can be copied twice)
26. With exactly-once, the target broker is killed and restarted; a `read_committed` consumer sees every record exactly once

`UpgradeIT` upgrades a running deployment from the original version (`src/test/resources/upgrade/kafka-connector-1.0.0-9a250b8.jar`, built from commit `9a250b8` on `main`): a Connect worker with the old jar replicates, is stopped, and a worker with the new jar joins the same Connect cluster and takes over:

7. A single-partition topic resumes exactly (nothing lost or copied twice). A multi-partition topic loses nothing; the partition whose offset the old version kept resumes exactly, while the others start over (see *Upgrading from the original version*)

`DockerImageIT` builds the image from `target/docker`:

17. A worker configured only through environment variables replicates records, and its Prometheus endpoint reports the records, bytes, latency, lag and assigned partitions per task and partition
17b. Heartbeats: with an idle topic, `last-heartbeat-age-ms` stays under 3 s; while the source broker is paused it climbs above 10 s, and it drops again once the broker is back
17c. Dedicated mode: two connectors defined in a `.properties` and a `.json` file are created at startup (one reading its topic from `${env:...}`) and replicate
17d. Dedicated mode: an invalid connector file stops the container, and the log shows why

### Performance and scale

`mvn verify -Pperformance` runs only the benchmarks (`*BenchmarkIT`), which the normal build skips:
- `ThroughputBenchmarkIT` copies the same topic with this connector and with MirrorMaker 2's `MirrorSourceConnector`, in the same Connect worker and with the same number of tasks (`-Dbench.records`, `-Dbench.record.bytes`, `-Dbench.partitions`, `-Dbench.tasks`).
- `ScaleBenchmarkIT` replicates 300 topics × 3 partitions selected by a regex, translates 50 consumer groups, and adds 20 topics while running (`-Dscale.topics`, `-Dscale.partitions`, `-Dscale.groups`).

Results on a 10-core laptop, Docker with 10 CPUs and 12 GB, single-broker clusters, Kafka 3.7, 8 partitions, 4 tasks, default settings for both:

| 4,000,000 records × 512 bytes | Time | Records/s | MB/s |
|---|---|---|---|
| MirrorMaker 2 | 17.5 s | 229,000 | 112 |
| This connector | 15.0 s | 266,000 | 130 |

MirrorMaker 2 also writes offset syncs and checkpoints while copying (offset translation is off here for this connector), so part of the difference is work this run didn't ask the connector to do. Treat the numbers as a comparison on one machine, not as capacity figures.

| Scale (300 topics × 3 partitions) | Time |
|---|---|
| Connector start until all 300 target topics exist | 0.6 s |
| ... until all 3,000 records are copied | 4.3 s |
| 50 consumer groups translated | 1.6 s |
| 20 topics added while running, replicated (topic.poll.interval.ms=10000) | 6.1 s |

### Kafka versions

`scripts/test-kafka-versions.sh` runs the whole suite with brokers, Connect worker and Docker image on each Kafka version (`-Dit.kafka.image=apache/kafka:<version>` for a single run). Results are in `target/kafka-versions/summary.txt`.

Run a single scenario:
```bash
mvn verify -Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false -Dit.test='ReplicatorIT#resumesAfterRestart'
```

## Logging

The connectors use SLF4J for logging. Configure logging levels in your Kafka Connect worker configuration:

```properties
log4j.logger.com.octavalo.kafka.connector=DEBUG
```

Available log levels:
- **ERROR**: Critical errors and exceptions
- **WARN**: Warning messages (invalid configurations, processing errors)
- **INFO**: General operational information (startup, shutdown, replication status)
- **DEBUG**: Detailed debugging information (configuration details, offset management)
- **TRACE**: Very detailed trace information (individual record processing)

## Troubleshooting

### Docker image exits with "CONNECT_BOOTSTRAP_SERVERS must be set"
Pass the Kafka cluster where Connect keeps its state, e.g. `-e CONNECT_BOOTSTRAP_SERVERS=target-kafka:9092`.

### Replication stops for minutes after the Kafka cluster holding Connect's state was down
When a worker loses its Connect group (its Kafka cluster is unreachable for more than a few seconds), it rejoins as a new member, and Connect waits `scheduled.rebalance.max.delay.ms` (default 300000, 5 minutes) before giving the old member's connectors and tasks out again, in case it comes back. The connector shows `UNASSIGNED` meanwhile. Lower it in the worker config (e.g. `CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS=30000` with the Docker image) for faster recovery, at the cost of more task movement when a worker briefly restarts. The failure tests use 10 s.

### Consumer group offsets are not translated
- The group must have committed offsets on the source for replicated topics, and no active members on the target.
- The connector log says why a group was skipped: run it with `DEBUG` for `com.octavalo.kafka.connector.OffsetTranslator`.
- Translations wait for the first offset sync of each partition, so a topic that receives no new records after the connector started can't be translated yet.

### `replication-latency-ms-avg` is NaN
Nothing was copied in about the last minute. Check `records-lag`: if it is 0 the source is idle.

### Dependencies not resolved
Run `mvn clean install` to download all dependencies.

### Connector fails to start
- Check the Kafka Connect logs for detailed error messages
- Verify all required configuration parameters are provided
- Ensure the JAR is in the correct plugin directory

### No data flowing through connector
- Verify the connector status via REST API
- Check connector and task logs
- Ensure topics exist and are accessible

### Task fails with `TopicAuthorizationException` or `SaslAuthenticationException`
The source credentials or ACLs are wrong. Fix them and restart the task; these errors are not retried.

### Task is RUNNING but nothing is copied, and there are no errors
Check whether `preserve.partitions=true` and the target topic has fewer partitions than the source topic. The task is blocked waiting for a target partition that does not exist. Add partitions to the target topic (the task continues on its own) or set `preserve.partitions=false`. Set `target.bootstrap.servers` to turn this silent stall into a clear task failure.

### Task fails with "Target topic '...' has N partition(s)" or "does not exist"
The target topic is missing or smaller than the source topic, and either automatic creation/resizing is off or the connector could not fix it in time (the message says which). Check the connector log for topic creation errors, often missing `Create`/`Alter` ACLs on the target cluster for the `target.admin.*` principal. Create or expand the target topic, then restart the task.

### Connector fails with "Source and target are the same Kafka cluster"
Both bootstrap addresses lead to one cluster and `topic.rename.format` keeps topic names unchanged, which would copy every topic onto itself. Set a format that changes the name, e.g. `${topic}.replica`.

### A new source topic is not replicated
New topics are picked up every `topic.poll.interval.ms` (default 2 minutes). Check that the name matches `topics`/`topics.regex`, is not matched by `topics.exclude`, is not an internal topic, and (on a single cluster) does not match `topic.rename.format`.

### Connector rejected with "key.converter must be set to ...ByteArrayConverter"
Add the three converter settings shown under *Converters* to the connector config. Set `converter.check=false` only if you really want records re-encoded.

### Replicated messages are wrapped in JSON or base64
The connector runs with other converters (`converter.check=false`). Set `key.converter`, `value.converter` and `header.converter` to `org.apache.kafka.connect.converters.ByteArrayConverter`.

### Duplicates in the target topic with exactly-once enabled
Check that consumers use `isolation.level=read_committed`; with the default `read_uncommitted` they also see records of transactions that were aborted (for example by a worker crash).

## License

This project is open source. See LICENSE file for details.

## Contributing

Contributions are welcome! Please submit pull requests or open issues for bugs and feature requests
