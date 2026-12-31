package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

public class CustomSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(CustomSourceTask.class);

    /** Connect source-partition keys: one source partition per Kafka topic-partition. */
    static final String SOURCE_TOPIC_KEY = "source_topic";
    static final String SOURCE_PARTITION_KEY = "source_partition";
    /** Connect source-offset key: the next offset to read from that partition. */
    static final String OFFSET_KEY = "offset";
    /** Offsets written by earlier versions: {source_topic: t} -> {partition_N: nextOffset}. */
    private static final String LEGACY_PARTITION_PREFIX = "partition_";

    /**
     * Connect gives a task task.shutdown.graceful.timeout.ms (5 s by default) to stop, and treats it as
     * unresponsive after that, so closing must stay well within it even when a cluster is unreachable.
     */
    private static final Duration CONSUMER_CLOSE_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration SOURCE_COMMIT_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration SYNC_PRODUCER_CLOSE_TIMEOUT = Duration.ofSeconds(1);
    /** Short, since it runs on the poll thread and stop() waits for poll() to return. */
    private static final long TARGET_DESCRIBE_TIMEOUT_MS = 5_000;
    /** How often replication progress is committed to the source consumer group. */
    static final long SOURCE_COMMIT_INTERVAL_MS = 5_000;
    /** How often partitions waiting for their target topic are rechecked. */
    static final long PENDING_CHECK_INTERVAL_MS = 5_000;

    /** Guards every use of the consumer except wakeup(), which is thread-safe. */
    private final Object consumerLock = new Object();
    private volatile KafkaConsumer<byte[], byte[]> consumer;
    private volatile boolean stopping;

    private CustomSourceConnectorConfig config;
    private TopicNamer namer;
    private List<String> topics;
    private final Map<String, String> targetTopics = new HashMap<>();
    private String taskId;
    private boolean preservePartitions;
    private boolean preserveTimestamps;

    /** Set when target.bootstrap.servers is configured: used to check target topics before writing. */
    private Function<Properties, Admin> targetAdminFactory = Admin::create;
    private Admin targetAdmin;
    private final Map<String, Integer> targetPartitionCounts = new HashMap<>();
    /**
     * Partitions paused until the connector creates or expands their target topic, with the time at which
     * waiting gives up. Only used when topic.auto.create / topic.auto.resize are active.
     */
    private final Map<TopicPartition, Long> pending = new HashMap<>();
    private long nextPendingCheck;
    private long pendingTimeoutMs;
    private LongSupplier clock = System::currentTimeMillis;
    /** Set by the rebalance listener (which runs inside consumer.poll) and thrown from poll(). */
    private volatile ConnectException assignmentFailure;
    // ---- failover (Phase 4)
    private String sourceClusterId;
    private String targetClusterId;
    private boolean provenanceHeaders;
    private boolean offsetStartConsumer;
    private boolean commitToSource;
    /** Next offset per source partition whose records the target acknowledged; written from the producer thread. */
    private final Map<TopicPartition, Long> acknowledged = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> committedToSource = new HashMap<>();
    private long nextSourceCommit;
    private Function<Properties, Producer<byte[], byte[]>> syncProducerFactory = KafkaProducer::new;
    private volatile Producer<byte[], byte[]> syncProducer;
    private String syncsTopic;
    private OffsetSyncs.Emitter syncEmitter;
    private String heartbeatsTopic;
    private SchemaTranslator schemaTranslator;
    private boolean translateKeys;
    private java.util.function.BiFunction<String, String, SchemaRegistryClient> registryFactory = SchemaRegistryClient.Http::new;

    /** For tests: replaces how Schema Registry clients are created (url, basic auth). */
    void setRegistryFactory(java.util.function.BiFunction<String, String, SchemaRegistryClient> factory) {
        this.registryFactory = factory;
    }

    /** For tests: replaces how the producer for offset syncs is created. */
    void setSyncProducerFactory(Function<Properties, Producer<byte[], byte[]>> factory) {
        this.syncProducerFactory = factory;
    }

    /** JMX metrics of this task; created in start(), closed in stop(). */
    private volatile ReplicatorMetrics metrics;

    /** For tests: replaces how the target-cluster Admin client is created. */
    void setTargetAdminFactory(Function<Properties, Admin> factory) {
        this.targetAdminFactory = factory;
    }

    /** For tests: the metrics of the running task (null when stopped). */
    ReplicatorMetrics metrics() {
        return metrics;
    }

    /** For tests: replaces the clock used for pending-partition timeouts. */
    void setClock(LongSupplier clock) {
        this.clock = clock;
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        log.info("Starting CustomSourceTask for Kafka replication");
        try {
            if (props == null || props.isEmpty()) {
                throw new ConnectException("Task configuration cannot be null or empty");
            }

            try {
                config = new CustomSourceConnectorConfig(props);
            } catch (ConfigException e) {
                throw new ConnectException("Invalid task configuration: " + e.getMessage(), e);
            }
            taskId = props.getOrDefault("task.id", "0");
            namer = new TopicNamer(config);
            topics = taskTopics(props);
            Pattern regex = topics.isEmpty() ? config.getTopicsRegex() : null;
            preservePartitions = config.getPreservePartitions();
            preserveTimestamps = config.getPreserveTimestamps();
            stopping = false;
            assignmentFailure = null;
            targetPartitionCounts.clear();
            targetTopics.clear();
            pending.clear();
            // Long enough for the connector's topic monitor to run at least twice
            pendingTimeoutMs = 2 * config.getTopicPollIntervalMs() + 60_000;
            log.info("Task ID: {}", taskId);
            closeMetrics();
            metrics = new ReplicatorMetrics(props.getOrDefault("name", config.getSourceGroupId()), taskId);
            startFailoverFeatures(props);

            Properties targetAdminProps = config.getTargetAdminProperties();
            if (targetAdminProps != null) {
                log.info("Target topics will be checked against {}", config.getTargetBootstrapServers());
                targetAdmin = targetAdminFactory.apply(targetAdminProps);
            } else if (preservePartitions) {
                log.info("target.bootstrap.servers is not set: target topics are not checked");
            }

            log.info("Creating Kafka consumer for source cluster: {}", config.getSourceBootstrapServers());
            List<TopicPartition> fixedPartitions = taskPartitions(props);
            synchronized (consumerLock) {
                consumer = new KafkaConsumer<>(consumerProperties());
                if (fixedPartitions != null) {
                    // Static assignment (required for exactly-once): this task owns exactly these partitions
                    // until the connector reconfigures the tasks
                    consumer.assign(fixedPartitions);
                    validateAssignment(fixedPartitions);
                    seekToStoredOffsets(fixedPartitions);
                    log.info("Assigned partitions: {}", fixedPartitions);
                } else if (!topics.isEmpty()) {
                    // All tasks share one consumer group, so the group coordinator splits the partitions
                    // between them. Stored Connect offsets are applied each time partitions are assigned.
                    consumer.subscribe(topics, new OffsetRestoringListener());
                } else {
                    consumer.subscribe(regex, new OffsetRestoringListener());
                }
            }

            log.info("CustomSourceTask started successfully");
            log.info("Replicating source topics {} (rename format '{}')",
                    topics.isEmpty() ? regex : topics, config.getTopicRenameFormat());
            log.info("Preserve partitions: {}, Preserve timestamps: {}", preservePartitions, preserveTimestamps);

        } catch (ConnectException e) {
            log.error("Failed to start task: {}", e.getMessage());
            closeConsumer();
            closeMetrics();
            throw e;
        } catch (Exception e) {
            log.error("Unexpected error while starting task: {}", e.getMessage(), e);
            closeConsumer();
            closeMetrics();
            throw new ConnectException("Failed to start task: " + e.getMessage(), e);
        }
    }

    private void startFailoverFeatures(Map<String, String> props) {
        sourceClusterId = props.get(CustomSourceConnector.TASK_SOURCE_CLUSTER_ID_CONFIG);
        targetClusterId = props.get(CustomSourceConnector.TASK_TARGET_CLUSTER_ID_CONFIG);
        provenanceHeaders = config.getProvenanceHeaderEnabled();
        if (provenanceHeaders && (sourceClusterId == null || targetClusterId == null)) {
            throw new ConnectException(CustomSourceConnectorConfig.PROVENANCE_HEADER_ENABLE_CONFIG
                    + "=true but the connector did not pass the cluster IDs; is target.bootstrap.servers reachable?");
        }
        offsetStartConsumer = config.isOffsetStartConsumer();
        commitToSource = config.getSourceOffsetCommit();
        acknowledged.clear();
        committedToSource.clear();
        nextSourceCommit = clock.getAsLong() + SOURCE_COMMIT_INTERVAL_MS;

        heartbeatsTopic = props.get(CustomSourceConnector.TASK_HEARTBEATS_TOPIC_CONFIG);
        schemaTranslator = null;
        if (config.getSchemaTranslationEnabled()) {
            schemaTranslator = new SchemaTranslator(
                    registryFactory.apply(config.getSchemaRegistrySourceUrl(), config.getSchemaRegistrySourceAuth()),
                    registryFactory.apply(config.getSchemaRegistryTargetUrl(), config.getSchemaRegistryTargetAuth()), namer);
            translateKeys = config.getSchemaRegistryTranslateKeys();
            log.info("Translating schema IDs from {} to {}", config.getSchemaRegistrySourceUrl(), config.getSchemaRegistryTargetUrl());
        }
        syncsTopic = props.get(CustomSourceConnector.TASK_OFFSET_SYNCS_TOPIC_CONFIG);
        if (config.getOffsetTranslationEnabled() && syncsTopic != null) {
            Properties producerProps = config.getTargetAdminProperties();
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
            producerProps.put(ProducerConfig.LINGER_MS_CONFIG, "100");
            producerProps.put(ProducerConfig.CLIENT_ID_CONFIG, config.getSourceGroupId() + "-offset-syncs-" + taskId);
            syncProducer = syncProducerFactory.apply(producerProps);
            syncEmitter = new OffsetSyncs.Emitter(config.getOffsetTranslationSyncIntervalMs());
            log.info("Recording offset syncs in '{}' on the target cluster", syncsTopic);
        }
    }

    /** Topics chosen by the connector (task.topics), or the literal selection when started on its own. */
    private List<String> taskTopics(Map<String, String> props) {
        String assigned = props.get(CustomSourceConnector.TASK_TOPICS_CONFIG);
        if (assigned == null) {
            List<String> literal = config.getTopics();
            if (literal.isEmpty() && config.getTopicsRegex() == null) {
                throw new ConnectException("No source topics assigned to this task");
            }
            return literal;
        }
        Set<String> list = new LinkedHashSet<>();
        for (String topic : assigned.split(",")) {
            if (!topic.trim().isEmpty()) {
                list.add(topic.trim());
            }
        }
        if (list.isEmpty()) {
            throw new ConnectException("No source topics assigned to this task");
        }
        return new ArrayList<>(list);
    }

    /** Fixed partitions from the connector (task.partitions, "topic:p,..."), or null with group assignment. */
    private static List<TopicPartition> taskPartitions(Map<String, String> props) {
        String assigned = props.get(CustomSourceConnector.TASK_PARTITIONS_CONFIG);
        if (assigned == null) {
            return null;
        }
        List<TopicPartition> partitions = new ArrayList<>();
        for (String entry : assigned.split(",")) {
            String trimmed = entry.trim();
            int colon = trimmed.lastIndexOf(':');
            if (colon <= 0) {
                continue;
            }
            try {
                partitions.add(new TopicPartition(trimmed.substring(0, colon), Integer.parseInt(trimmed.substring(colon + 1))));
            } catch (NumberFormatException e) {
                throw new ConnectException("Invalid partition '" + trimmed + "' in " + CustomSourceConnector.TASK_PARTITIONS_CONFIG);
            }
        }
        if (partitions.isEmpty()) {
            throw new ConnectException("No source partitions assigned to this task");
        }
        return partitions;
    }

    private void seekToStoredOffsets(Collection<TopicPartition> partitions) {
        Map<TopicPartition, Long> stored = loadStoredOffsets(partitions);
        Map<TopicPartition, OffsetAndMetadata> groupOffsets = offsetStartConsumer
                ? consumer.committed(new HashSet<>(partitions)) : Collections.emptyMap();
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata committed = groupOffsets == null ? null : groupOffsets.get(tp);
            Long offset = stored.get(tp);
            if (committed != null) {
                consumer.seek(tp, committed.offset());
                log.info("Resuming {} from offset {} committed in consumer group '{}' (offset.start=consumer)",
                        tp, committed.offset(), config.getSourceGroupId());
            } else if (offset != null) {
                consumer.seek(tp, offset);
                log.info("Resuming {} from stored offset {}", tp, offset);
            } else {
                log.info("No stored offset for {}: starting from the offset committed in consumer group '{}', "
                        + "or else from auto.offset.reset", tp, config.getSourceGroupId());
            }
        }
    }

    private Properties consumerProperties() {
        Properties props = config.getSourceClientProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getSourceGroupId());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, config.getSourceGroupId() + "-task-" + taskId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, config.getMaxPollRecords());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Notice new source partitions about as fast as the connector notices new topics (default is 5 min)
        props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, String.valueOf(Math.min(config.getTopicPollIntervalMs(), 300_000L)));
        // source.consumer.* tunes the consumer; settings the replicator depends on can't be overridden
        for (Map.Entry<String, Object> override : config.getSourceConsumerOverrides().entrySet()) {
            String key = override.getKey();
            if (ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG.equals(key) || ConsumerConfig.GROUP_ID_CONFIG.equals(key)
                    || key.endsWith(".deserializer")) {
                log.warn("Ignoring source.consumer.{}: the replicator manages this setting", key);
                continue;
            }
            props.put(key, override.getValue());
        }
        log.debug("Security protocol: {}, SASL mechanism: {}",
                config.getSourceSecurityProtocol(), config.getSourceSaslMechanism());
        return props;
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        synchronized (consumerLock) {
            if (stopping) {
                return null;
            }
            if (consumer == null) {
                throw new ConnectException("Consumer is not initialized; the task was not started");
            }
            throwIfAssignmentFailed();
            checkPendingPartitions();
            throwIfAssignmentFailed();

            ConsumerRecords<byte[], byte[]> records;
            try {
                records = consumer.poll(Duration.ofMillis(config.getPollTimeoutMs()));
            } catch (WakeupException e) {
                log.info("Consumer poll interrupted by wakeup, task is stopping");
                return null;
            } catch (InterruptException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedException("Interrupted while polling source cluster");
            } catch (org.apache.kafka.common.errors.RetriableException e) {
                log.warn("Retriable error while polling source cluster: {}", e.getMessage());
                throw new RetriableException("Retriable error while polling source cluster", e);
            } catch (KafkaException e) {
                log.error("Non-retriable error while polling source cluster: {}", e.getMessage(), e);
                throw new ConnectException("Failed to poll source cluster: " + e.getMessage(), e);
            }

            // The rebalance listener runs inside consumer.poll(); never emit records after it rejected an assignment
            throwIfAssignmentFailed();
            updateLagMetrics();
            maybeCommitToSource(false);

            if (records.isEmpty()) {
                log.trace("No records available in this poll cycle");
                return null;
            }

            log.debug("Polled {} records", records.count());
            List<SourceRecord> sourceRecords = new ArrayList<>(records.count());
            try {
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (provenanceHeaders && originatesFromTarget(record)) {
                        // Copied from the target cluster in the first place: copying it back would loop forever
                        continue;
                    }
                    sourceRecords.add(toSourceRecord(record));
                }
            } catch (java.io.IOException e) {
                // Nothing of this batch has been handed to Connect: read it again on the next poll
                for (TopicPartition tp : records.partitions()) {
                    consumer.seek(tp, records.records(tp).get(0).offset());
                }
                if (e instanceof SchemaRegistryClient.RejectedException) {
                    throw new ConnectException("The target Schema Registry rejected a schema: " + e.getMessage(), e);
                }
                log.warn("Schema Registry not reachable, retrying: {}", e.getMessage());
                throw new RetriableException("Schema Registry not reachable: " + e.getMessage(), e);
            }
            return sourceRecords.isEmpty() ? null : sourceRecords;
        }
    }

    private boolean originatesFromTarget(ConsumerRecord<byte[], byte[]> record) {
        Header header = record.headers() == null ? null : record.headers().lastHeader(CustomSourceConnectorConfig.PROVENANCE_HEADER);
        if (header == null || header.value() == null) {
            return false;
        }
        String value = new String(header.value(), StandardCharsets.UTF_8);
        int comma = value.indexOf(',');
        return targetClusterId.equals(comma < 0 ? value : value.substring(0, comma));
    }

    /**
     * Commits the offsets of acknowledged records to the source consumer group (on the poll thread, since the
     * consumer isn't thread-safe). Asynchronous during polling, synchronous when partitions are revoked or the
     * task stops.
     */
    private void maybeCommitToSource(boolean now) {
        if (!commitToSource || consumer == null || (!now && clock.getAsLong() < nextSourceCommit)) {
            return;
        }
        nextSourceCommit = clock.getAsLong() + SOURCE_COMMIT_INTERVAL_MS;
        Set<TopicPartition> assignment = consumer.assignment();
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : acknowledged.entrySet()) {
            TopicPartition tp = entry.getKey();
            if ((assignment == null || assignment.contains(tp)) && !entry.getValue().equals(committedToSource.get(tp))) {
                offsets.put(tp, new OffsetAndMetadata(entry.getValue()));
            }
        }
        if (offsets.isEmpty()) {
            return;
        }
        try {
            if (now) {
                consumer.commitSync(offsets, SOURCE_COMMIT_TIMEOUT);
            } else {
                consumer.commitAsync(offsets, (committed, error) -> {
                    if (error != null) {
                        log.debug("Could not commit replication progress to the source group: {}", error.getMessage());
                    }
                });
            }
            offsets.forEach((tp, offset) -> committedToSource.put(tp, offset.offset()));
        } catch (Exception e) {
            // Only for monitoring and offset.start=consumer; Connect's offsets are what the task resumes from
            log.debug("Could not commit replication progress to the source group: {}", e.getMessage());
        }
    }

    /** Lag per assigned partition, as known by the consumer after the last fetch. */
    private void updateLagMetrics() {
        ReplicatorMetrics current = metrics;
        if (current == null) {
            return;
        }
        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment == null) {
            return;
        }
        current.setAssignedPartitions(assignment.size());
        for (TopicPartition tp : assignment) {
            OptionalLong lag = consumer.currentLag(tp);
            if (lag != null && lag.isPresent()) {
                current.updateLag(tp, lag.getAsLong());
            }
        }
    }

    /**
     * Called by Connect once the target cluster acknowledged a record (from the producer's thread), or with
     * null metadata when a transformation dropped it.
     */
    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        ReplicatorMetrics current = metrics;
        if (current == null || metadata == null || !(record instanceof ReplicatedRecord)) {
            return;
        }
        ReplicatedRecord replicated = (ReplicatedRecord) record;
        long now = clock.getAsLong();
        current.recordReplicated(replicated.source, replicated.bytes, replicated.sourceTimestamp, now);
        if (replicated.source.topic().equals(heartbeatsTopic)) {
            current.recordHeartbeat(replicated.sourceTimestamp);
        }
        acknowledged.merge(replicated.source, replicated.recordOffset + 1, Math::max);
        Producer<byte[], byte[]> producer = syncProducer;
        if (producer != null && metadata.hasOffset() && syncEmitter.shouldEmit(replicated.source, now)) {
            producer.send(new ProducerRecord<>(syncsTopic, OffsetSyncs.key(replicated.source),
                    OffsetSyncs.value(replicated.recordOffset, metadata.offset())), (meta, error) -> {
                if (error != null) {
                    log.warn("Could not record offset sync for {}: {}", replicated.source, error.getMessage());
                }
            });
        }
    }

    private void throwIfAssignmentFailed() {
        ConnectException failure = assignmentFailure;
        if (failure != null) {
            throw failure;
        }
    }

    // ------------------------------------------------------------------ target topic checks

    /** Why a target topic can't take a source topic's records yet. */
    private enum Problem { MISSING, TOO_SMALL }

    /**
     * Checks the target topics for newly assigned partitions. A missing target topic, or (with
     * preserve.partitions=true) one with too few partitions, would make the worker producer block forever.
     * If the connector is going to fix it (topic.auto.create / topic.auto.resize) the partitions are paused
     * until it has; otherwise the task fails with a clear error.
     */
    private void validateAssignment(Collection<TopicPartition> partitions) {
        if (targetAdmin == null || partitions.isEmpty()) {
            return;
        }
        for (Map.Entry<String, List<TopicPartition>> entry : byTopic(partitions).entrySet()) {
            String sourceTopic = entry.getKey();
            List<TopicPartition> topicPartitions = entry.getValue();
            int highest = highestPartition(topicPartitions);
            Problem problem;
            try {
                problem = checkTarget(sourceTopic, highest, false);
            } catch (ConnectException e) {
                if (!isTransient(e)) {
                    throw e;
                }
                // The target is unreachable right now (e.g. restarting): wait instead of failing the task
                long deadline = clock.getAsLong() + pendingTimeoutMs;
                for (TopicPartition tp : topicPartitions) {
                    pending.put(tp, deadline);
                }
                consumer.pause(topicPartitions);
                nextPendingCheck = clock.getAsLong() + PENDING_CHECK_INTERVAL_MS;
                log.warn("Pausing {} until the target topic can be checked: {}", topicPartitions, e.getMessage());
                continue;
            }
            if (problem == null) {
                continue;
            }
            if (connectorWillFix(problem)) {
                long deadline = clock.getAsLong() + pendingTimeoutMs;
                for (TopicPartition tp : topicPartitions) {
                    pending.put(tp, deadline);
                }
                consumer.pause(topicPartitions);
                nextPendingCheck = clock.getAsLong() + PENDING_CHECK_INTERVAL_MS;
                log.warn("Pausing {}: {}. Waiting up to {} s for the connector to fix it",
                        topicPartitions, describeProblem(problem, sourceTopic, highest), pendingTimeoutMs / 1000);
            } else {
                throw new ConnectException(describeProblem(problem, sourceTopic, highest));
            }
        }
    }

    /** Resumes paused partitions whose target topic is ready, and fails the task once waiting times out. */
    private void checkPendingPartitions() {
        if (pending.isEmpty() || clock.getAsLong() < nextPendingCheck) {
            return;
        }
        nextPendingCheck = clock.getAsLong() + PENDING_CHECK_INTERVAL_MS;
        Map<String, List<TopicPartition>> waiting = byTopic(pending.keySet());
        for (Map.Entry<String, List<TopicPartition>> entry : waiting.entrySet()) {
            String sourceTopic = entry.getKey();
            List<TopicPartition> topicPartitions = entry.getValue();
            int highest = highestPartition(topicPartitions);
            Problem problem;
            try {
                problem = checkTarget(sourceTopic, highest, true);
            } catch (ConnectException e) {
                log.warn("Could not recheck target topic for '{}': {}", sourceTopic, e.getMessage());
                continue;
            }
            if (problem == null) {
                log.info("Target topic for '{}' is ready; resuming {}", sourceTopic, topicPartitions);
                consumer.resume(topicPartitions);
                pending.keySet().removeAll(topicPartitions);
                continue;
            }
            long deadline = Long.MAX_VALUE;
            for (TopicPartition tp : topicPartitions) {
                deadline = Math.min(deadline, pending.get(tp));
            }
            if (clock.getAsLong() >= deadline) {
                assignmentFailure = new ConnectException(describeProblem(problem, sourceTopic, highest)
                        + String.format(" The connector did not fix this within %d s; check its log for topic "
                        + "creation or expansion errors (missing ACLs?).", pendingTimeoutMs / 1000));
                return;
            }
        }
    }

    /** Errors that go away by themselves: timeouts and Kafka's retriable errors. */
    private static boolean isTransient(ConnectException e) {
        Throwable cause = e.getCause();
        return cause instanceof java.util.concurrent.TimeoutException
                || cause instanceof org.apache.kafka.common.errors.RetriableException;
    }

    private boolean connectorWillFix(Problem problem) {
        return problem == Problem.MISSING ? config.getTopicAutoCreate() : config.getTopicAutoResize();
    }

    /** Returns null when the target topic can take every partition up to {@code highest}. */
    private Problem checkTarget(String sourceTopic, int highest, boolean forceRefresh) {
        String target = targetTopicFor(sourceTopic);
        Integer count = targetPartitionCounts.get(target);
        boolean insufficient = count == null || (preservePartitions && highest >= count);
        if (forceRefresh || insufficient) {
            // Refresh before failing: the topic may have been created or expanded since the last check
            count = describePartitionCount(target);
            if (count != null) {
                targetPartitionCounts.put(target, count);
            } else {
                targetPartitionCounts.remove(target);
            }
        }
        if (count == null) {
            return Problem.MISSING;
        }
        if (preservePartitions && highest >= count) {
            return Problem.TOO_SMALL;
        }
        return null;
    }

    private String describeProblem(Problem problem, String sourceTopic, int highest) {
        String target = targetTopicFor(sourceTopic);
        if (problem == Problem.MISSING) {
            return String.format("Target topic '%s' does not exist on the target cluster. Create it with at least "
                    + "as many partitions as source topic '%s', or enable %s.",
                    target, sourceTopic, CustomSourceConnectorConfig.TOPIC_AUTO_CREATE_CONFIG);
        }
        return String.format(
                "Target topic '%s' has %d partition(s), but source partition %d of '%s' must be written to the "
                        + "same partition number because preserve.partitions=true. Increase the target topic to at "
                        + "least as many partitions as the source topic (at least %d), enable %s, or set "
                        + "preserve.partitions=false.",
                target, targetPartitionCounts.getOrDefault(target, 0), highest, sourceTopic, highest + 1,
                CustomSourceConnectorConfig.TOPIC_AUTO_RESIZE_CONFIG);
    }

    /** Partition count of a target topic, or null when it does not exist. */
    private Integer describePartitionCount(String target) {
        try {
            TopicDescription description = targetAdmin.describeTopics(Collections.singleton(target))
                    .allTopicNames().get(TARGET_DESCRIBE_TIMEOUT_MS, TimeUnit.MILLISECONDS).get(target);
            return description == null ? null : description.partitions().size();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof UnknownTopicOrPartitionException) {
                return null;
            }
            throw new ConnectException(String.format("Could not check the partitions of target topic '%s' on %s: %s",
                    target, config.getTargetBootstrapServers(), cause.getMessage()), cause);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new ConnectException(String.format(
                    "Timed out after %d ms checking the partitions of target topic '%s' on %s",
                    TARGET_DESCRIBE_TIMEOUT_MS, target, config.getTargetBootstrapServers()), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while checking the target topic", e);
        }
    }

    private static Map<String, List<TopicPartition>> byTopic(Collection<TopicPartition> partitions) {
        Map<String, List<TopicPartition>> result = new HashMap<>();
        for (TopicPartition tp : partitions) {
            result.computeIfAbsent(tp.topic(), t -> new ArrayList<>()).add(tp);
        }
        return result;
    }

    private static int highestPartition(Collection<TopicPartition> partitions) {
        int highest = -1;
        for (TopicPartition tp : partitions) {
            highest = Math.max(highest, tp.partition());
        }
        return highest;
    }

    // ------------------------------------------------------------------ records and offsets

    private String targetTopicFor(String sourceTopic) {
        return targetTopics.computeIfAbsent(sourceTopic, namer::targetTopic);
    }

    private SourceRecord toSourceRecord(ConsumerRecord<byte[], byte[]> record) throws java.io.IOException {
        ConnectHeaders headers = new ConnectHeaders();
        if (record.headers() != null) {
            record.headers().forEach(h -> headers.add(h.key(), h.value(), Schema.OPTIONAL_BYTES_SCHEMA));
        }
        // A record that already has an origin (copied here from a third cluster) keeps it
        if (provenanceHeaders && (record.headers() == null
                || record.headers().lastHeader(CustomSourceConnectorConfig.PROVENANCE_HEADER) == null)) {
            String origin = sourceClusterId + "," + record.topic() + "," + record.partition() + "," + record.offset();
            headers.add(CustomSourceConnectorConfig.PROVENANCE_HEADER, origin.getBytes(StandardCharsets.UTF_8),
                    Schema.OPTIONAL_BYTES_SCHEMA);
        }

        Integer targetPartition = preservePartitions ? record.partition() : null;
        // A negative timestamp means the source record has none; the producer would reject it
        Long timestamp = preserveTimestamps && record.timestamp() >= 0 ? record.timestamp() : null;

        long bytes = (record.key() == null ? 0 : record.key().length) + (record.value() == null ? 0 : record.value().length);
        byte[] key = record.key();
        byte[] value = record.value();
        if (schemaTranslator != null) {
            if (translateKeys) {
                key = schemaTranslator.translate(record.topic(), true, key);
            }
            value = schemaTranslator.translate(record.topic(), false, value);
        }
        return new ReplicatedRecord(
                new TopicPartition(record.topic(), record.partition()), record.offset(), record.timestamp(), bytes,
                sourcePartition(record.topic(), record.partition()),
                Collections.singletonMap(OFFSET_KEY, record.offset() + 1),
                targetTopicFor(record.topic()),
                targetPartition,
                Schema.OPTIONAL_BYTES_SCHEMA,
                key,
                Schema.OPTIONAL_BYTES_SCHEMA,
                value,
                timestamp,
                headers);
    }

    /**
     * A SourceRecord that remembers where it came from, for the metrics. Connect passes the record returned by
     * poll() (before any transformation) to commitRecord().
     */
    static final class ReplicatedRecord extends SourceRecord {
        final TopicPartition source;
        final long recordOffset;
        final long sourceTimestamp;
        final long bytes;

        ReplicatedRecord(TopicPartition source, long recordOffset, long sourceTimestamp, long bytes, Map<String, ?> sourcePartition,
                         Map<String, ?> sourceOffset, String topic, Integer partition, Schema keySchema, Object key,
                         Schema valueSchema, Object value, Long timestamp, Iterable<org.apache.kafka.connect.header.Header> headers) {
            super(sourcePartition, sourceOffset, topic, partition, keySchema, key, valueSchema, value, timestamp, headers);
            this.source = source;
            this.recordOffset = recordOffset;
            this.sourceTimestamp = sourceTimestamp;
            this.bytes = bytes;
        }
    }

    private static Map<String, Object> sourcePartition(String topic, int partition) {
        Map<String, Object> sourcePartition = new HashMap<>();
        sourcePartition.put(SOURCE_TOPIC_KEY, topic);
        sourcePartition.put(SOURCE_PARTITION_KEY, partition);
        return sourcePartition;
    }

    /** Reads the stored next offset for each partition, falling back to the legacy format. */
    private Map<TopicPartition, Long> loadStoredOffsets(Collection<TopicPartition> partitions) {
        OffsetStorageReader reader = context.offsetStorageReader();
        Map<TopicPartition, Long> result = new HashMap<>();

        List<Map<String, Object>> keys = new ArrayList<>();
        for (TopicPartition tp : partitions) {
            keys.add(sourcePartition(tp.topic(), tp.partition()));
        }
        Map<Map<String, Object>, Map<String, Object>> stored = reader.offsets(keys);
        if (stored != null) {
            for (Map.Entry<Map<String, Object>, Map<String, Object>> entry : stored.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    continue;
                }
                Object topic = entry.getKey().get(SOURCE_TOPIC_KEY);
                Long partition = toLong(entry.getKey().get(SOURCE_PARTITION_KEY));
                Long offset = toLong(entry.getValue().get(OFFSET_KEY));
                if (topic instanceof String && partition != null && offset != null) {
                    result.put(new TopicPartition((String) topic, partition.intValue()), offset);
                }
            }
        }

        Map<String, Map<String, Object>> legacyByTopic = new HashMap<>();
        for (TopicPartition tp : partitions) {
            if (result.containsKey(tp)) {
                continue;
            }
            Map<String, Object> legacy = legacyByTopic.computeIfAbsent(tp.topic(), topic -> {
                Map<String, Object> value = reader.offset(Collections.singletonMap(SOURCE_TOPIC_KEY, topic));
                return value == null ? Collections.emptyMap() : value;
            });
            Long offset = toLong(legacy.get(LEGACY_PARTITION_PREFIX + tp.partition()));
            if (offset != null) {
                log.info("Using legacy stored offset {} for {}", offset, tp);
                result.put(tp, offset);
            }
        }
        return result;
    }

    private static Long toLong(Object value) {
        return value instanceof Number ? ((Number) value).longValue() : null;
    }

    /** Seeks newly assigned partitions to the offsets stored by Kafka Connect. Runs on the poll thread. */
    private final class OffsetRestoringListener implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            log.info("Task {} partitions revoked: {}", taskId, partitions);
            pending.keySet().removeAll(partitions);
            maybeCommitToSource(true);
            acknowledged.keySet().removeAll(partitions);
            committedToSource.keySet().removeAll(partitions);
            if (syncEmitter != null) {
                syncEmitter.forget(partitions);
            }
            ReplicatorMetrics current = metrics;
            if (current != null) {
                current.removePartitions(partitions);
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            log.info("Task {} partitions assigned: {}", taskId, partitions);
            if (partitions.isEmpty()) {
                return;
            }
            try {
                validateAssignment(partitions);
            } catch (ConnectException e) {
                log.error("Rejecting partition assignment: {}", e.getMessage());
                assignmentFailure = e;
                consumer.pause(partitions);
                return;
            }
            seekToStoredOffsets(partitions);
        }
    }

    @Override
    public void stop() {
        log.info("Stopping CustomSourceTask");
        stopping = true;
        KafkaConsumer<byte[], byte[]> current = consumer;
        if (current != null) {
            // Thread-safe: makes an in-progress poll() return right away so the lock is released
            current.wakeup();
        }
        closeConsumer();
        closeMetrics();
        log.info("CustomSourceTask stopped successfully");
    }

    private void closeMetrics() {
        ReplicatorMetrics current = metrics;
        metrics = null;
        if (current != null) {
            try {
                current.close();
            } catch (Exception e) {
                log.warn("Error closing metrics: {}", e.getMessage());
            }
        }
    }

    private void closeConsumer() {
        synchronized (consumerLock) {
            if (targetAdmin != null) {
                try {
                    targetAdmin.close(Duration.ZERO);
                } catch (Exception e) {
                    log.warn("Error closing target admin client: {}", e.getMessage());
                } finally {
                    targetAdmin = null;
                }
            }
            Producer<byte[], byte[]> producer = syncProducer;
            syncProducer = null;
            if (producer != null) {
                try {
                    producer.close(SYNC_PRODUCER_CLOSE_TIMEOUT);
                } catch (Exception e) {
                    log.warn("Error closing the offset syncs producer: {}", e.getMessage());
                }
            }
            if (consumer == null) {
                return;
            }
            maybeCommitToSource(true);
            try {
                log.debug("Closing Kafka consumer");
                consumer.close(CONSUMER_CLOSE_TIMEOUT);
                log.info("Source Kafka consumer closed successfully");
            } catch (Exception e) {
                log.error("Error closing consumer: {}", e.getMessage(), e);
            } finally {
                consumer = null;
            }
        }
    }
}
