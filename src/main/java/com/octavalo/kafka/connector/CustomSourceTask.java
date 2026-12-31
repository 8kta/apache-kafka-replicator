package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class CustomSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(CustomSourceTask.class);

    /** Connect source-partition keys: one source partition per Kafka topic-partition. */
    static final String SOURCE_TOPIC_KEY = "source_topic";
    static final String SOURCE_PARTITION_KEY = "source_partition";
    /** Connect source-offset key: the next offset to read from that partition. */
    static final String OFFSET_KEY = "offset";
    /** Offsets written by earlier versions: {source_topic: t} -> {partition_N: nextOffset}. */
    private static final String LEGACY_PARTITION_PREFIX = "partition_";

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

    /** Guards every use of the consumer except wakeup(), which is thread-safe. */
    private final Object consumerLock = new Object();
    private volatile KafkaConsumer<byte[], byte[]> consumer;
    private volatile boolean stopping;

    private CustomSourceConnectorConfig config;
    private String sourceTopic;
    private String targetTopic;
    private String taskId;
    private boolean preservePartitions;
    private boolean preserveTimestamps;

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
            sourceTopic = config.getSourceTopic();
            targetTopic = config.getTargetTopic();
            preservePartitions = config.getPreservePartitions();
            preserveTimestamps = config.getPreserveTimestamps();
            stopping = false;
            log.info("Task ID: {}", taskId);

            log.info("Creating Kafka consumer for source cluster: {}", config.getSourceBootstrapServers());
            synchronized (consumerLock) {
                consumer = new KafkaConsumer<>(consumerProperties());
                // All tasks share one consumer group, so the group coordinator splits the partitions
                // between them. Stored Connect offsets are applied each time partitions are assigned.
                consumer.subscribe(Collections.singletonList(sourceTopic), new OffsetRestoringListener());
            }

            log.info("CustomSourceTask started successfully");
            log.info("Replicating from source topic '{}' to target topic '{}'", sourceTopic, targetTopic);
            log.info("Preserve partitions: {}, Preserve timestamps: {}", preservePartitions, preserveTimestamps);

        } catch (ConnectException e) {
            log.error("Failed to start task: {}", e.getMessage());
            closeConsumer();
            throw e;
        } catch (Exception e) {
            log.error("Unexpected error while starting task: {}", e.getMessage(), e);
            closeConsumer();
            throw new ConnectException("Failed to start task: " + e.getMessage(), e);
        }
    }

    private Properties consumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getSourceBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getSourceGroupId());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, config.getSourceGroupId() + "-task-" + taskId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, config.getMaxPollRecords());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put("security.protocol", config.getSourceSecurityProtocol());

        putIfNotNull(props, "sasl.mechanism", config.getSourceSaslMechanism());
        putIfNotNull(props, "sasl.jaas.config", config.getSourceSaslJaasConfig());
        putIfNotNull(props, "ssl.truststore.location", config.getSourceSslTruststoreLocation());
        putIfNotNull(props, "ssl.truststore.password", config.getSourceSslTruststorePassword());
        putIfNotNull(props, "ssl.keystore.location", config.getSourceSslKeystoreLocation());
        putIfNotNull(props, "ssl.keystore.password", config.getSourceSslKeystorePassword());
        putIfNotNull(props, "ssl.key.password", config.getSourceSslKeyPassword());

        log.debug("Security protocol: {}, SASL mechanism: {}",
                config.getSourceSecurityProtocol(), config.getSourceSaslMechanism());
        return props;
    }

    private static void putIfNotNull(Properties props, String key, String value) {
        if (value != null) {
            props.put(key, value);
        }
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

            if (records.isEmpty()) {
                log.trace("No records available in this poll cycle");
                return null;
            }

            log.debug("Polled {} records from source topic '{}'", records.count(), sourceTopic);
            List<SourceRecord> sourceRecords = new ArrayList<>(records.count());
            for (ConsumerRecord<byte[], byte[]> record : records) {
                sourceRecords.add(toSourceRecord(record));
            }
            return sourceRecords;
        }
    }

    private SourceRecord toSourceRecord(ConsumerRecord<byte[], byte[]> record) {
        ConnectHeaders headers = new ConnectHeaders();
        if (record.headers() != null) {
            record.headers().forEach(h -> headers.add(h.key(), h.value(), Schema.OPTIONAL_BYTES_SCHEMA));
        }

        Integer targetPartition = preservePartitions ? record.partition() : null;
        // A negative timestamp means the source record has none; the producer would reject it
        Long timestamp = preserveTimestamps && record.timestamp() >= 0 ? record.timestamp() : null;

        return new SourceRecord(
                sourcePartition(record.partition()),
                Collections.singletonMap(OFFSET_KEY, record.offset() + 1),
                targetTopic,
                targetPartition,
                Schema.OPTIONAL_BYTES_SCHEMA,
                record.key(),
                Schema.OPTIONAL_BYTES_SCHEMA,
                record.value(),
                timestamp,
                headers);
    }

    private Map<String, Object> sourcePartition(int partition) {
        Map<String, Object> sourcePartition = new HashMap<>();
        sourcePartition.put(SOURCE_TOPIC_KEY, sourceTopic);
        sourcePartition.put(SOURCE_PARTITION_KEY, partition);
        return sourcePartition;
    }

    /** Reads the stored next offset for each partition, falling back to the legacy format. */
    private Map<Integer, Long> loadStoredOffsets(Collection<TopicPartition> partitions) {
        OffsetStorageReader reader = context.offsetStorageReader();
        Map<Integer, Long> result = new HashMap<>();

        List<Map<String, Object>> keys = new ArrayList<>();
        for (TopicPartition tp : partitions) {
            keys.add(sourcePartition(tp.partition()));
        }
        Map<Map<String, Object>, Map<String, Object>> stored = reader.offsets(keys);
        if (stored != null) {
            for (Map.Entry<Map<String, Object>, Map<String, Object>> entry : stored.entrySet()) {
                Long partition = toLong(entry.getKey() == null ? null : entry.getKey().get(SOURCE_PARTITION_KEY));
                Long offset = toLong(entry.getValue() == null ? null : entry.getValue().get(OFFSET_KEY));
                if (partition != null && offset != null) {
                    result.put(partition.intValue(), offset);
                }
            }
        }

        Map<String, Object> legacy = null;
        for (TopicPartition tp : partitions) {
            if (result.containsKey(tp.partition())) {
                continue;
            }
            if (legacy == null) {
                legacy = reader.offset(Collections.singletonMap(SOURCE_TOPIC_KEY, sourceTopic));
                if (legacy == null) {
                    legacy = Collections.emptyMap();
                }
            }
            Long offset = toLong(legacy.get(LEGACY_PARTITION_PREFIX + tp.partition()));
            if (offset != null) {
                log.info("Using legacy stored offset {} for partition {}", offset, tp.partition());
                result.put(tp.partition(), offset);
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
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            log.info("Task {} partitions assigned: {}", taskId, partitions);
            if (partitions.isEmpty()) {
                return;
            }
            Map<Integer, Long> stored = loadStoredOffsets(partitions);
            for (TopicPartition tp : partitions) {
                Long offset = stored.get(tp.partition());
                if (offset != null) {
                    consumer.seek(tp, offset);
                    log.info("Resuming partition {} from stored offset {}", tp.partition(), offset);
                } else {
                    log.info("No stored offset for partition {}, starting from the earliest offset", tp.partition());
                }
            }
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
        log.info("CustomSourceTask stopped successfully");
    }

    private void closeConsumer() {
        synchronized (consumerLock) {
            if (consumer == null) {
                return;
            }
            try {
                log.debug("Closing Kafka consumer");
                consumer.close(CLOSE_TIMEOUT);
                log.info("Source Kafka consumer closed successfully");
            } catch (Exception e) {
                log.error("Error closing consumer: {}", e.getMessage(), e);
            } finally {
                consumer = null;
            }
        }
    }
}
