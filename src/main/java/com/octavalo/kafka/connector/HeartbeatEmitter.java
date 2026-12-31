package com.octavalo.kafka.connector;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Writes a heartbeat (key: connector name, value and timestamp: the time it was written) to the heartbeats topic
 * on the source cluster at a fixed rate, on its own thread so slow admin work can't delay it.
 */
final class HeartbeatEmitter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatEmitter.class);
    /** Heartbeats are only useful while fresh. */
    static final long RETENTION_MS = TimeUnit.DAYS.toMillis(1);

    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final byte[] key;
    private final LongSupplier clock;
    private final ScheduledExecutorService executor;

    HeartbeatEmitter(Producer<byte[], byte[]> producer, String topic, String connectorName, LongSupplier clock) {
        this.producer = producer;
        this.topic = topic;
        this.key = connectorName.getBytes(StandardCharsets.UTF_8);
        this.clock = clock;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "replicator-heartbeats");
            thread.setDaemon(true);
            return thread;
        });
    }

    static Properties producerProperties(CustomSourceConnectorConfig config, String connectorName) {
        Properties props = config.getSourceClientProperties();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, connectorName + "-heartbeats");
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        return props;
    }

    static Producer<byte[], byte[]> defaultProducer(Properties props) {
        return new KafkaProducer<>(props);
    }

    void start(long intervalMs) {
        executor.scheduleAtFixedRate(this::beat, 0, intervalMs, TimeUnit.MILLISECONDS);
    }

    /** Writes one heartbeat. */
    void beat() {
        long now = clock.getAsLong();
        try {
            producer.send(new ProducerRecord<>(topic, 0, now, key, Long.toString(now).getBytes(StandardCharsets.UTF_8)),
                    (metadata, error) -> {
                        if (error != null) {
                            log.warn("Could not write heartbeat to '{}': {}", topic, error.getMessage());
                        }
                    });
        } catch (Exception e) {
            log.warn("Could not write heartbeat to '{}': {}", topic, e.getMessage());
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            producer.close(Duration.ofSeconds(10));
        } catch (Exception e) {
            log.warn("Error closing the heartbeat producer: {}", e.getMessage());
        }
    }
}
