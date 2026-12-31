package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mockingDetails;

/** Configuration handed to the source-cluster KafkaConsumer. */
class CustomSourceTaskConsumerConfigTest {

    private TaskTestSupport support;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = baseProps();
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private Map<String, Object> startAndCaptureConfig() {
        support.startTask(props);
        return support.lastConsumerConfig();
    }

    private static String str(Map<String, Object> config, String key) {
        Object value = config.get(key);
        return value == null ? null : String.valueOf(value);
    }

    @Test
    @DisplayName("Connects to source.bootstrap.servers")
    void bootstrapServers() {
        assertEquals("localhost:9092", str(startAndCaptureConfig(), ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    @Test
    @DisplayName("Reads raw bytes (no deserialization of keys or values)")
    void byteArrayDeserializers() {
        Map<String, Object> config = startAndCaptureConfig();
        assertEquals(ByteArrayDeserializer.class.getName(), str(config, ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG));
        assertEquals(ByteArrayDeserializer.class.getName(), str(config, ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG));
    }

    @Test
    @DisplayName("Applies max.poll.records")
    void maxPollRecords() {
        assertEquals("10", str(startAndCaptureConfig(), ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
    }

    @Test
    @DisplayName("Auto commit is off: progress is tracked through Connect offsets")
    void autoCommitDisabled() {
        assertEquals("false", str(startAndCaptureConfig(), ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }

    @Test
    @DisplayName("Starts from the earliest offset when there is no stored position")
    void autoOffsetResetEarliest() {
        assertEquals("earliest", str(startAndCaptureConfig(), ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
    }

    @Test
    @DisplayName("Uses PLAINTEXT by default")
    void defaultSecurityProtocol() {
        assertEquals("PLAINTEXT", str(startAndCaptureConfig(), "security.protocol"));
    }

    @Test
    @DisplayName("Without SASL/SSL settings no SASL or SSL properties are passed")
    void noSecurityPropertiesByDefault() {
        Map<String, Object> config = startAndCaptureConfig();
        for (String key : config.keySet()) {
            assertFalse(key.startsWith("sasl.") || key.startsWith("ssl."), "unexpected property " + key);
        }
    }

    @Test
    @DisplayName("Passes security protocol, SASL mechanism and an explicit JAAS config")
    void saslWithExplicitJaas() {
        String jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";";
        props.put("source.security.protocol", "SASL_SSL");
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.jaas.config", jaas);

        Map<String, Object> config = startAndCaptureConfig();
        assertEquals("SASL_SSL", str(config, "security.protocol"));
        assertEquals("PLAIN", str(config, "sasl.mechanism"));
        assertEquals(jaas, str(config, "sasl.jaas.config"));
    }

    @Test
    @DisplayName("Builds the JAAS config from source.sasl.username/password")
    void saslFromUsernamePassword() {
        props.put("source.security.protocol", "SASL_PLAINTEXT");
        props.put("source.sasl.mechanism", "SCRAM-SHA-512");
        props.put("source.sasl.username", "alice");
        props.put("source.sasl.password", "secret");

        String jaas = str(startAndCaptureConfig(), "sasl.jaas.config");
        assertNotNull(jaas);
        assertTrue(jaas.contains("ScramLoginModule"));
        assertTrue(jaas.contains("alice"));
    }

    @Test
    @DisplayName("Passes every SSL truststore/keystore setting")
    void sslSettings() {
        props.put("source.security.protocol", "SSL");
        props.put("source.ssl.truststore.location", "/ts.jks");
        props.put("source.ssl.truststore.password", "ts-pass");
        props.put("source.ssl.keystore.location", "/ks.jks");
        props.put("source.ssl.keystore.password", "ks-pass");
        props.put("source.ssl.key.password", "key-pass");

        Map<String, Object> config = startAndCaptureConfig();
        assertEquals("SSL", str(config, "security.protocol"));
        assertEquals("/ts.jks", str(config, "ssl.truststore.location"));
        assertEquals("ts-pass", str(config, "ssl.truststore.password"));
        assertEquals("/ks.jks", str(config, "ssl.keystore.location"));
        assertEquals("ks-pass", str(config, "ssl.keystore.password"));
        assertEquals("key-pass", str(config, "ssl.key.password"));
    }

    @Test
    @DisplayName("Subscribes to the source topic on a fresh start")
    void subscribesToSourceTopicOnFreshStart() {
        support.startTask(props);
        assertEquals(partitions(0, 1, 2),
                consumedPartitions(support.lastConsumer(), partitions(0, 1, 2)));
    }

    @Test
    @DisplayName("stop() closes the source consumer")
    void stopClosesConsumer() {
        CustomSourceTask task = support.startTask(props);
        task.stop();
        assertTrue(mockingDetails(support.lastConsumer()).getInvocations().stream()
                .anyMatch(i -> i.getMethod().getName().equals("close")), "consumer was not closed");
    }

    @Test
    @DisplayName("Metadata refresh follows topic.poll.interval.ms so new source partitions are noticed quickly")
    void metadataMaxAgeFollowsTopicPollInterval() {
        props.put("topic.poll.interval.ms", "5000");
        assertEquals("5000", str(startAndCaptureConfig(), ConsumerConfig.METADATA_MAX_AGE_CONFIG));
    }

    @Test
    @DisplayName("source.consumer.* settings are passed to the consumer, except the ones the replicator manages")
    void consumerOverrides() {
        props.put("source.consumer.fetch.max.bytes", "1048576");
        props.put("source.consumer.metadata.max.age.ms", "1000");
        props.put("source.consumer.enable.auto.commit", "true");
        props.put("source.consumer.group.id", "hijacked");

        Map<String, Object> config = startAndCaptureConfig();
        assertEquals("1048576", str(config, "fetch.max.bytes"));
        assertEquals("1000", str(config, ConsumerConfig.METADATA_MAX_AGE_CONFIG));
        assertEquals("false", str(config, ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
        assertEquals(GROUP_ID, str(config, ConsumerConfig.GROUP_ID_CONFIG));
    }
}
