package com.octavalo.kafka.connector;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.security.JaasContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CustomSourceConnectorConfigTest {

    @Test
    void testMissingBootstrapServers() {
        Map<String, String> props = new HashMap<>();
        props.put("source.topic", "test-topic");

        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    void testMissingSourceTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");

        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    void testRequiredConfigurations() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("localhost:9092", config.getSourceBootstrapServers());
        assertEquals("test-topic", config.getSourceTopic());
    }

    @Test
    void testDefaultValues() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("kafka-replicator-connector", config.getSourceGroupId());
        assertEquals(1000, config.getPollTimeoutMs());
        assertEquals(500, config.getMaxPollRecords());
        assertEquals("PLAINTEXT", config.getSourceSecurityProtocol());
        assertTrue(config.getPreservePartitions());
        assertTrue(config.getPreserveTimestamps());
    }

    @Test
    void testTargetTopicDefaultsToSourceTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "source-topic");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("source-topic", config.getTargetTopic());
    }

    @Test
    void testTargetTopicOverride() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "source-topic");
        props.put("target.topic", "target-topic");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("target-topic", config.getTargetTopic());
    }

    @Test
    void testCustomValues() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "kafka:9092");
        props.put("source.topic", "my-topic");
        props.put("source.group.id", "my-group");
        props.put("poll.timeout.ms", "2000");
        props.put("max.poll.records", "1000");
        props.put("source.security.protocol", "SASL_SSL");
        props.put("preserve.partitions", "false");
        props.put("preserve.timestamps", "false");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("kafka:9092", config.getSourceBootstrapServers());
        assertEquals("my-topic", config.getSourceTopic());
        assertEquals("my-group", config.getSourceGroupId());
        assertEquals(2000, config.getPollTimeoutMs());
        assertEquals(1000, config.getMaxPollRecords());
        assertEquals("SASL_SSL", config.getSourceSecurityProtocol());
        assertFalse(config.getPreservePartitions());
        assertFalse(config.getPreserveTimestamps());
    }

    @Test
    void testSaslConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"user\" password=\"pass\";");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("PLAIN", config.getSourceSaslMechanism());
        assertNotNull(config.getSourceSaslJaasConfig());
        assertTrue(config.getSourceSaslJaasConfig().contains("username"));
    }

    @Test
    void testSaslUsernamePasswordPlain() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.username", "testuser");
        props.put("source.sasl.password", "testpass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        String jaasConfig = config.getSourceSaslJaasConfig();
        assertNotNull(jaasConfig);
        assertTrue(jaasConfig.contains("PlainLoginModule"));
        assertTrue(jaasConfig.contains("testuser"));
        assertTrue(jaasConfig.contains("testpass"));
    }

    @Test
    void testSaslUsernamePasswordScram() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.sasl.mechanism", "SCRAM-SHA-256");
        props.put("source.sasl.username", "testuser");
        props.put("source.sasl.password", "testpass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        String jaasConfig = config.getSourceSaslJaasConfig();
        assertNotNull(jaasConfig);
        assertTrue(jaasConfig.contains("ScramLoginModule"));
        assertTrue(jaasConfig.contains("testuser"));
        assertTrue(jaasConfig.contains("testpass"));
    }

    @Test
    void testSaslJaasConfigTakesPrecedence() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.jaas.config", "custom jaas config");
        props.put("source.sasl.username", "testuser");
        props.put("source.sasl.password", "testpass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        String jaasConfig = config.getSourceSaslJaasConfig();
        assertEquals("custom jaas config", jaasConfig);
    }

    @Test
    void testSslTruststoreConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.security.protocol", "SSL");
        props.put("source.ssl.truststore.location", "/path/to/truststore.jks");
        props.put("source.ssl.truststore.password", "truststore-pass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("/path/to/truststore.jks", config.getSourceSslTruststoreLocation());
        assertEquals("truststore-pass", config.getSourceSslTruststorePassword());
    }

    @Test
    void testSslKeystoreConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.security.protocol", "SSL");
        props.put("source.ssl.keystore.location", "/path/to/keystore.jks");
        props.put("source.ssl.keystore.password", "keystore-pass");
        props.put("source.ssl.key.password", "key-pass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("/path/to/keystore.jks", config.getSourceSslKeystoreLocation());
        assertEquals("keystore-pass", config.getSourceSslKeystorePassword());
        assertEquals("key-pass", config.getSourceSslKeyPassword());
    }

    @Test
    void testSaslSslCombinedConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        props.put("source.security.protocol", "SASL_SSL");
        props.put("source.sasl.mechanism", "SCRAM-SHA-256");
        props.put("source.sasl.username", "testuser");
        props.put("source.sasl.password", "testpass");
        props.put("source.ssl.truststore.location", "/path/to/truststore.jks");
        props.put("source.ssl.truststore.password", "truststore-pass");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertEquals("SASL_SSL", config.getSourceSecurityProtocol());
        assertEquals("SCRAM-SHA-256", config.getSourceSaslMechanism());
        assertNotNull(config.getSourceSaslJaasConfig());
        assertEquals("/path/to/truststore.jks", config.getSourceSslTruststoreLocation());
        assertEquals("truststore-pass", config.getSourceSslTruststorePassword());
    }

    @Test
    void testNullSslConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");

        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);

        assertNull(config.getSourceSslTruststoreLocation());
        assertNull(config.getSourceSslTruststorePassword());
        assertNull(config.getSourceSslKeystoreLocation());
        assertNull(config.getSourceSslKeystorePassword());
        assertNull(config.getSourceSslKeyPassword());
    }

    // ------------------------------------------------------------------ validation

    private static Map<String, String> minimal() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", "test-topic");
        return props;
    }

    @Test
    @DisplayName("Blank bootstrap servers are rejected")
    void blankBootstrapServersRejected() {
        Map<String, String> props = minimal();
        props.put("source.bootstrap.servers", "  ");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    @DisplayName("Blank source topic is rejected")
    void blankSourceTopicRejected() {
        Map<String, String> props = minimal();
        props.put("source.topic", "");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    @DisplayName("Negative poll.timeout.ms is rejected")
    void negativePollTimeoutRejected() {
        Map<String, String> props = minimal();
        props.put("poll.timeout.ms", "-1");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    @DisplayName("max.poll.records of 0 is rejected")
    void zeroMaxPollRecordsRejected() {
        Map<String, String> props = minimal();
        props.put("max.poll.records", "0");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    @DisplayName("A blank target.topic falls back to the source topic")
    void blankTargetTopicFallsBack() {
        Map<String, String> props = minimal();
        props.put("target.topic", "   ");
        assertEquals("test-topic", new CustomSourceConnectorConfig(props).getTargetTopic());
    }

    @Test
    @DisplayName("Passwords are hidden when the config is printed")
    void passwordsAreMaskedInToString() {
        Map<String, String> props = minimal();
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.username", "alice");
        props.put("source.sasl.password", "super-secret");
        props.put("source.ssl.truststore.password", "ts-secret");
        String printed = new CustomSourceConnectorConfig(props).values().toString();
        assertFalse(printed.contains("super-secret"));
        assertFalse(printed.contains("ts-secret"));
    }

    // ------------------------------------------------------------------ BUG-6

    private static Map<String, Object> parseJaasOptions(String jaasConfig) {
        JaasContext context = JaasContext.loadClientContext(
                Collections.singletonMap(SaslConfigs.SASL_JAAS_CONFIG, new Password(jaasConfig)));
        return new HashMap<>(context.configurationEntries().get(0).getOptions());
    }

    @Test
    @DisplayName("The generated JAAS config can be parsed back to the same username and password")
    void generatedJaasConfigRoundTrips() {
        Map<String, String> props = minimal();
        props.put("source.sasl.mechanism", "PLAIN");
        props.put("source.sasl.username", "alice");
        props.put("source.sasl.password", "s3cret");

        Map<String, Object> options = parseJaasOptions(new CustomSourceConnectorConfig(props).getSourceSaslJaasConfig());
        assertEquals("alice", options.get("username"));
        assertEquals("s3cret", options.get("password"));
    }

    @Test
    @DisplayName("[BUG-6] A password containing quotes or backslashes is escaped in the JAAS config")
    void specialCharactersInPasswordAreEscaped() {
        String password = "pa\"ss\\word;";
        Map<String, String> props = minimal();
        props.put("source.sasl.mechanism", "SCRAM-SHA-256");
        props.put("source.sasl.username", "bob");
        props.put("source.sasl.password", password);

        String jaas = new CustomSourceConnectorConfig(props).getSourceSaslJaasConfig();
        Map<String, Object> options = assertDoesNotThrow(() -> parseJaasOptions(jaas),
                "generated JAAS config is not valid: " + jaas);
        assertEquals("bob", options.get("username"));
        assertEquals(password, options.get("password"));
    }

    @Test
    @DisplayName("[BUG-6] username/password without a SASL mechanism is rejected, not silently ignored")
    void usernamePasswordWithoutMechanismRejected() {
        Map<String, String> props = minimal();
        props.put("source.security.protocol", "SASL_SSL");
        props.put("source.sasl.username", "alice");
        props.put("source.sasl.password", "secret");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props),
                "credentials were given but would never be used; the connector would then fail to authenticate with no clear reason");
    }

    @Test
    @DisplayName("[BUG-6] username/password with a mechanism that can't use them (GSSAPI) is rejected")
    void usernamePasswordWithUnsupportedMechanismRejected() {
        Map<String, String> props = minimal();
        props.put("source.sasl.mechanism", "GSSAPI");
        props.put("source.sasl.username", "alice");
        props.put("source.sasl.password", "secret");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    // ------------------------------------------------------------------ target cluster

    @Test
    @DisplayName("Without target.bootstrap.servers there are no target admin properties")
    void noTargetAdminPropertiesByDefault() {
        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(minimal());
        assertNull(config.getTargetBootstrapServers());
        assertNull(config.getTargetAdminProperties());
    }

    @Test
    @DisplayName("A blank target.bootstrap.servers counts as not set")
    void blankTargetBootstrapServersIsIgnored() {
        Map<String, String> props = minimal();
        props.put("target.bootstrap.servers", "  ");
        assertNull(new CustomSourceConnectorConfig(props).getTargetAdminProperties());
    }

    @Test
    @DisplayName("target.admin.* settings are passed to the target admin client without the prefix")
    void targetAdminPropertiesUsePrefix() {
        Map<String, String> props = minimal();
        props.put("target.bootstrap.servers", "target:9092");
        props.put("target.admin.security.protocol", "SSL");
        props.put("target.admin.ssl.truststore.location", "/ts.jks");
        props.put("source.security.protocol", "SASL_SSL");

        java.util.Properties admin = new CustomSourceConnectorConfig(props).getTargetAdminProperties();
        assertEquals("target:9092", admin.get("bootstrap.servers"));
        assertEquals("SSL", admin.get("security.protocol"));
        assertEquals("/ts.jks", admin.get("ssl.truststore.location"));
        assertEquals(3, admin.size(), "source settings must not leak into the target client: " + admin.keySet());
    }
}
