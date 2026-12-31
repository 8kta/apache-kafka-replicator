package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

import static com.octavalo.kafka.connector.AdminTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Phase 4 in the connector and its configuration. */
class CustomSourceConnectorFailoverTest {

    private CustomSourceConnector connector;
    private MockAdminClient source;
    private MockAdminClient target;
    private Map<String, String> props;
    private Consumer<byte[], byte[]> syncsConsumer;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        connector = new CustomSourceConnector();
        connector.initialize(mock(ConnectorContext.class));
        source = cluster("source-id", 1);
        target = cluster("target-id", 3);
        addTopic(source, "orders", 2);
        Function<Properties, org.apache.kafka.clients.admin.Admin> factory =
                p -> "target:9092".equals(p.get("bootstrap.servers")) ? target : source;
        connector.setAdminFactory(factory);
        syncsConsumer = mock(Consumer.class);
        connector.setSyncsConsumerFactory(p -> syncsConsumer);
        props = new HashMap<>();
        props.put("name", "dr");
        props.put("source.bootstrap.servers", "source:9092");
        props.put("target.bootstrap.servers", "target:9092");
        props.put("topics", "orders");
        props.put("topic.poll.interval.ms", "3600000");
    }

    @AfterEach
    void tearDown() {
        connector.stop();
    }

    private static ConfigException configError(Map<String, String> props) {
        return assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    @Test
    @DisplayName("Tasks get both cluster IDs, for provenance headers and loop prevention")
    void clusterIdsPassedToTasks() {
        props.put("provenance.header.enable", "true");
        connector.start(props);
        List<Map<String, String>> tasks = connector.taskConfigs(2);
        for (Map<String, String> task : tasks) {
            assertEquals("source-id", task.get(CustomSourceConnector.TASK_SOURCE_CLUSTER_ID_CONFIG));
            assertEquals("target-id", task.get(CustomSourceConnector.TASK_TARGET_CLUSTER_ID_CONFIG));
            assertNull(task.get(CustomSourceConnector.TASK_OFFSET_SYNCS_TOPIC_CONFIG));
        }
    }

    @Test
    @DisplayName("Offset translation creates the syncs topic on the target and tells the tasks about it")
    void offsetTranslationSetup() throws Exception {
        props.put("offset.translation.enable", "true");
        connector.start(props);
        String topic = "_replicator-offset-syncs.dr";
        assertTrue(target.listTopics().names().get().contains(topic));
        assertEquals(1, describe(target, topic).partitions().size());
        assertEquals(3, describe(target, topic).partitions().get(0).replicas().size(), "RF capped at 3");
        assertEquals("delete", configs(target, topic).get("cleanup.policy"));
        assertNotNull(connector.offsetTranslator());
        for (Map<String, String> task : connector.taskConfigs(1)) {
            assertEquals(topic, task.get(CustomSourceConnector.TASK_OFFSET_SYNCS_TOPIC_CONFIG));
        }
        connector.stop();
        verify(syncsConsumer).close(any());
    }

    @Test
    @DisplayName("A configured syncs topic name is used, and an existing topic is kept")
    void customSyncsTopic() throws Exception {
        props.put("offset.translation.enable", "true");
        props.put("offset.translation.syncs.topic", "my-syncs");
        addTopic(target, "my-syncs", 1);
        connector.start(props);
        assertEquals("my-syncs", connector.taskConfigs(1).get(0).get(CustomSourceConnector.TASK_OFFSET_SYNCS_TOPIC_CONFIG));
    }

    @Test
    @DisplayName("Provenance headers and offset translation need target.bootstrap.servers")
    void needTarget() {
        props.remove("target.bootstrap.servers");
        props.put("provenance.header.enable", "true");
        assertTrue(configError(props).getMessage().contains("target.bootstrap.servers"));
        props.remove("provenance.header.enable");
        props.put("offset.translation.enable", "true");
        assertTrue(configError(props).getMessage().contains("target.bootstrap.servers"));
    }

    @Test
    @DisplayName("Offset translation needs preserve.partitions=true")
    void translationNeedsPreservedPartitions() {
        props.put("offset.translation.enable", "true");
        props.put("preserve.partitions", "false");
        assertTrue(configError(props).getMessage().contains("preserve.partitions"));
    }

    @Test
    @DisplayName("offset.start accepts only connect or consumer, and bad group patterns are rejected")
    void validation() {
        props.put("offset.start", "latest");
        configError(props);
        props.put("offset.start", "consumer");
        assertTrue(new CustomSourceConnectorConfig(props).isOffsetStartConsumer());
        props.put("offset.translation.enable", "true");
        props.put("offset.translation.groups", "(unclosed");
        assertTrue(configError(props).getMessage().contains("offset.translation.groups"));
    }

    @Test
    @DisplayName("Defaults: offset.start=connect, progress committed to the source, no headers, no translation")
    void defaults() {
        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);
        assertFalse(config.isOffsetStartConsumer());
        assertTrue(config.getSourceOffsetCommit());
        assertFalse(config.getProvenanceHeaderEnabled());
        assertFalse(config.getOffsetTranslationEnabled());
        assertEquals("_replicator-offset-syncs.dr", config.getOffsetSyncsTopic("dr"));
        assertEquals(60_000, config.getOffsetTranslationIntervalMs());
    }

    @Test
    @DisplayName("The syncs topic is never selected for replication")
    void syncsTopicNotReplicated() {
        addTopic(source, "_replicator-offset-syncs.other", 1);
        props.remove("topics");
        props.put("topics.regex", ".*");
        connector.start(props);
        assertEquals(java.util.Collections.singleton("orders"), connector.currentTopics());
    }
}
