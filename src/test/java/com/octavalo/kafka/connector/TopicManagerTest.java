package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static com.octavalo.kafka.connector.AdminTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

/** Automatic topic creation, partition resizing, config sync and timestamp type (Phase 2). */
class TopicManagerTest {

    private MockAdminClient source;
    private MockAdminClient target;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        source = cluster("source-cluster", 3);
        target = cluster("target-cluster", 3);
        props = new HashMap<>();
        props.put("source.bootstrap.servers", "source:9092");
        props.put("target.bootstrap.servers", "target:9092");
        props.put("topics.regex", ".*");
    }

    private void reconcile(String... topics) throws Exception {
        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);
        new TopicManager(source, target, config, new TopicNamer(config)).reconcile(Arrays.asList(topics));
    }

    // ------------------------------------------------------------------ auto create

    @Test
    @DisplayName("A missing target topic is created with the source's partitions, replication factor and configs")
    void createsMissingTopic() throws Exception {
        addTopic(source, "orders", 6, 3, map("retention.ms", "86400000", "cleanup.policy", "compact"));

        reconcile("orders");

        assertTrue(exists(target, "orders"));
        assertEquals(6, partitions(target, "orders"));
        assertEquals(3, replicationFactor(target, "orders"));
        assertEquals("86400000", configs(target, "orders").get("retention.ms"));
        assertEquals("compact", configs(target, "orders").get("cleanup.policy"));
    }

    @Test
    @DisplayName("The created topic uses topic.rename.format")
    void createsRenamedTopic() throws Exception {
        props.put("topic.rename.format", "dc1.${topic}");
        addTopic(source, "orders", 2);
        reconcile("orders");
        assertTrue(exists(target, "dc1.orders"));
        assertFalse(exists(target, "orders"));
    }

    @Test
    @DisplayName("Replication factor is capped at the number of target brokers")
    void replicationFactorCapped() throws Exception {
        target = cluster("small-target", 1);
        addTopic(source, "orders", 2, 3, Collections.emptyMap());
        reconcile("orders");
        assertEquals(1, replicationFactor(target, "orders"));
    }

    @Test
    @DisplayName("topic.replication.factor overrides the source's replication factor")
    void explicitReplicationFactor() throws Exception {
        props.put("topic.replication.factor", "2");
        addTopic(source, "orders", 2, 3, Collections.emptyMap());
        reconcile("orders");
        assertEquals(2, replicationFactor(target, "orders"));
    }

    @Test
    @DisplayName("Cluster-specific and excluded configs are not copied")
    void excludedConfigsNotCopied() throws Exception {
        props.put("topic.config.sync.exclude", "segment.bytes");
        addTopic(source, "orders", 1, 1, map(
                "retention.ms", "1000",
                "leader.replication.throttled.replicas", "0:1",
                "confluent.placement.constraints", "{}",
                "segment.bytes", "1048576"));

        reconcile("orders");

        Map<String, String> copied = configs(target, "orders");
        assertEquals("1000", copied.get("retention.ms"));
        assertFalse(copied.containsKey("leader.replication.throttled.replicas"));
        assertFalse(copied.containsKey("confluent.placement.constraints"));
        assertFalse(copied.containsKey("segment.bytes"));
    }

    @Test
    @DisplayName("min.insync.replicas above the target replication factor is not copied")
    void minIsrRespectsTargetReplicationFactor() throws Exception {
        target = cluster("small-target", 1);
        addTopic(source, "orders", 1, 3, map("min.insync.replicas", "2"));
        reconcile("orders");
        assertFalse(configs(target, "orders").containsKey("min.insync.replicas"),
                "with replication factor 1, min.insync.replicas=2 would reject every acks=all write");
    }

    @Test
    @DisplayName("min.insync.replicas is copied when the target can satisfy it")
    void minIsrCopiedWhenPossible() throws Exception {
        addTopic(source, "orders", 1, 3, map("min.insync.replicas", "2"));
        reconcile("orders");
        assertEquals("2", configs(target, "orders").get("min.insync.replicas"));
    }

    @Test
    @DisplayName("topic.auto.create=false leaves missing topics alone")
    void autoCreateDisabled() throws Exception {
        props.put("topic.auto.create", "false");
        addTopic(source, "orders", 2);
        reconcile("orders");
        assertFalse(exists(target, "orders"));
    }

    @Test
    @DisplayName("A source topic deleted in the meantime is skipped without failing the others")
    void vanishedSourceTopicSkipped() throws Exception {
        addTopic(source, "orders", 2);
        reconcile("orders", "deleted-topic");
        assertTrue(exists(target, "orders"));
        assertFalse(exists(target, "deleted-topic"));
    }

    // ------------------------------------------------------------------ timestamp type

    @Test
    @DisplayName("The source's message.timestamp.type is copied by default")
    void timestampTypeCopied() throws Exception {
        addTopic(source, "orders", 1, 1, map("message.timestamp.type", "LogAppendTime"));
        reconcile("orders");
        assertEquals("LogAppendTime", configs(target, "orders").get("message.timestamp.type"));
    }

    @Test
    @DisplayName("topic.timestamp.type overrides the source's timestamp type on created topics")
    void timestampTypeOverrideOnCreate() throws Exception {
        props.put("topic.timestamp.type", "CreateTime");
        addTopic(source, "orders", 1, 1, map("message.timestamp.type", "LogAppendTime"));
        reconcile("orders");
        assertEquals("CreateTime", configs(target, "orders").get("message.timestamp.type"));
    }

    @Test
    @DisplayName("topic.timestamp.type is enforced on existing topics by config sync")
    void timestampTypeEnforcedBySync() throws Exception {
        props.put("topic.timestamp.type", "LogAppendTime");
        addTopic(source, "orders", 1);
        addTopic(target, "orders", 1);
        reconcile("orders");
        assertEquals("LogAppendTime", configs(target, "orders").get("message.timestamp.type"));
    }

    // ------------------------------------------------------------------ resize

    @Test
    @DisplayName("A target topic with fewer partitions is expanded to the source's count")
    void expandsSmallerTarget() throws Exception {
        addTopic(source, "orders", 6);
        addTopic(target, "orders", 2);
        reconcile("orders");
        assertEquals(6, partitions(target, "orders"));
    }

    @Test
    @DisplayName("A target topic with more partitions is left alone (partitions can't be removed)")
    void largerTargetUntouched() throws Exception {
        addTopic(source, "orders", 2);
        addTopic(target, "orders", 6);
        reconcile("orders");
        assertEquals(6, partitions(target, "orders"));
        verify(target, never()).createPartitions(anyMap(), any());
    }

    @Test
    @DisplayName("No resizing with topic.auto.resize=false or preserve.partitions=false")
    void resizeDisabled() throws Exception {
        addTopic(source, "orders", 6);
        addTopic(target, "orders", 2);
        props.put("topic.auto.resize", "false");
        reconcile("orders");
        assertEquals(2, partitions(target, "orders"));

        props.remove("topic.auto.resize");
        props.put("preserve.partitions", "false");
        reconcile("orders");
        assertEquals(2, partitions(target, "orders"));
    }

    // ------------------------------------------------------------------ config sync

    @Test
    @DisplayName("Changed source configs are copied to the existing target topic")
    void syncsChangedConfigs() throws Exception {
        addTopic(source, "orders", 1, 1, map("retention.ms", "5000", "cleanup.policy", "compact"));
        addTopic(target, "orders", 1, 1, map("retention.ms", "1000", "max.message.bytes", "2048"));

        reconcile("orders");

        Map<String, String> synced = configs(target, "orders");
        assertEquals("5000", synced.get("retention.ms"));
        assertEquals("compact", synced.get("cleanup.policy"));
        assertEquals("2048", synced.get("max.message.bytes"), "target-only settings are kept");
    }

    @Test
    @DisplayName("Nothing is altered when the configs already match")
    void noAlterWhenInSync() throws Exception {
        addTopic(source, "orders", 1, 1, map("retention.ms", "5000"));
        addTopic(target, "orders", 1, 1, map("retention.ms", "5000"));
        reconcile("orders");
        verify(target, never()).incrementalAlterConfigs(anyMap(), any());
    }

    @Test
    @DisplayName("topic.config.sync=false leaves existing target configs alone")
    void configSyncDisabled() throws Exception {
        props.put("topic.config.sync", "false");
        addTopic(source, "orders", 1, 1, map("retention.ms", "5000"));
        addTopic(target, "orders", 1, 1, map("retention.ms", "1000"));
        reconcile("orders");
        assertEquals("1000", configs(target, "orders").get("retention.ms"));
    }

    private static <T> T any() {
        return org.mockito.ArgumentMatchers.any();
    }
}
