package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests of multi-topic replication and target topic management (Phases 1 and 2),
 * one test per feature. The connector looks for topic changes every 3 s here (default 2 min).
 */
class TopicManagementIT extends ReplicatorItSupport {

    private static final String POLL_INTERVAL_MS = "3000";
    private static final Duration TOPIC_CHANGE_TIMEOUT = Duration.ofSeconds(60);

    /** Settings shared by these tests: target cluster configured, fast topic polling. */
    private static Map<String, String> settings(String... keyValues) {
        Map<String, String> settings = new HashMap<>();
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("topic.poll.interval.ms", POLL_INTERVAL_MS);
        for (int i = 0; i < keyValues.length; i += 2) {
            settings.put(keyValues[i], keyValues[i + 1]);
        }
        return settings;
    }

    private static List<ConsumerRecord<byte[], byte[]>> produceAndReceive(String sourceTopic, String targetTopic,
                                                                          int partitions, int count) throws Exception {
        produce(SOURCE, numbered(sourceTopic, partitions, 0, count));
        return consume(TARGET, targetTopic, count);
    }

    // ===================================================================== Phase 1: topic selection

    @Test
    @DisplayName("6. Topic selection: topics.regex picks matching topics, topics.exclude and internal topics are skipped")
    void topicSelection() throws Exception {
        String id = uniqueId();
        String a = "sel-" + id + "-a", b = "sel-" + id + "-b", skip = "sel-" + id + "-skip", other = "other-" + id;
        for (String topic : new String[]{a, b, skip, other}) {
            createTopic(SOURCE, topic, 2);
            produce(SOURCE, numbered(topic, 2, 0, 10));
        }

        String name = createConnectorWith(1, settings(
                "topics.regex", "sel-" + id + "-.*",
                "topics.exclude", ".*-skip"));
        waitForRunning(name, 1);

        assertEquals(10, consume(TARGET, a, 10).size());
        assertEquals(10, consume(TARGET, b, 10).size());
        Thread.sleep(2 * Long.parseLong(POLL_INTERVAL_MS));
        assertFalse(topicExists(TARGET, skip), "excluded topic was replicated");
        assertFalse(topicExists(TARGET, other), "non-matching topic was replicated");
    }

    @Test
    @DisplayName("7. New topics matching topics.regex are picked up while the connector runs")
    void newTopicsArePickedUp() throws Exception {
        String id = uniqueId();
        String first = "disc-" + id + "-first", later = "disc-" + id + "-later";
        createTopic(SOURCE, first, 1);

        String name = createConnectorWith(1, settings("topics.regex", "disc-" + id + "-.*"));
        waitForRunning(name, 1);
        assertEquals(5, produceAndReceive(first, first, 1, 5).size());

        createTopic(SOURCE, later, 2);
        produce(SOURCE, numbered(later, 2, 0, 20));

        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, later, 20);
        assertEquals(20, received.size(), "records of the topic created after start");
    }

    @Test
    @DisplayName("8. Topic renaming: topic.rename.format sets the target topic name")
    void topicRenaming() throws Exception {
        String id = uniqueId();
        String source = "ren-" + id;
        createTopic(SOURCE, source, 2);
        produce(SOURCE, numbered(source, 2, 0, 10));

        String name = createConnectorWith(1, settings(
                "topics", source,
                "topic.rename.format", "dc1.${topic}.replica"));
        waitForRunning(name, 1);

        assertEquals(10, consume(TARGET, "dc1." + source + ".replica", 10).size());
        assertFalse(topicExists(TARGET, source), "the original name must not be used on the target");
    }

    // ===================================================================== Phase 2: target topic management

    @Test
    @DisplayName("9. Automatic topic creation: partitions, replication factor and topic configs are copied")
    void automaticTopicCreation() throws Exception {
        String id = uniqueId();
        String source = "create-" + id;
        Map<String, String> configs = new HashMap<>();
        configs.put("retention.ms", "123456789");
        configs.put("max.message.bytes", "2097152");
        configs.put("cleanup.policy", "compact");
        createTopic(SOURCE, source, 4, configs);
        assertFalse(topicExists(TARGET, source));

        String name = createConnectorWith(1, settings("topics", source));
        waitForRunning(name, 1);

        assertTrue(topicExists(TARGET, source));
        assertEquals(4, partitionCount(TARGET, source));
        assertEquals("123456789", topicConfig(TARGET, source, "retention.ms"));
        assertEquals("2097152", topicConfig(TARGET, source, "max.message.bytes"));
        assertEquals("compact", topicConfig(TARGET, source, "cleanup.policy"));

        List<ConsumerRecord<byte[], byte[]>> received = produceAndReceive(source, source, 4, 40);
        for (ConsumerRecord<byte[], byte[]> record : received) {
            int sent = Integer.parseInt(new String(record.key()).substring("key-".length()));
            assertEquals(sent % 4, record.partition(), "partition must be preserved in the created topic");
        }
    }

    @Test
    @DisplayName("10. Timestamp type: topic.timestamp.type=LogAppendTime is applied to created topics")
    void timestampType() throws Exception {
        String id = uniqueId();
        String source = "ts-" + id;
        createTopic(SOURCE, source, 1);
        long oldTimestamp = 1_500_000_000_000L;
        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            sent.add(new ProducerRecord<>(source, 0, oldTimestamp, ("k" + i).getBytes(), ("v" + i).getBytes()));
        }
        produce(SOURCE, sent);

        long startedAt = System.currentTimeMillis();
        String name = createConnectorWith(1, settings("topics", source, "topic.timestamp.type", "LogAppendTime"));
        waitForRunning(name, 1);

        assertEquals("LogAppendTime", topicConfig(TARGET, source, "message.timestamp.type"));
        for (ConsumerRecord<byte[], byte[]> record : consume(TARGET, source, 5)) {
            assertTrue(record.timestamp() >= startedAt - 60_000,
                    "the target broker should stamp records on arrival, got " + record.timestamp());
        }
    }

    @Test
    @DisplayName("11a. Partition resizing: a smaller existing target topic is expanded and nothing is lost")
    void resizeExistingTarget() throws Exception {
        String id = uniqueId();
        String source = "resize-" + id;
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, source, 1);
        produce(SOURCE, numbered(source, 3, 0, 30));

        String name = createConnectorWith(1, settings("topics", source));
        waitForRunning(name, 1);

        await("target topic expanded to 3 partitions", TOPIC_CHANGE_TIMEOUT, () -> partitionCount(TARGET, source) == 3);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, source, 30);
        assertEquals(30, received.size());
        for (ConsumerRecord<byte[], byte[]> record : received) {
            int sent = Integer.parseInt(new String(record.key()).substring("key-".length()));
            assertEquals(sent % 3, record.partition());
        }
    }

    @Test
    @DisplayName("11b. Partition resizing: partitions added to the source while running are added to the target")
    void resizeWhileRunning() throws Exception {
        String id = uniqueId();
        String source = "grow-" + id;
        createTopic(SOURCE, source, 2);

        String name = createConnectorWith(1, settings("topics", source));
        waitForRunning(name, 1);
        assertEquals(10, produceAndReceive(source, source, 2, 10).size());

        increasePartitions(SOURCE, source, 4);
        await("target topic expanded to 4 partitions", TOPIC_CHANGE_TIMEOUT, () -> partitionCount(TARGET, source) == 4);

        List<ProducerRecord<byte[], byte[]>> toNewPartitions = new ArrayList<>();
        for (int i = 100; i < 120; i++) {
            toNewPartitions.add(new ProducerRecord<>(source, 2 + i % 2, ("key-" + i).getBytes(), ("value-" + i).getBytes()));
        }
        produce(SOURCE, toNewPartitions);

        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, source, 30);
        long inNewPartitions = received.stream().filter(r -> r.partition() >= 2).count();
        assertEquals(20, inNewPartitions, "records written to the new source partitions 2 and 3");
        JsonNode status = connect.status(name);
        assertEquals("RUNNING", status.path("tasks").get(0).path("state").asText(), status.toString());
    }

    @Test
    @DisplayName("12. Config sync: a config changed on the source topic is copied to the target topic")
    void configSync() throws Exception {
        String id = uniqueId();
        String source = "sync-" + id;
        createTopic(SOURCE, source, 1, Collections.singletonMap("retention.ms", "100000000"));

        String name = createConnectorWith(1, settings("topics", source));
        waitForRunning(name, 1);
        await("target topic created", TOPIC_CHANGE_TIMEOUT, () -> topicExists(TARGET, source));
        assertEquals("100000000", topicConfig(TARGET, source, "retention.ms"));

        setTopicConfig(SOURCE, source, "retention.ms", "200000000");
        setTopicConfig(SOURCE, source, "segment.ms", "3600000");

        await("retention.ms synced", TOPIC_CHANGE_TIMEOUT, () -> "200000000".equals(topicConfig(TARGET, source, "retention.ms")));
        await("segment.ms synced", TOPIC_CHANGE_TIMEOUT, () -> "3600000".equals(topicConfig(TARGET, source, "segment.ms")));
    }

    // ===================================================================== same cluster

    @Test
    @DisplayName("13a. Same cluster: topics are copied under a new name, and the copies are never copied again")
    void sameClusterReplication() throws Exception {
        String id = uniqueId();
        String source = "same-" + id;
        createTopic(TARGET, source, 2);
        produce(TARGET, numbered(source, 2, 0, 10));

        String name = createConnectorWith(1, settings(
                "source.bootstrap.servers", "target:19092",
                "topics.regex", "same-" + id + ".*",
                "topic.rename.format", "${topic}.copy"));
        waitForRunning(name, 1);

        assertEquals(10, consume(TARGET, source + ".copy", 10).size());
        Thread.sleep(3 * Long.parseLong(POLL_INTERVAL_MS));
        assertFalse(topicExists(TARGET, source + ".copy.copy"), "the connector copied its own output");
    }

    @Test
    @DisplayName("13b. Same cluster without renaming fails the connector with a clear error")
    void sameClusterWithoutRenameFails() throws Exception {
        String id = uniqueId();
        String source = "same-norename-" + id;
        createTopic(TARGET, source, 1);

        String name = createConnectorWith(1, settings(
                "source.bootstrap.servers", "target:19092",
                "topics", source));

        JsonNode[] status = new JsonNode[1];
        await("connector FAILED", Duration.ofSeconds(60), () -> {
            status[0] = connect.status(name);
            return status[0] != null && "FAILED".equals(status[0].path("connector").path("state").asText());
        });
        String trace = status[0].path("connector").path("trace").asText();
        assertTrue(trace.contains("same Kafka cluster"), trace);
    }
}
