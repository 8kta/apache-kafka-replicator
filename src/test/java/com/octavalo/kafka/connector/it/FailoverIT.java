package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Phase 4 end-to-end tests: consumer offset translation, two-way replication without loops, start position. */
class FailoverIT extends ReplicatorItSupport {

    private static final String ORIGIN_HEADER = "__replicator.origin";

    private static Map<String, String> config(String... keyValues) {
        Map<String, String> config = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            config.put(keyValues[i], keyValues[i + 1]);
        }
        return config;
    }

    private static Map<TopicPartition, Long> groupOffsets(org.testcontainers.kafka.KafkaContainer cluster, String group)
            throws Exception {
        try (Admin admin = admin(cluster)) {
            Map<TopicPartition, Long> result = new HashMap<>();
            admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
                    .forEach((tp, offset) -> {
                        if (offset != null) {
                            result.put(tp, offset.offset());
                        }
                    });
            return result;
        }
    }

    private static Properties consumerProps(org.testcontainers.kafka.KafkaContainer cluster, String group) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return props;
    }

    private static String header(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    // ===================================================================== offset translation

    @Test
    @DisplayName("18. Offset translation: a consumer group fails over to the target and continues without loss or duplicates")
    void consumerGroupFailsOver() throws Exception {
        String topic = "orders-" + uniqueId();
        String target = "dc1." + topic;
        String group = "billing-" + uniqueId();
        createTopic(SOURCE, topic, 2);
        List<ProducerRecord<byte[], byte[]>> sent = numbered(topic, 2, 0, 400);
        produce(SOURCE, sent);

        createConnectorWith(2, config(
                "topics", topic,
                "topic.rename.format", "dc1.${topic}",
                "target.bootstrap.servers", "target:19092",
                "offset.translation.enable", "true",
                "offset.translation.interval.ms", "2000",
                // a sync for every record, so the translation is exact and the test can demand no duplicates
                "offset.translation.sync.interval.ms", "0"));
        assertEquals(400, consume(TARGET, target, 400).size());

        // The application reads 250 records on the source cluster and commits, then the source "fails"
        Set<String> readOnSource = new HashSet<>();
        try (KafkaConsumer<byte[], byte[]> app = new KafkaConsumer<>(consumerProps(SOURCE, group))) {
            List<TopicPartition> partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
            app.assign(partitions);
            app.seekToBeginning(partitions);
            Map<TopicPartition, OffsetAndMetadata> positions = new HashMap<>();
            while (readOnSource.size() < 250) {
                for (ConsumerRecord<byte[], byte[]> record : app.poll(Duration.ofMillis(500))) {
                    if (readOnSource.size() < 250) {
                        readOnSource.add(str(record.key()));
                        positions.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                    }
                }
            }
            app.commitSync(positions);
        }

        await("translated offsets of " + group + " on the target", Duration.ofSeconds(60),
                () -> groupOffsets(TARGET, group).size() == 2);
        Map<TopicPartition, Long> translated = groupOffsets(TARGET, group);
        System.out.println("[FailoverIT] source offsets " + groupOffsets(SOURCE, group) + " -> target " + translated);

        // The application restarts against the target cluster with the same group, and must not reset
        List<String> readOnTarget = new ArrayList<>();
        Properties props = consumerProps(TARGET, group);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        try (KafkaConsumer<byte[], byte[]> app = new KafkaConsumer<>(props)) {
            app.subscribe(Collections.singleton(target));
            long until = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < until && readOnTarget.size() < 150) {
                app.poll(Duration.ofMillis(500)).forEach(r -> readOnTarget.add(str(r.key())));
            }
            long settle = System.currentTimeMillis() + SETTLE_TIME.toMillis();
            while (System.currentTimeMillis() < settle) {
                app.poll(Duration.ofMillis(500)).forEach(r -> readOnTarget.add(str(r.key())));
            }
        }

        Set<String> expected = sent.stream().map(r -> str(r.key())).collect(Collectors.toSet());
        expected.removeAll(readOnSource);
        Set<String> reread = new HashSet<>(readOnTarget);
        reread.retainAll(readOnSource);
        Set<String> missing = new HashSet<>(expected);
        missing.removeAll(readOnTarget);
        assertTrue(missing.isEmpty(), missing.size() + " records lost in the failover, e.g. " + sample(missing));
        assertTrue(reread.isEmpty(), reread.size() + " records read twice, e.g. " + sample(reread));
        assertEquals(150, readOnTarget.size());
    }

    @Test
    @DisplayName("18b. A consumer group that is active on the target cluster keeps its own offsets")
    void activeTargetGroupLeftAlone() throws Exception {
        String topic = "active-" + uniqueId();
        String group = "live-" + uniqueId();
        createTopic(SOURCE, topic, 1);
        produce(SOURCE, numbered(topic, 1, 0, 50));
        createConnectorWith(1, config(
                "topics", topic,
                "target.bootstrap.servers", "target:19092",
                "offset.translation.enable", "true",
                "offset.translation.interval.ms", "2000",
                "offset.translation.sync.interval.ms", "0"));
        consume(TARGET, topic, 50);

        try (Admin admin = admin(SOURCE)) {
            admin.alterConsumerGroupOffsets(group, Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(40))).all().get();
        }
        // A member of the group is running on the target and has read nothing yet
        try (KafkaConsumer<byte[], byte[]> live = new KafkaConsumer<>(consumerProps(TARGET, group))) {
            live.subscribe(Collections.singleton(topic));
            long until = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < until) {
                live.poll(Duration.ofMillis(200)); // stays in the group, doesn't commit
            }
            try (Admin admin = admin(TARGET)) {
                ConsumerGroupDescription description = admin.describeConsumerGroups(Collections.singleton(group))
                        .describedGroups().get(group).get();
                assertEquals(ConsumerGroupState.STABLE, description.state());
            }
            assertTrue(groupOffsets(TARGET, group).isEmpty(), "offsets of an active group must not be changed");
        }
        // Once the member is gone, the translation applies
        await("translated offsets after the group became inactive", Duration.ofSeconds(60),
                () -> Long.valueOf(40).equals(groupOffsets(TARGET, group).get(new TopicPartition(topic, 0))));
    }

    // ===================================================================== loop prevention

    @Test
    @DisplayName("19. Two-way replication of the same topic with provenance headers: every record exists once on each side")
    void activeActiveWithoutLoops() throws Exception {
        String topic = "aa-" + uniqueId();
        createTopic(SOURCE, topic, 1);
        createTopic(TARGET, topic, 1);

        // A -> B (the worker writes to B) and B -> A (records written back to A through a producer override)
        createConnectorWith(1, config(
                "topics", topic,
                "target.bootstrap.servers", "target:19092",
                "provenance.header.enable", "true"));
        createConnectorWith(1, config(
                "source.bootstrap.servers", "target:19092",
                "topics", topic,
                "target.bootstrap.servers", "source:19092",
                "producer.override.bootstrap.servers", "source:19092",
                "provenance.header.enable", "true"));

        List<ProducerRecord<byte[], byte[]>> onA = new ArrayList<>();
        List<ProducerRecord<byte[], byte[]>> onB = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            onA.add(new ProducerRecord<>(topic, 0, bytes("a-" + i), bytes("from A")));
            onB.add(new ProducerRecord<>(topic, 0, bytes("b-" + i), bytes("from B")));
        }
        produce(SOURCE, onA);
        produce(TARGET, onB);

        List<ProducerRecord<byte[], byte[]>> all = new ArrayList<>(onA);
        all.addAll(onB);
        assertNoLossOrDuplicates(all, consume(SOURCE, topic, 100));
        // consume() kept reading for a few seconds; wait a bit longer to be sure nothing is bouncing back and forth
        Thread.sleep(5000);
        List<ConsumerRecord<byte[], byte[]>> onTarget = consumeAvailable(TARGET, topic);
        assertNoLossOrDuplicates(all, onTarget);
        assertNoLossOrDuplicates(all, consumeAvailable(SOURCE, topic));

        String sourceClusterId;
        try (Admin admin = admin(SOURCE)) {
            sourceClusterId = admin.describeCluster().clusterId().get();
        }
        for (ConsumerRecord<byte[], byte[]> record : onTarget) {
            String origin = header(record, ORIGIN_HEADER);
            if (str(record.key()).startsWith("a-")) {
                assertNotNull(origin, "copies carry their origin");
                assertTrue(origin.startsWith(sourceClusterId + "," + topic + ",0,"), origin);
            } else {
                assertNull(origin, "records produced on B have no origin header on B");
            }
        }
    }

    // ===================================================================== start position

    @Test
    @DisplayName("20. offset.start=consumer resumes from the source group's offset, and progress is committed to it")
    void startFromConsumerGroup() throws Exception {
        String topic = "start-" + uniqueId();
        String name = "start-" + uniqueId();
        createTopic(SOURCE, topic, 1);
        produce(SOURCE, numbered(topic, 1, 0, 30));

        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("tasks.max", "1");
        settings.put("source.bootstrap.servers", "source:19092");
        settings.put("source.group.id", name);
        settings.put("topics", topic);
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", BYTE_ARRAY_CONVERTER);
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);
        connect.createConnector(name, settings);
        try {
            consume(TARGET, topic, 30);
            // Progress shows up in the source consumer group, like any consumer's
            TopicPartition tp = new TopicPartition(topic, 0);
            await("replicator progress committed to the source group", Duration.ofSeconds(30),
                    () -> Long.valueOf(30).equals(groupOffsets(SOURCE, name).get(tp)));

            // The connector is removed (Connect keeps its offset, 30) and the group is moved to 60, as if
            // another tool had replicated up to there
            connect.deleteConnector(name);
            // Deleting is asynchronous: the group only accepts new offsets once the old task has left it
            await("group moved to offset 60", Duration.ofSeconds(60), () -> {
                try (Admin admin = admin(SOURCE)) {
                    admin.alterConsumerGroupOffsets(name, Map.of(tp, new OffsetAndMetadata(60))).all().get();
                    return true;
                } catch (Exception e) {
                    return false; // the old members are still leaving the group
                }
            });
            produce(SOURCE, numbered(topic, 1, 30, 100));

            settings.put("offset.start", "consumer");
            connect.createConnector(name, settings);
            List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, topic, 70);
            List<String> keys = received.stream().map(r -> str(r.key())).collect(Collectors.toList());
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                expected.add("key-" + i);
            }
            for (int i = 60; i < 100; i++) {
                expected.add("key-" + i);
            }
            assertEquals(expected, keys, "resumed at the group's offset 60, not Connect's 30");
            await("progress committed to the source group", Duration.ofSeconds(30),
                    () -> Long.valueOf(100).equals(groupOffsets(SOURCE, name).get(tp)));
        } finally {
            connect.deleteConnector(name);
        }
    }
}
