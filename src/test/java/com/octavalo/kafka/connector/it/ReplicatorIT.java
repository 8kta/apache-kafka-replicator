package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests of record replication: content, preservation options, several tasks, restarts and
 * the target partition check. See {@link ReplicatorItSupport} for the environment.
 */
class ReplicatorIT extends ReplicatorItSupport {

    // ===================================================================== scenarios

    @Test
    @DisplayName("1. Keys, values, headers, timestamps, null keys and tombstones arrive unchanged, in the same partition and order")
    void replicatesRecordsUnchanged() throws Exception {
        String source = topic("basic-src"), target = topic("basic-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 3);

        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        long baseTimestamp = 1_600_000_000_000L; // fixed, clearly not "now"
        for (int i = 0; i < 30; i++) {
            RecordHeaders headers = new RecordHeaders();
            headers.add("trace-id", bytes("trace-" + i));
            headers.add("binary", new byte[]{0, (byte) i, (byte) 0xFF});
            sent.add(new ProducerRecord<>(source, i % 3, baseTimestamp + i, bytes("key-" + i), bytes("value-" + i), headers));
        }
        sent.add(new ProducerRecord<>(source, 0, baseTimestamp + 100, null, bytes("no-key")));
        sent.add(new ProducerRecord<>(source, 1, baseTimestamp + 101, bytes("deleted-key"), (byte[]) null)); // tombstone
        produce(SOURCE, sent);

        // Also exercises the target partition check passing against a real cluster
        startConnector(source, target, 1, Collections.singletonMap("target.bootstrap.servers", "target:19092"));
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertEquals(sent.size(), received.size(), "record count");
        for (int partition = 0; partition < 3; partition++) {
            final int p = partition;
            List<ProducerRecord<byte[], byte[]>> expected = sent.stream()
                    .filter(r -> r.partition() == p).collect(Collectors.toList());
            List<ConsumerRecord<byte[], byte[]>> actual = received.stream()
                    .filter(r -> r.partition() == p).collect(Collectors.toList());
            assertEquals(expected.size(), actual.size(), "records in partition " + p);
            for (int i = 0; i < expected.size(); i++) {
                ProducerRecord<byte[], byte[]> e = expected.get(i);
                ConsumerRecord<byte[], byte[]> a = actual.get(i);
                String where = "partition " + p + " position " + i;
                assertArrayEquals(e.key(), a.key(), "key at " + where);
                assertArrayEquals(e.value(), a.value(), "value at " + where);
                assertEquals(e.timestamp().longValue(), a.timestamp(), "timestamp at " + where);
                assertEquals(headerList(e.headers()), headerList(a.headers()), "headers at " + where);
            }
        }
    }

    @Test
    @DisplayName("2. With preserve.partitions/timestamps off, the target producer picks partition and timestamp")
    void preserveOptionsDisabled() throws Exception {
        String source = topic("nopreserve-src"), target = topic("nopreserve-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 1); // would be impossible with preserve.partitions=true

        long oldTimestamp = 1_500_000_000_000L;
        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            sent.add(new ProducerRecord<>(source, i % 3, oldTimestamp, bytes("key-" + i), bytes("value-" + i)));
        }
        produce(SOURCE, sent);

        long startedAt = System.currentTimeMillis();
        Map<String, String> overrides = new HashMap<>();
        overrides.put("preserve.partitions", "false");
        overrides.put("preserve.timestamps", "false");
        startConnector(source, target, 1, overrides);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertEquals(sent.size(), received.size());
        assertEquals(keysOf(sent), keysOfReceived(received));
        for (ConsumerRecord<byte[], byte[]> record : received) {
            assertEquals(0, record.partition());
            assertTrue(record.timestamp() >= startedAt - 60_000,
                    "timestamp should be set by the target producer, got " + record.timestamp());
        }
    }

    @Test
    @DisplayName("3. With tasks.max=3 on 6 partitions every record arrives exactly once")
    void multipleTasksDoNotDuplicate() throws Exception {
        String source = topic("tasks-src"), target = topic("tasks-tgt");
        createTopic(SOURCE, source, 6);
        createTopic(TARGET, target, 6);

        String name = startConnector(source, target, 3, Collections.emptyMap());
        JsonNode status = connect.status(name);
        assertEquals(3, status.path("tasks").size(), "expected 3 running tasks: " + status);

        List<ProducerRecord<byte[], byte[]>> sent = numbered(source, 6, 0, 600);
        produce(SOURCE, sent);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertNoLossOrDuplicates(sent, received);
    }

    @Test
    @DisplayName("4. After restarting the connector mid-stream nothing is lost or duplicated")
    void resumesAfterRestart() throws Exception {
        String source = topic("restart-src"), target = topic("restart-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 3);

        String name = startConnector(source, target, 1, Collections.emptyMap());
        List<ProducerRecord<byte[], byte[]>> batchA = numbered(source, 3, 0, 300);
        produce(SOURCE, batchA);
        consume(TARGET, target, batchA.size());
        Thread.sleep(3000); // let at least one offset flush (offset.flush.interval.ms=1000) happen

        connect.restartConnectorAndTasks(name);
        waitForRunning(name, 1);

        List<ProducerRecord<byte[], byte[]>> batchB = numbered(source, 3, 300, 600);
        produce(SOURCE, batchB);

        List<ProducerRecord<byte[], byte[]>> all = new ArrayList<>(batchA);
        all.addAll(batchB);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, all.size());

        assertNoLossOrDuplicates(all, received);
    }

    @Test
    @DisplayName("5. preserve.partitions with a smaller target topic (and topic.auto.resize=false) fails the task with a clear error")
    void smallerTargetTopicFailsTask() throws Exception {
        String source = topic("small-src"), target = topic("small-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 1);
        produce(SOURCE, numbered(source, 3, 0, 30));

        // Without target.bootstrap.servers the task would stall silently (RUNNING, copying nothing)
        Map<String, String> overrides = new HashMap<>();
        overrides.put("target.bootstrap.servers", "target:19092");
        overrides.put("topic.auto.resize", "false"); // with resizing on, the connector would fix the topic instead
        String name = createConnector(source, target, 1, overrides);

        JsonNode failedTask = waitForFailedTask(name, Duration.ofSeconds(60));
        assertNotNull(failedTask, "task never reached FAILED; status: " + connect.status(name) + "\n" + connectLogs());
        String trace = failedTask.path("trace").asText();
        assertTrue(trace.contains("Target topic '" + target + "' has 1 partition(s)"),
                "error should explain the partition mismatch:\n" + trace);
        assertTrue(trace.contains("at least 3"), trace);
        assertEquals(0, consumeAvailable(TARGET, target).size(), "nothing should be written to the target topic");
    }
}
