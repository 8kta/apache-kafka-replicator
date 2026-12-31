package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * Offset tracking and resuming after a restart, plus running several tasks.
 * Records are "committed" to an in-memory offset store that keeps only the last offset
 * for each source partition, which is what Kafka Connect does.
 */
class CustomSourceTaskOffsetTest {

    private static final Set<TopicPartition> ALL = partitions(0, 1);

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

    /** Start a task, replicate {@code records}, commit their offsets, and stop it. */
    private void replicateAndCommit(ConsumerRecords<byte[], byte[]> records) throws InterruptedException {
        CustomSourceTask task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        support.triggerAssignment(consumer, ALL);
        when(consumer.poll(any(Duration.class))).thenReturn(records);
        List<SourceRecord> polled = task.poll();
        support.offsetStore.commit(polled);
        task.stop();
    }

    @Test
    @DisplayName("Each record's offset points to the next record to read")
    void offsetPointsToNextRecord() throws InterruptedException {
        replicateAndCommit(records(range(0, 0, 3)));

        support.startTask(props);
        Map<TopicPartition, Long> positions = support.startPositions(support.lastConsumer(), ALL);
        assertEquals(Long.valueOf(3L), positions.get(tp(0)),
                "after replicating offsets 0..2 the task should resume at 3, not re-send 2 or skip 3");
    }

    @Test
    @DisplayName("[BUG-1] Records from different source partitions get different Connect source partitions")
    void eachKafkaPartitionHasItsOwnSourcePartition() throws InterruptedException {
        CustomSourceTask task = support.startTask(props);
        when(support.lastConsumer().poll(any(Duration.class)))
                .thenReturn(records(record(0, 0, "a", "a"), record(1, 0, "b", "b")));

        List<SourceRecord> polled = task.poll();

        assertNotEquals(polled.get(0).sourcePartition(), polled.get(1).sourcePartition(),
                "Connect keeps one offset per sourcePartition; sharing it means the partitions overwrite each other");
    }

    @Test
    @DisplayName("[BUG-1] After a restart the task resumes every partition from its own offset")
    void resumesAllPartitionsAfterRestart() throws InterruptedException {
        replicateAndCommit(records(range(0, 0, 3), range(1, 0, 5)));

        support.startTask(props);
        Map<TopicPartition, Long> positions = support.startPositions(support.lastConsumer(), ALL);

        Map<TopicPartition, Long> expected = new HashMap<>();
        expected.put(tp(0), 3L);
        expected.put(tp(1), 5L);
        assertEquals(expected, positions);
    }

    @Test
    @DisplayName("[BUG-1] After a restart, partitions with no stored offset are still read")
    void partitionsWithoutStoredOffsetAreStillConsumed() throws InterruptedException {
        // Only partition 0 has had traffic, so only partition 0 has a stored offset
        replicateAndCommit(records(range(0, 0, 3)));

        support.startTask(props);
        Set<TopicPartition> consumed = consumedPartitions(support.lastConsumer(), ALL);

        assertTrue(consumed.contains(tp(1)),
                "partition 1 has no stored offset yet, but it must still be consumed; it was " + consumed);
    }

    @Test
    @DisplayName("[BUG-2] All tasks of the connector share the configured consumer group")
    void tasksShareConsumerGroup() {
        Map<String, String> task0 = new HashMap<>(props);
        task0.put("task.id", "0");
        Map<String, String> task1 = new HashMap<>(props);
        task1.put("task.id", "1");

        support.startTask(task0);
        support.startTask(task1);

        Object group0 = support.consumerConfigs.get(0).get(ConsumerConfig.GROUP_ID_CONFIG);
        Object group1 = support.consumerConfigs.get(1).get(ConsumerConfig.GROUP_ID_CONFIG);
        assertEquals(GROUP_ID, group0, "the task should use source.group.id as configured");
        assertEquals(group0, group1,
                "tasks in different consumer groups each read the whole topic, so every message is copied once per task");
    }

    @Test
    @DisplayName("[BUG-2] Tasks resuming from stored offsets don't both claim the same partitions")
    void resumingTasksDoNotClaimSamePartitions() throws InterruptedException {
        replicateAndCommit(records(range(0, 0, 3), range(1, 0, 5)));

        Map<String, String> task0 = new HashMap<>(props);
        task0.put("task.id", "0");
        Map<String, String> task1 = new HashMap<>(props);
        task1.put("task.id", "1");
        support.startTask(task0);
        KafkaConsumer<byte[], byte[]> consumer0 = support.lastConsumer();
        support.startTask(task1);
        KafkaConsumer<byte[], byte[]> consumer1 = support.lastConsumer();

        Set<TopicPartition> overlap = new HashSet<>(assignedPartitions(consumer0));
        overlap.retainAll(assignedPartitions(consumer1));
        assertTrue(overlap.isEmpty(), "both tasks manually assigned " + overlap + ", so those records are copied twice");
    }

    @Test
    @DisplayName("Upgrade: offsets stored by the previous version ({source_topic} -> partition_N) are still honoured")
    void resumesFromLegacyOffsetFormat() {
        Map<String, Object> legacyOffsets = new HashMap<>();
        legacyOffsets.put("partition_0", 7L);
        legacyOffsets.put("partition_1", 9L);
        support.offsetStore.put(java.util.Collections.singletonMap("source_topic", SOURCE_TOPIC), legacyOffsets);

        support.startTask(props);
        Map<TopicPartition, Long> positions = support.startPositions(support.lastConsumer(), ALL);

        Map<TopicPartition, Long> expected = new HashMap<>();
        expected.put(tp(0), 7L);
        expected.put(tp(1), 9L);
        assertEquals(expected, positions, "upgrading must not re-copy the topic from the beginning");
    }

    @Test
    @DisplayName("Upgrade: new-format offsets take precedence over legacy ones")
    void newOffsetFormatWinsOverLegacy() throws InterruptedException {
        support.offsetStore.put(java.util.Collections.singletonMap("source_topic", SOURCE_TOPIC),
                java.util.Collections.singletonMap("partition_0", 2L));
        replicateAndCommit(records(range(0, 0, 6)));

        support.startTask(props);
        assertEquals(Long.valueOf(6L), support.startPositions(support.lastConsumer(), ALL).get(tp(0)));
    }
}
