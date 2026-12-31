package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

class CustomSourceTaskMetricsTest {

    private TaskTestSupport support;
    private CustomSourceTask task;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
    }

    @AfterEach
    void tearDown() {
        if (task != null) {
            task.stop();
        }
        support.close();
    }

    private static Object metric(ReplicatorMetrics metrics, String group, Map<String, String> tags, String name) {
        MetricName metricName = metrics.registry().metricName(name, group, tags);
        KafkaMetric metric = metrics.registry().metric(metricName);
        return metric == null ? null : metric.metricValue();
    }

    private static RecordMetadata ack(SourceRecord record) {
        return new RecordMetadata(new TopicPartition(record.topic(), record.kafkaPartition()), 0, 0, 0, 0, 0);
    }

    @Test
    @DisplayName("Acknowledged records update the metrics, tagged with the connector name and task id")
    void acknowledgedRecordsAreCounted() throws Exception {
        Map<String, String> props = baseProps();
        props.put("name", "orders-replicator");
        props.put("task.id", "2");
        long now = System.currentTimeMillis();
        task = support.startTask(props);
        task.setClock(() -> now);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.poll(any(Duration.class))).thenReturn(records(
                record(0, 0, now - 1000, TimestampType.CREATE_TIME, "key", "value", new RecordHeaders()),
                record(1, 0, now - 3000, TimestampType.CREATE_TIME, "k", null, new RecordHeaders())));

        List<SourceRecord> polled = task.poll();
        assertEquals(2, polled.size());
        for (SourceRecord record : polled) {
            task.commitRecord(record, ack(record));
        }

        ReplicatorMetrics metrics = task.metrics();
        Map<String, String> tags = metrics.taskTags();
        assertEquals("orders-replicator", tags.get("connector"));
        assertEquals("2", tags.get("task"));
        assertEquals(2.0, metric(metrics, ReplicatorMetrics.TASK_GROUP, tags, "records-replicated-total"));
        assertEquals(9.0, metric(metrics, ReplicatorMetrics.TASK_GROUP, tags, "bytes-replicated-total"));
        assertEquals(2000.0, metric(metrics, ReplicatorMetrics.TASK_GROUP, tags, "replication-latency-ms-avg"));
        assertEquals(3000.0, metric(metrics, ReplicatorMetrics.TASK_GROUP, tags, "replication-latency-ms-max"));
        assertEquals(1.0, metric(metrics, ReplicatorMetrics.PARTITION_GROUP,
                ReplicatorMetrics.partitionTags(tags, tp(1)), "records-replicated-total"));
    }

    @Test
    @DisplayName("Latency is measured from the source timestamp even when preserve.timestamps=false")
    void latencyWithoutPreservedTimestamps() throws Exception {
        Map<String, String> props = baseProps();
        props.put("preserve.timestamps", "false");
        long now = System.currentTimeMillis();
        task = support.startTask(props);
        task.setClock(() -> now);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record(0, 0, now - 500, TimestampType.CREATE_TIME, "k", "v", new RecordHeaders())));

        SourceRecord record = task.poll().get(0);
        assertNull(record.timestamp());
        task.commitRecord(record, ack(record));
        assertEquals(500.0, metric(task.metrics(), ReplicatorMetrics.TASK_GROUP, task.metrics().taskTags(),
                "replication-latency-ms-avg"));
    }

    @Test
    @DisplayName("Records dropped by a transformation (no metadata) are not counted")
    void droppedRecordsNotCounted() throws Exception {
        task = support.startTask(baseProps());
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(record(0, 0, "k", "v")));
        task.commitRecord(task.poll().get(0), null);
        assertEquals(0.0, metric(task.metrics(), ReplicatorMetrics.TASK_GROUP, task.metrics().taskTags(),
                "records-replicated-total"));
    }

    @Test
    @DisplayName("Each poll publishes the consumer's lag per assigned partition")
    void lagFromConsumer() throws Exception {
        task = support.startTask(baseProps());
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.assignment()).thenReturn(new HashSet<>(partitions(0, 1)));
        when(consumer.currentLag(tp(0))).thenReturn(OptionalLong.of(25));
        when(consumer.currentLag(tp(1))).thenReturn(OptionalLong.empty());

        task.poll();

        ReplicatorMetrics metrics = task.metrics();
        assertEquals(2, metric(metrics, ReplicatorMetrics.TASK_GROUP, metrics.taskTags(), "assigned-partitions"));
        assertEquals(25L, metric(metrics, ReplicatorMetrics.PARTITION_GROUP,
                ReplicatorMetrics.partitionTags(metrics.taskTags(), tp(0)), "records-lag"));
        assertNull(metric(metrics, ReplicatorMetrics.PARTITION_GROUP,
                ReplicatorMetrics.partitionTags(metrics.taskTags(), tp(1)), "records-lag"),
                "no lag metric until the consumer knows it");
    }

    @Test
    @DisplayName("Metrics are closed when the task stops")
    void closedOnStop() {
        task = support.startTask(baseProps());
        assertNotNull(task.metrics());
        task.stop();
        assertNull(task.metrics());
        task = null;
    }

    @Test
    @DisplayName("Revoked partitions lose their metrics")
    void revokedPartitionsRemoved() throws Exception {
        Map<String, String> props = baseProps();
        props.remove("target.topic");
        props.put("topics", SOURCE_TOPIC);
        props.remove("source.topic");
        task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(0, 0, "k", "v")));
        SourceRecord record = task.poll().get(0);
        task.commitRecord(record, ack(record));
        Map<String, String> p0 = ReplicatorMetrics.partitionTags(task.metrics().taskTags(), tp(0));
        assertEquals(1.0, metric(task.metrics(), ReplicatorMetrics.PARTITION_GROUP, p0, "records-replicated-total"));

        org.mockito.Mockito.mockingDetails(consumer).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals("subscribe"))
                .flatMap(i -> java.util.Arrays.stream(i.getArguments()))
                .filter(a -> a instanceof org.apache.kafka.clients.consumer.ConsumerRebalanceListener)
                .forEach(l -> ((org.apache.kafka.clients.consumer.ConsumerRebalanceListener) l)
                        .onPartitionsRevoked(Collections.singleton(tp(0))));
        assertNull(metric(task.metrics(), ReplicatorMetrics.PARTITION_GROUP, p0, "records-replicated-total"));
    }
}
