package com.octavalo.kafka.connector;

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.MockTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ReplicatorMetricsTest {

    private static final TopicPartition P0 = new TopicPartition("orders", 0);
    private static final TopicPartition P1 = new TopicPartition("orders", 1);

    private final MockTime time = new MockTime();
    private ReplicatorMetrics metrics;

    @BeforeEach
    void setUp() {
        metrics = new ReplicatorMetrics("my-connector", "0", Collections.emptyList(), time);
    }

    @AfterEach
    void tearDown() {
        metrics.close();
    }

    private Object task(String name) {
        MetricName metricName = metrics.registry().metricName(name, ReplicatorMetrics.TASK_GROUP, metrics.taskTags());
        return metrics.registry().metric(metricName) == null ? null : metrics.registry().metric(metricName).metricValue();
    }

    private Object partition(TopicPartition tp, String name) {
        Map<String, String> tags = ReplicatorMetrics.partitionTags(metrics.taskTags(), tp);
        MetricName metricName = metrics.registry().metricName(name, ReplicatorMetrics.PARTITION_GROUP, tags);
        return metrics.registry().metric(metricName) == null ? null : metrics.registry().metric(metricName).metricValue();
    }

    @Test
    @DisplayName("Records, bytes and latency are counted per task and per source partition")
    void countsPerTaskAndPartition() {
        long now = time.milliseconds();
        metrics.recordReplicated(P0, 100, now - 50, now);
        metrics.recordReplicated(P0, 100, now - 150, now);
        metrics.recordReplicated(P1, 10, now - 10, now);

        assertEquals(3.0, task("records-replicated-total"));
        assertEquals(210.0, task("bytes-replicated-total"));
        assertEquals(70.0, task("replication-latency-ms-avg"));
        assertEquals(150.0, task("replication-latency-ms-max"));

        assertEquals(2.0, partition(P0, "records-replicated-total"));
        assertEquals(200.0, partition(P0, "bytes-replicated-total"));
        assertEquals(100.0, partition(P0, "replication-latency-ms-avg"));
        assertEquals(1.0, partition(P1, "records-replicated-total"));
        assertEquals(10.0, partition(P1, "replication-latency-ms-max"));
    }

    @Test
    @DisplayName("Records without a source timestamp are counted but don't affect latency")
    void unknownTimestampSkipsLatency() {
        long now = time.milliseconds();
        metrics.recordReplicated(P0, 5, -1, now);
        assertEquals(1.0, task("records-replicated-total"));
        assertTrue(Double.isNaN((Double) task("replication-latency-ms-avg")));
    }

    @Test
    @DisplayName("Lag and the assigned partition count are reported, and removed partitions disappear")
    void lagAndRemoval() {
        metrics.setAssignedPartitions(2);
        metrics.updateLag(P0, 42);
        metrics.updateLag(P1, 0);
        assertEquals(2, task("assigned-partitions"));
        assertEquals(42L, partition(P0, "records-lag"));
        assertEquals(0L, partition(P1, "records-lag"));

        metrics.removePartitions(Collections.singleton(P0));
        assertNull(partition(P0, "records-lag"));
        assertNull(partition(P0, "records-replicated-total"));
        assertEquals(0L, partition(P1, "records-lag"));

        metrics.retainPartitions(Collections.emptySet());
        assertNull(partition(P1, "records-lag"));
    }

    @Test
    @DisplayName("Metrics are published over JMX in the kafka.connect.replicator domain and unregistered on close")
    void publishedOverJmx() throws Exception {
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        ReplicatorMetrics jmx = new ReplicatorMetrics("jmx-connector", "3");
        ObjectName taskBean = new ObjectName("kafka.connect.replicator:type=replicator-task-metrics,connector=jmx-connector,task=3");
        ObjectName partitionBean = new ObjectName(
                "kafka.connect.replicator:type=replicator-partition-metrics,connector=jmx-connector,task=3,topic=orders,partition=1");
        try {
            jmx.recordReplicated(P1, 7, time.milliseconds() - 5, time.milliseconds());
            assertEquals(1.0, server.getAttribute(taskBean, "records-replicated-total"));
            assertEquals(7.0, server.getAttribute(partitionBean, "bytes-replicated-total"));
            assertNotNull(server.getAttribute(partitionBean, "records-lag"));
        } finally {
            jmx.close();
        }
        assertFalse(server.isRegistered(taskBean));
        assertFalse(server.isRegistered(partitionBean));
    }
}
