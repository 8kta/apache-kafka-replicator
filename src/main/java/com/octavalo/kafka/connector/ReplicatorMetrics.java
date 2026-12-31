package com.octavalo.kafka.connector;

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.Gauge;
import org.apache.kafka.common.metrics.JmxReporter;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.MetricsReporter;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Avg;
import org.apache.kafka.common.metrics.stats.Max;
import org.apache.kafka.common.metrics.stats.Meter;
import org.apache.kafka.common.utils.Time;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Replication metrics of one task, published over JMX in the {@code kafka.connect.replicator} domain:
 * <ul>
 *   <li>{@code type=replicator-task-metrics,connector=C,task=N}</li>
 *   <li>{@code type=replicator-partition-metrics,connector=C,task=N,topic=T,partition=P} (source topic and partition)</li>
 * </ul>
 * Both have {@code records-replicated-rate/-total}, {@code bytes-replicated-rate/-total} and
 * {@code replication-latency-ms-avg/-max} (time from the source record's timestamp until the target cluster
 * acknowledged the copy). Partitions also have {@code records-lag} (records in the source partition not yet
 * fetched), and the task has {@code assigned-partitions}.
 *
 * Records are counted in {@link #recordReplicated}, which Connect calls from the producer's thread; Kafka's
 * sensors are thread-safe.
 */
final class ReplicatorMetrics implements AutoCloseable {

    static final String JMX_DOMAIN = "kafka.connect.replicator";
    static final String TASK_GROUP = "replicator-task-metrics";
    static final String PARTITION_GROUP = "replicator-partition-metrics";

    private final Metrics metrics;
    private final Map<String, String> taskTags;
    private final Sensor taskRecords;
    private final Sensor taskBytes;
    private final Sensor taskLatency;
    private final Map<TopicPartition, PartitionSensors> partitions = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> lag = new ConcurrentHashMap<>();
    private volatile int assignedPartitions;
    private volatile long lastHeartbeat = -1;

    ReplicatorMetrics(String connector, String task) {
        this(connector, task, Collections.singletonList(new JmxReporter()), Time.SYSTEM);
    }

    ReplicatorMetrics(String connector, String task, List<MetricsReporter> reporters, Time time) {
        this.metrics = new Metrics(new MetricConfig(), reporters, time, new KafkaMetricsContext(JMX_DOMAIN));
        taskTags = new LinkedHashMap<>();
        taskTags.put("connector", connector);
        taskTags.put("task", task);

        taskRecords = metrics.sensor("records-replicated");
        taskRecords.add(new Meter(name("records-replicated-rate", TASK_GROUP, "Records copied per second", taskTags),
                name("records-replicated-total", TASK_GROUP, "Records copied", taskTags)));
        taskBytes = metrics.sensor("bytes-replicated");
        taskBytes.add(new Meter(name("bytes-replicated-rate", TASK_GROUP, "Key and value bytes copied per second", taskTags),
                name("bytes-replicated-total", TASK_GROUP, "Key and value bytes copied", taskTags)));
        taskLatency = metrics.sensor("replication-latency");
        addLatency(taskLatency, TASK_GROUP, taskTags);
        metrics.addMetric(name("assigned-partitions", TASK_GROUP, "Source partitions this task reads", taskTags),
                (Gauge<Integer>) (config, now) -> assignedPartitions);
    }

    /** Called when the target cluster acknowledged a copied record. {@code sourceTimestamp} < 0 means unknown. */
    void recordReplicated(TopicPartition source, long bytes, long sourceTimestamp, long nowMs) {
        PartitionSensors sensors = partitions.computeIfAbsent(source, this::partitionSensors);
        taskRecords.record(1, nowMs);
        sensors.records.record(1, nowMs);
        taskBytes.record(bytes, nowMs);
        sensors.bytes.record(bytes, nowMs);
        if (sourceTimestamp >= 0) {
            long latency = Math.max(0, nowMs - sourceTimestamp);
            taskLatency.record(latency, nowMs);
            sensors.latency.record(latency, nowMs);
        }
    }

    /**
     * A heartbeat written at {@code heartbeatTimestamp} reached the target. The first one registers the
     * {@code last-heartbeat-age-ms} gauge, so only the task that replicates the heartbeats reports it.
     */
    void recordHeartbeat(long heartbeatTimestamp) {
        if (heartbeatTimestamp < 0 || heartbeatTimestamp <= lastHeartbeat) {
            return;
        }
        boolean first = lastHeartbeat < 0;
        lastHeartbeat = heartbeatTimestamp;
        if (first) {
            metrics.addMetric(name("last-heartbeat-age-ms", TASK_GROUP,
                    "Time since the newest heartbeat that reached the target was written on the source", taskTags),
                    (Gauge<Long>) (config, now) -> Math.max(0, now - lastHeartbeat));
        }
    }

    /** Lag of a partition, as last seen by the consumer. */
    void updateLag(TopicPartition source, long recordsLag) {
        partitions.computeIfAbsent(source, this::partitionSensors);
        lag.put(source, recordsLag);
    }

    void setAssignedPartitions(int count) {
        assignedPartitions = count;
    }

    /** Drops the metrics of partitions this task no longer reads. */
    void removePartitions(Collection<TopicPartition> removed) {
        for (TopicPartition tp : removed) {
            PartitionSensors sensors = partitions.remove(tp);
            lag.remove(tp);
            if (sensors != null) {
                metrics.removeSensor(sensors.records.name());
                metrics.removeSensor(sensors.bytes.name());
                metrics.removeSensor(sensors.latency.name());
                metrics.removeMetric(sensors.lagName);
            }
        }
    }

    /** Keeps only the metrics of {@code current}. */
    void retainPartitions(Collection<TopicPartition> current) {
        Set<TopicPartition> removed = new HashSet<>(partitions.keySet());
        removed.removeAll(current);
        removePartitions(removed);
    }

    Metrics registry() {
        return metrics;
    }

    Map<String, String> taskTags() {
        return taskTags;
    }

    static Map<String, String> partitionTags(Map<String, String> taskTags, TopicPartition tp) {
        Map<String, String> tags = new LinkedHashMap<>(taskTags);
        tags.put("topic", tp.topic());
        tags.put("partition", String.valueOf(tp.partition()));
        return tags;
    }

    @Override
    public void close() {
        metrics.close();
    }

    private PartitionSensors partitionSensors(TopicPartition tp) {
        Map<String, String> tags = partitionTags(taskTags, tp);
        String prefix = tp.topic() + "-" + tp.partition() + ":";
        Sensor records = metrics.sensor(prefix + "records-replicated");
        records.add(new Meter(name("records-replicated-rate", PARTITION_GROUP, "Records copied per second", tags),
                name("records-replicated-total", PARTITION_GROUP, "Records copied", tags)));
        Sensor bytes = metrics.sensor(prefix + "bytes-replicated");
        bytes.add(new Meter(name("bytes-replicated-rate", PARTITION_GROUP, "Key and value bytes copied per second", tags),
                name("bytes-replicated-total", PARTITION_GROUP, "Key and value bytes copied", tags)));
        Sensor latency = metrics.sensor(prefix + "replication-latency");
        addLatency(latency, PARTITION_GROUP, tags);
        MetricName lagName = name("records-lag", PARTITION_GROUP,
                "Records in the source partition that this task has not fetched yet", tags);
        metrics.addMetric(lagName, (Gauge<Long>) (config, now) -> lag.getOrDefault(tp, 0L));
        return new PartitionSensors(records, bytes, latency, lagName);
    }

    private void addLatency(Sensor sensor, String group, Map<String, String> tags) {
        sensor.add(name("replication-latency-ms-avg", group,
                "Average time from the source record's timestamp until the copy was acknowledged", tags), new Avg());
        sensor.add(name("replication-latency-ms-max", group,
                "Maximum time from the source record's timestamp until the copy was acknowledged", tags), new Max());
    }

    private MetricName name(String name, String group, String description, Map<String, String> tags) {
        return metrics.metricName(name, group, description, tags);
    }

    private static final class PartitionSensors {
        final Sensor records;
        final Sensor bytes;
        final Sensor latency;
        final MetricName lagName;

        PartitionSensors(Sensor records, Sensor bytes, Sensor latency, MetricName lagName) {
            this.records = records;
            this.bytes = bytes;
            this.latency = latency;
            this.lagName = lagName;
        }
    }
}
