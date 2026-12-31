package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static com.octavalo.kafka.connector.AdminTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HeartbeatsTest {

    private static Map<String, String> connectorProps() {
        Map<String, String> props = new HashMap<>();
        props.put("name", "dr");
        props.put("source.bootstrap.servers", "source:9092");
        props.put("topics", "orders");
        props.put("topic.poll.interval.ms", "3600000");
        props.put("heartbeats.enable", "true");
        props.put("heartbeats.interval.ms", "100");
        return props;
    }

    @Test
    @DisplayName("The connector creates the heartbeats topic on the source, replicates it and writes heartbeats")
    void connectorWritesHeartbeats() throws Exception {
        MockAdminClient source = cluster("source-id", 1);
        addTopic(source, "orders", 2);
        MockProducer<byte[], byte[]> producer = new MockProducer<>(true, new ByteArraySerializer(), new ByteArraySerializer());
        CustomSourceConnector connector = new CustomSourceConnector();
        connector.initialize(mock(ConnectorContext.class));
        connector.setAdminFactory(p -> source);
        connector.setHeartbeatProducerFactory(p -> producer);
        try {
            connector.start(connectorProps());
            String topic = "_replicator-heartbeats.dr";
            assertTrue(source.listTopics().names().get().contains(topic));
            assertTrue(connector.currentTopics().contains(topic), "replicated although not selected");
            Map<String, String> task = connector.taskConfigs(1).get(0);
            assertTrue(task.get(CustomSourceConnector.TASK_TOPICS_CONFIG).contains(topic));
            assertEquals(topic, task.get(CustomSourceConnector.TASK_HEARTBEATS_TOPIC_CONFIG));

            long deadline = System.currentTimeMillis() + 5000;
            while (producer.history().size() < 3 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertTrue(producer.history().size() >= 3, "heartbeats every 100 ms");
            ProducerRecord<byte[], byte[]> beat = producer.history().get(0);
            assertEquals(topic, beat.topic());
            assertEquals("dr", new String(beat.key(), StandardCharsets.UTF_8));
            assertEquals(beat.timestamp().toString(), new String(beat.value(), StandardCharsets.UTF_8));
        } finally {
            connector.stop();
        }
        assertTrue(producer.closed());
    }

    @Test
    @DisplayName("A custom heartbeats topic name is used; heartbeats are off by default")
    void configuration() {
        Map<String, String> props = connectorProps();
        props.put("heartbeats.topic", "beats");
        assertEquals("beats", new CustomSourceConnectorConfig(props).getHeartbeatsTopic("dr"));
        props.remove("heartbeats.enable");
        assertFalse(new CustomSourceConnectorConfig(props).getHeartbeatsEnabled());
    }

    @Test
    @DisplayName("last-heartbeat-age-ms appears with the first heartbeat and grows until the next one")
    void heartbeatAgeMetric() {
        MockTime time = new MockTime();
        ReplicatorMetrics metrics = new ReplicatorMetrics("dr", "0", Collections.emptyList(), time);
        try {
            MetricName name = metrics.registry().metricName("last-heartbeat-age-ms", ReplicatorMetrics.TASK_GROUP, metrics.taskTags());
            assertNull(metrics.registry().metric(name), "tasks without the heartbeats partition don't report it");
            metrics.recordHeartbeat(time.milliseconds() - 200);
            KafkaMetric age = metrics.registry().metric(name);
            assertEquals(200L, age.metricValue());
            time.sleep(5000);
            assertEquals(5200L, age.metricValue());
            metrics.recordHeartbeat(time.milliseconds() - 10);
            assertEquals(10L, age.metricValue());
            metrics.recordHeartbeat(time.milliseconds() - 3000);
            assertEquals(10L, age.metricValue(), "an older heartbeat arriving late doesn't count");
        } finally {
            metrics.close();
        }
    }

    @Test
    @DisplayName("The task reports heartbeats it copied")
    void taskRecordsHeartbeats() throws Exception {
        try (TaskTestSupport support = new TaskTestSupport()) {
            Map<String, String> props = TaskTestSupport.baseProps();
            props.remove("target.topic");
            props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, TaskTestSupport.SOURCE_TOPIC + ",_replicator-heartbeats.dr");
            props.put(CustomSourceConnector.TASK_HEARTBEATS_TOPIC_CONFIG, "_replicator-heartbeats.dr");
            CustomSourceTask task = support.startTask(props);
            try {
                long written = System.currentTimeMillis() - 1000;
                when(support.lastConsumer().poll(any(Duration.class))).thenReturn(TaskTestSupport.records(
                        new org.apache.kafka.clients.consumer.ConsumerRecord<>("_replicator-heartbeats.dr", 0, 0, written,
                                TimestampType.CREATE_TIME, -1, -1, "dr".getBytes(), "x".getBytes(), new RecordHeaders(),
                                java.util.Optional.empty())));
                SourceRecord record = task.poll().get(0);
                task.commitRecord(record, new RecordMetadata(new TopicPartition(record.topic(), 0), 0, 0, 0, 0, 0));
                MetricName name = task.metrics().registry().metricName("last-heartbeat-age-ms",
                        ReplicatorMetrics.TASK_GROUP, task.metrics().taskTags());
                long age = (Long) task.metrics().registry().metric(name).metricValue();
                assertTrue(age >= 1000 && age < 10_000, "age " + age);
            } finally {
                task.stop();
            }
        }
    }
}
