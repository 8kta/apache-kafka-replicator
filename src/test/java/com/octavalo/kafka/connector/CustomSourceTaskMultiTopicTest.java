package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.Invocation;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/** A task replicating several topics, as assigned by the connector through task.topics. */
class CustomSourceTaskMultiTopicTest {

    private TaskTestSupport support;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("topics.regex", "orders-.*");
        props.put("topic.rename.format", "dc1.${topic}");
        props.put("source.group.id", GROUP_ID);
        props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, "orders-eu,orders-us");
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private static TopicPartition tp(String topic, int partition) {
        return new TopicPartition(topic, partition);
    }

    @Test
    @DisplayName("The task subscribes to the topics the connector assigned")
    void subscribesToAssignedTopics() {
        support.startTask(props);
        Set<String> subscribed = new HashSet<>();
        for (Invocation invocation : mockingDetails(support.lastConsumer()).getInvocations()) {
            if (invocation.getMethod().getName().equals("subscribe")) {
                subscribed.addAll((Collection<String>) invocation.getArgument(0));
            }
        }
        assertEquals(new HashSet<>(Arrays.asList("orders-eu", "orders-us")), subscribed);
    }

    @Test
    @DisplayName("Each record goes to its own renamed target topic")
    void recordsGoToRenamedTopics() throws InterruptedException {
        CustomSourceTask task = support.startTask(props);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record("orders-eu", 0, 0, "a", "1"),
                record("orders-us", 0, 0, "b", "2")));

        List<SourceRecord> polled = task.poll();

        assertEquals("dc1.orders-eu", polled.get(0).topic());
        assertEquals("dc1.orders-us", polled.get(1).topic());
    }

    @Test
    @DisplayName("Offsets are tracked per topic and partition, and every topic resumes after a restart")
    void offsetsPerTopic() throws InterruptedException {
        CustomSourceTask task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.poll(any(Duration.class))).thenReturn(records(
                record("orders-eu", 0, 0, "a", "1"), record("orders-eu", 0, 1, "a", "1"),
                record("orders-us", 0, 0, "b", "2")));
        support.offsetStore.commit(task.poll());
        task.stop();

        support.startTask(props);
        Set<TopicPartition> all = new HashSet<>(Arrays.asList(tp("orders-eu", 0), tp("orders-us", 0)));
        Map<TopicPartition, Long> positions = support.startPositions(support.lastConsumer(), all);

        Map<TopicPartition, Long> expected = new HashMap<>();
        expected.put(tp("orders-eu", 0), 2L);
        expected.put(tp("orders-us", 0), 1L);
        assertEquals(expected, positions);
    }

    @Test
    @DisplayName("Legacy offsets are read per topic")
    void legacyOffsetsPerTopic() {
        support.offsetStore.put(java.util.Collections.singletonMap("source_topic", "orders-eu"),
                java.util.Collections.singletonMap("partition_0", 7L));

        support.startTask(props);
        Map<TopicPartition, Long> positions = support.startPositions(support.lastConsumer(),
                new HashSet<>(Arrays.asList(tp("orders-eu", 0), tp("orders-us", 0))));

        assertEquals(java.util.Collections.singletonMap(tp("orders-eu", 0), 7L), positions);
    }

    @Test
    @DisplayName("An empty task.topics is rejected")
    void emptyTaskTopicsRejected() {
        props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, " , ");
        assertThrows(ConnectException.class, () -> support.startTask(props));
    }
}
