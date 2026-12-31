package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.Invocation;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/** Phase 3: a task with fixed partitions (static assignment, used for exactly-once). */
class CustomSourceTaskStaticAssignmentTest {

    private TaskTestSupport support;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = baseProps();
        props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, SOURCE_TOPIC);
        props.put(CustomSourceConnector.TASK_PARTITIONS_CONFIG, SOURCE_TOPIC + ":0," + SOURCE_TOPIC + ":2");
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private static boolean called(Object mock, String method) {
        for (Invocation invocation : mockingDetails(mock).getInvocations()) {
            if (invocation.getMethod().getName().equals(method)) {
                return true;
            }
        }
        return false;
    }

    @Test
    @DisplayName("The task reads exactly its assigned partitions and joins no rebalances")
    void assignsFixedPartitions() {
        support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        assertEquals(partitions(0, 2), assignedPartitions(consumer));
        assertFalse(called(consumer, "subscribe"), "static assignment must not use the consumer group");
    }

    @Test
    @DisplayName("Stored offsets are applied at start")
    void seeksToStoredOffsets() {
        Map<String, Object> key = new HashMap<>();
        key.put("source_topic", SOURCE_TOPIC);
        key.put("source_partition", 2);
        support.offsetStore.put(key, Collections.singletonMap("offset", 42L));

        support.startTask(props);

        verify(support.lastConsumer()).seek(tp(2), 42L);
        verify(support.lastConsumer(), never()).seek(tp(0), 0L);
    }

    @Test
    @DisplayName("Partitions of several topics, including topic names with colons' neighbours like dots, are parsed")
    void parsesSeveralTopics() {
        props.put(CustomSourceConnector.TASK_PARTITIONS_CONFIG, "orders.eu:1, payments-v2:0");
        props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, "orders.eu,payments-v2");
        support.startTask(props);
        assertEquals(new HashSet<>(Arrays.asList(new TopicPartition("orders.eu", 1), new TopicPartition("payments-v2", 0))),
                assignedPartitions(support.lastConsumer()));
    }

    @Test
    @DisplayName("A malformed task.partitions is rejected")
    void malformedPartitionsRejected() {
        props.put(CustomSourceConnector.TASK_PARTITIONS_CONFIG, SOURCE_TOPIC + ":x");
        assertThrows(ConnectException.class, () -> support.startTask(props));
        props.put(CustomSourceConnector.TASK_PARTITIONS_CONFIG, " ");
        assertThrows(ConnectException.class, () -> support.startTask(props));
    }
}
