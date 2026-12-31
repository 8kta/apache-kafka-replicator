package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.*;

/** A target cluster that can't be reached while partitions are assigned pauses them instead of failing the task. */
class CustomSourceTaskTargetOutageTest {

    @Test
    @DisplayName("Unreachable target at assignment: partitions pause, and resume once the target answers")
    void unreachableTargetPausesPartitions() throws Exception {
        MockAdminClient target = AdminTestSupport.cluster("target-id", 1);
        AdminTestSupport.addTopic(target, TARGET_TOPIC, 4);
        target.timeoutNextRequest(1);
        AtomicLong now = new AtomicLong(System.currentTimeMillis());
        try (TaskTestSupport support = new TaskTestSupport()) {
            Map<String, String> props = baseProps();
            props.put("target.bootstrap.servers", "target:9092");
            props.put(CustomSourceConnector.TASK_TOPICS_CONFIG, SOURCE_TOPIC);
            props.put(CustomSourceConnector.TASK_PARTITIONS_CONFIG, SOURCE_TOPIC + ":0," + SOURCE_TOPIC + ":1");
            CustomSourceTask task = support.startTask(props, p -> target);   // must not throw
            task.setClock(now::get);
            KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
            @SuppressWarnings("unchecked")
            org.mockito.ArgumentCaptor<Collection<TopicPartition>> paused = org.mockito.ArgumentCaptor.forClass(Collection.class);
            verify(consumer).pause(paused.capture());
            assertEquals(partitions(0, 1), new HashSet<>(paused.getValue()));

            now.addAndGet(2 * CustomSourceTask.PENDING_CHECK_INTERVAL_MS);
            task.poll();
            verify(consumer).resume(anyCollection());
            task.stop();
        }
    }
}
