package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.*;

/** BUG-7: with preserve.partitions=true a too-small target topic must fail the task, not stall it. */
class CustomSourceTaskTargetValidationTest {

    private TaskTestSupport support;
    private Map<String, String> props;
    private Admin admin;
    private final AtomicInteger adminsCreated = new AtomicInteger();
    private final AtomicReference<Properties> adminProps = new AtomicReference<>();

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = baseProps();
        props.put("target.bootstrap.servers", "target:9092");
        admin = mock(Admin.class);
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private CustomSourceTask start() {
        return support.startTask(props, p -> {
            adminsCreated.incrementAndGet();
            adminProps.set(p);
            return admin;
        });
    }

    /** Each describeTopics call answers with the next partition count in {@code counts}. */
    private void targetHasPartitions(int... counts) {
        List<DescribeTopicsResult> results = new ArrayList<>();
        for (int count : counts) {
            List<TopicPartitionInfo> partitions = new ArrayList<>();
            Node node = new Node(1, "target", 9092);
            for (int i = 0; i < count; i++) {
                partitions.add(new TopicPartitionInfo(i, node, List.of(node), List.of(node)));
            }
            DescribeTopicsResult result = mock(DescribeTopicsResult.class);
            when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(
                    Collections.singletonMap(TARGET_TOPIC, new TopicDescription(TARGET_TOPIC, false, partitions))));
            results.add(result);
        }
        DescribeTopicsResult first = results.get(0);
        DescribeTopicsResult[] rest = results.subList(1, results.size()).toArray(new DescribeTopicsResult[0]);
        when(admin.describeTopics(anyCollection())).thenReturn(first, rest);
    }

    private void targetTopicMissing() {
        KafkaFutureImpl<Map<String, TopicDescription>> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new UnknownTopicOrPartitionException("This server does not host this topic-partition."));
        DescribeTopicsResult result = mock(DescribeTopicsResult.class);
        when(result.allTopicNames()).thenReturn(failed);
        when(admin.describeTopics(anyCollection())).thenReturn(result);
    }

    private List<SourceRecord> assignAndPoll(CustomSourceTask task, int... partitions) throws InterruptedException {
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(partitions[0], 0, "k", "v")));
        support.triggerAssignment(consumer, partitions(partitions));
        return task.poll();
    }

    @Test
    @DisplayName("Without target.bootstrap.servers nothing is checked (previous behaviour)")
    void noCheckWithoutTargetBootstrapServers() throws InterruptedException {
        props.remove("target.bootstrap.servers");
        CustomSourceTask task = start();
        assertNotNull(assignAndPoll(task, 0, 1, 2));
        assertEquals(0, adminsCreated.get());
    }

    @Test
    @DisplayName("With preserve.partitions=false nothing is checked")
    void noCheckWhenPartitionsAreNotPreserved() throws InterruptedException {
        props.put("preserve.partitions", "false");
        CustomSourceTask task = start();
        assertNotNull(assignAndPoll(task, 0, 1, 2));
        assertEquals(0, adminsCreated.get());
    }

    @Test
    @DisplayName("A target topic with enough partitions lets replication continue")
    void enoughPartitionsPasses() throws InterruptedException {
        targetHasPartitions(3);
        CustomSourceTask task = start();
        List<SourceRecord> polled = assignAndPoll(task, 0, 1, 2);
        assertEquals(1, polled.size());
    }

    @Test
    @DisplayName("[BUG-7] A target topic with too few partitions fails the task with a clear error")
    void tooFewPartitionsFailsTask() {
        targetHasPartitions(1);
        CustomSourceTask task = start();

        ConnectException e = assertThrows(ConnectException.class, () -> assignAndPoll(task, 0, 1, 2));
        assertFalse(e instanceof RetriableException, "retrying can't fix the topic layout");
        assertTrue(e.getMessage().contains(TARGET_TOPIC), e.getMessage());
        assertTrue(e.getMessage().contains("has 1 partition(s)"), e.getMessage());
        assertTrue(e.getMessage().contains("at least 3"), e.getMessage());
        verify(support.lastConsumer()).pause(anyCollection());
    }

    @Test
    @DisplayName("[BUG-7] After rejecting an assignment, later polls keep failing and return no records")
    void failureIsSticky() {
        targetHasPartitions(1);
        CustomSourceTask task = start();
        assertThrows(ConnectException.class, () -> assignAndPoll(task, 0, 1, 2));
        assertThrows(ConnectException.class, task::poll);
    }

    @Test
    @DisplayName("[BUG-7] A missing target topic fails the task and says so")
    void missingTargetTopicFailsTask() {
        targetTopicMissing();
        CustomSourceTask task = start();
        ConnectException e = assertThrows(ConnectException.class, () -> assignAndPoll(task, 0));
        assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
    }

    @Test
    @DisplayName("The partition count is refreshed before failing, so an expanded target topic is accepted")
    void expandedTargetTopicIsAccepted() throws InterruptedException {
        targetHasPartitions(2, 3);
        CustomSourceTask task = start();
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();

        support.triggerAssignment(consumer, partitions(0, 1));  // fits in 2 partitions, cached
        // A later rebalance hands over partition 2: the cache says 2, the refresh says 3
        invokeListenerAgain(consumer, partitions(2));
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(2, 0, "k", "v")));

        assertEquals(1, task.poll().size());
        verify(admin, times(2)).describeTopics(anyCollection());
    }

    @Test
    @DisplayName("target.admin.* properties configure the target client, with the prefix removed")
    void targetAdminPropertiesArePassedThrough() {
        props.put("target.admin.security.protocol", "SASL_SSL");
        props.put("target.admin.sasl.mechanism", "PLAIN");
        targetHasPartitions(3);
        start();

        Properties p = adminProps.get();
        assertEquals("target:9092", p.get("bootstrap.servers"));
        assertEquals("SASL_SSL", p.get("security.protocol"));
        assertEquals("PLAIN", p.get("sasl.mechanism"));
        assertNull(p.get("source.topic"), "only target.admin.* settings should be passed");
    }

    @Test
    @DisplayName("stop() closes the target admin client")
    void stopClosesAdmin() {
        targetHasPartitions(3);
        CustomSourceTask task = start();
        task.stop();
        verify(admin).close(any(Duration.class));
    }

    private static void invokeListenerAgain(KafkaConsumer<byte[], byte[]> consumer,
                                            java.util.Set<org.apache.kafka.common.TopicPartition> partitions) {
        for (org.mockito.invocation.Invocation invocation : mockingDetails(consumer).getInvocations()) {
            if (invocation.getMethod().getName().equals("subscribe")) {
                for (Object argument : invocation.getArguments()) {
                    if (argument instanceof org.apache.kafka.clients.consumer.ConsumerRebalanceListener) {
                        ((org.apache.kafka.clients.consumer.ConsumerRebalanceListener) argument)
                                .onPartitionsAssigned(new ArrayList<>(partitions));
                    }
                }
            }
        }
    }
}
