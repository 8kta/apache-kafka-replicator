package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.invocation.Invocation;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/**
 * Test harness for CustomSourceTask.
 *
 * Every {@code new KafkaConsumer(...)} made on the test thread is replaced by a Mockito mock,
 * and the configuration it was created with is captured. Offsets go through an
 * {@link InMemoryOffsetStore} so restarts behave like they do in Kafka Connect.
 *
 * The helpers that look at startup work with both strategies the task could use:
 * {@code assign()+seek()} during start, or {@code subscribe(topic, listener)} with
 * seeks in {@code onPartitionsAssigned}.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
final class TaskTestSupport implements AutoCloseable {

    static final String SOURCE_TOPIC = "test-source-topic";
    static final String TARGET_TOPIC = "test-target-topic";
    static final String GROUP_ID = "test-group";

    final List<Map<String, Object>> consumerConfigs = new ArrayList<>();
    final InMemoryOffsetStore offsetStore = new InMemoryOffsetStore();

    private final MockedConstruction<KafkaConsumer> construction;
    private final Set<Object> assignmentTriggered = Collections.newSetFromMap(new IdentityHashMap<>());

    TaskTestSupport() {
        construction = Mockito.mockConstruction(KafkaConsumer.class, (mock, context) -> {
            consumerConfigs.add(toMap(context.arguments().isEmpty() ? null : context.arguments().get(0)));
            when(mock.poll(any(Duration.class))).thenReturn(ConsumerRecords.empty());
        });
    }

    static Map<String, String> baseProps() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        props.put("source.topic", SOURCE_TOPIC);
        props.put("target.topic", TARGET_TOPIC);
        props.put("source.group.id", GROUP_ID);
        props.put("poll.timeout.ms", "100");
        props.put("max.poll.records", "10");
        return props;
    }

    CustomSourceTask startTask(Map<String, String> props) {
        return startTask(props, null);
    }

    /** Starts a task whose target-cluster Admin client comes from {@code adminFactory} (if not null). */
    CustomSourceTask startTask(Map<String, String> props,
                               java.util.function.Function<java.util.Properties, org.apache.kafka.clients.admin.Admin> adminFactory) {
        CustomSourceTask task = new CustomSourceTask();
        if (adminFactory != null) {
            task.setTargetAdminFactory(adminFactory);
        }
        SourceTaskContext context = mock(SourceTaskContext.class);
        when(context.offsetStorageReader()).thenReturn(offsetStore);
        task.initialize(context);
        task.start(props);
        return task;
    }

    KafkaConsumer<byte[], byte[]> consumer(int index) {
        return construction.constructed().get(index);
    }

    KafkaConsumer<byte[], byte[]> lastConsumer() {
        List<KafkaConsumer> constructed = construction.constructed();
        return constructed.get(constructed.size() - 1);
    }

    Map<String, Object> lastConsumerConfig() {
        return consumerConfigs.get(consumerConfigs.size() - 1);
    }

    @Override
    public void close() {
        construction.close();
    }

    // ---------------------------------------------------------------- records

    static ConsumerRecord<byte[], byte[]> record(int partition, long offset, String key, String value) {
        return record(SOURCE_TOPIC, partition, offset, key, value);
    }

    static ConsumerRecord<byte[], byte[]> record(String topic, int partition, long offset, String key, String value) {
        return new ConsumerRecord<>(topic, partition, offset, key == null ? null : bytes(key),
                value == null ? null : bytes(value));
    }

    static ConsumerRecord<byte[], byte[]> record(int partition, long offset, long timestamp, TimestampType type,
                                                 String key, String value, RecordHeaders headers) {
        return new ConsumerRecord<>(SOURCE_TOPIC, partition, offset, timestamp, type,
                -1, -1, key == null ? null : bytes(key), value == null ? null : bytes(value),
                headers, Optional.empty());
    }

    @SafeVarargs
    static ConsumerRecords<byte[], byte[]> records(ConsumerRecord<byte[], byte[]>... records) {
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> byPartition = new LinkedHashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            byPartition.computeIfAbsent(new TopicPartition(record.topic(), record.partition()), tp -> new ArrayList<>())
                    .add(record);
        }
        return new ConsumerRecords<>(byPartition);
    }

    /** Records at offsets [from, to) for one partition. */
    static List<ConsumerRecord<byte[], byte[]>> range(int partition, long from, long to) {
        List<ConsumerRecord<byte[], byte[]>> list = new ArrayList<>();
        for (long offset = from; offset < to; offset++) {
            list.add(record(partition, offset, "k" + offset, "v" + offset));
        }
        return list;
    }

    @SafeVarargs
    static ConsumerRecords<byte[], byte[]> records(List<ConsumerRecord<byte[], byte[]>>... ranges) {
        List<ConsumerRecord<byte[], byte[]>> all = new ArrayList<>();
        for (List<ConsumerRecord<byte[], byte[]>> range : ranges) {
            all.addAll(range);
        }
        return records(all.toArray(new ConsumerRecord[0]));
    }

    static Set<TopicPartition> partitions(int... ids) {
        Set<TopicPartition> set = new HashSet<>();
        for (int id : ids) {
            set.add(new TopicPartition(SOURCE_TOPIC, id));
        }
        return set;
    }

    static TopicPartition tp(int id) {
        return new TopicPartition(SOURCE_TOPIC, id);
    }

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    // ------------------------------------------------------- startup analysis

    /**
     * If the task subscribed with a rebalance listener, simulate the group coordinator
     * handing it {@code topicPartitions}. Runs at most once per consumer.
     */
    void triggerAssignment(KafkaConsumer<?, ?> consumer, Collection<TopicPartition> topicPartitions) {
        if (!assignmentTriggered.add(consumer)) {
            return;
        }
        for (Invocation invocation : invocations(consumer, "subscribe")) {
            for (Object argument : invocation.getArguments()) {
                if (argument instanceof ConsumerRebalanceListener) {
                    ((ConsumerRebalanceListener) argument).onPartitionsAssigned(new ArrayList<>(topicPartitions));
                }
            }
        }
    }

    /** Offsets the consumer was told to start from, per partition (after assignment). */
    Map<TopicPartition, Long> startPositions(KafkaConsumer<?, ?> consumer, Collection<TopicPartition> topicPartitions) {
        triggerAssignment(consumer, topicPartitions);
        Map<TopicPartition, Long> seeks = new HashMap<>();
        for (Invocation invocation : invocations(consumer, "seek")) {
            TopicPartition tp = invocation.getArgument(0);
            Object position = invocation.getArgument(1);
            long offset = position instanceof OffsetAndMetadata
                    ? ((OffsetAndMetadata) position).offset()
                    : ((Number) position).longValue();
            seeks.put(tp, offset);
        }
        return seeks;
    }

    /** Partitions the consumer will read: everything if it subscribed to the topic, else what it assigned. */
    static Set<TopicPartition> consumedPartitions(KafkaConsumer<?, ?> consumer, Set<TopicPartition> allPartitions) {
        for (Invocation invocation : invocations(consumer, "subscribe")) {
            Object target = invocation.getArgument(0);
            if (target instanceof Pattern
                    || (target instanceof Collection && ((Collection<?>) target).contains(SOURCE_TOPIC))) {
                return new HashSet<>(allPartitions);
            }
        }
        return assignedPartitions(consumer);
    }

    /** Union of every partition passed to {@code assign()}. */
    static Set<TopicPartition> assignedPartitions(KafkaConsumer<?, ?> consumer) {
        Set<TopicPartition> assigned = new HashSet<>();
        for (Invocation invocation : invocations(consumer, "assign")) {
            assigned.addAll((Collection<TopicPartition>) invocation.getArgument(0));
        }
        return assigned;
    }

    private static List<Invocation> invocations(Object mock, String methodName) {
        List<Invocation> result = new ArrayList<>();
        for (Invocation invocation : mockingDetails(mock).getInvocations()) {
            if (invocation.getMethod().getName().equals(methodName)) {
                result.add(invocation);
            }
        }
        return result;
    }

    private static Map<String, Object> toMap(Object config) {
        Map<String, Object> map = new HashMap<>();
        if (config instanceof Map) {
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) config).entrySet()) {
                map.put(String.valueOf(entry.getKey()), entry.getValue());
            }
        }
        return map;
    }
}
