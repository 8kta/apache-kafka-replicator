package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.*;

/** Phase 4 in the task: provenance headers, offset syncs, committing progress and offset.start. */
class CustomSourceTaskFailoverTest {

    private static final String HEADER = CustomSourceConnectorConfig.PROVENANCE_HEADER;

    private TaskTestSupport support;
    private CustomSourceTask task;
    private MockAdminClient target;
    private final AtomicLong now = new AtomicLong(System.currentTimeMillis());

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        target = AdminTestSupport.cluster("target-id", 1);
        AdminTestSupport.addTopic(target, TARGET_TOPIC, 4);
    }

    @AfterEach
    void tearDown() {
        if (task != null) {
            task.stop();
        }
        support.close();
    }

    private Map<String, String> withTarget() {
        Map<String, String> props = baseProps();
        props.put("target.bootstrap.servers", "target:9092");
        props.put(CustomSourceConnector.TASK_SOURCE_CLUSTER_ID_CONFIG, "source-id");
        props.put(CustomSourceConnector.TASK_TARGET_CLUSTER_ID_CONFIG, "target-id");
        return props;
    }

    private static String header(SourceRecord record, String key) {
        Header h = record.headers().lastWithName(key);
        return h == null ? null : new String((byte[]) h.value(), StandardCharsets.UTF_8);
    }

    private static RecordHeaders origin(String value) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(HEADER, value.getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private static RecordMetadata ack(int partition, long targetOffset) {
        return new RecordMetadata(new TopicPartition(TARGET_TOPIC, partition), targetOffset, 0, 0, 0, 0);
    }

    // ------------------------------------------------------------------ provenance

    @Test
    @DisplayName("With provenance headers, copied records carry their origin cluster, topic, partition and offset")
    void provenanceHeaderAdded() throws Exception {
        Map<String, String> props = withTarget();
        props.put("provenance.header.enable", "true");
        task = support.startTask(props, p -> target);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(record(2, 41, "k", "v")));

        SourceRecord record = task.poll().get(0);
        assertEquals("source-id," + SOURCE_TOPIC + ",2,41", header(record, HEADER));
    }

    @Test
    @DisplayName("Records whose origin is the target cluster are skipped; records from a third cluster keep their origin")
    void loopsPrevented() throws Exception {
        Map<String, String> props = withTarget();
        props.put("provenance.header.enable", "true");
        task = support.startTask(props, p -> target);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record(0, 0, 0, TimestampType.CREATE_TIME, "from-target", "v", origin("target-id,orders,0,5")),
                record(0, 1, 0, TimestampType.CREATE_TIME, "from-third", "v", origin("third-id,orders,1,9")),
                record(0, 2, "native", "v")));

        List<SourceRecord> polled = task.poll();
        assertEquals(2, polled.size());
        assertEquals("from-third", new String((byte[]) polled.get(0).key(), StandardCharsets.UTF_8));
        assertEquals("third-id,orders,1,9", header(polled.get(0), HEADER));
        int count = 0;
        for (Header h : polled.get(0).headers()) {
            if (h.key().equals(HEADER)) {
                count++;
            }
        }
        assertEquals(1, count, "the original origin header is not duplicated");
        assertEquals("source-id," + SOURCE_TOPIC + ",0,2", header(polled.get(1), HEADER));
    }

    @Test
    @DisplayName("A batch made only of loop-back records returns nothing")
    void onlyLoopBack() throws Exception {
        Map<String, String> props = withTarget();
        props.put("provenance.header.enable", "true");
        task = support.startTask(props, p -> target);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record(0, 0, 0, TimestampType.CREATE_TIME, "k", "v", origin("target-id,orders,0,5"))));
        assertNull(task.poll());
    }

    @Test
    @DisplayName("Without provenance headers nothing is added or filtered")
    void provenanceOffByDefault() throws Exception {
        task = support.startTask(withTarget(), p -> target);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record(0, 0, 0, TimestampType.CREATE_TIME, "k", "v", origin("target-id,orders,0,5"))));
        SourceRecord record = task.poll().get(0);
        assertEquals("target-id,orders,0,5", header(record, HEADER));
    }

    @Test
    @DisplayName("Provenance headers without the cluster IDs from the connector fail the task")
    void provenanceNeedsClusterIds() {
        Map<String, String> props = withTarget();
        props.put("provenance.header.enable", "true");
        props.remove(CustomSourceConnector.TASK_TARGET_CLUSTER_ID_CONFIG);
        ConnectException e = assertThrows(ConnectException.class, () -> support.startTask(props, p -> target));
        assertTrue(e.getMessage().contains("cluster IDs"), e.getMessage());
    }

    // ------------------------------------------------------------------ offset syncs

    @Test
    @DisplayName("Offset syncs record source -> target offsets: the first per partition, then one per interval")
    void offsetSyncs() throws Exception {
        MockProducer<byte[], byte[]> producer = new MockProducer<>(true, new ByteArraySerializer(), new ByteArraySerializer());
        Map<String, String> props = withTarget();
        props.put("offset.translation.enable", "true");
        props.put("offset.translation.sync.interval.ms", "1000");
        props.put(CustomSourceConnector.TASK_OFFSET_SYNCS_TOPIC_CONFIG, "_replicator-offset-syncs.test");
        task = new CustomSourceTask();
        task.setClock(now::get);
        task.setSyncProducerFactory(p -> producer);
        task.setTargetAdminFactory(p -> target);
        org.apache.kafka.connect.source.SourceTaskContext context = mock(org.apache.kafka.connect.source.SourceTaskContext.class);
        when(context.offsetStorageReader()).thenReturn(support.offsetStore);
        task.initialize(context);
        task.start(props);
        when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                record(1, 10, "a", "v"), record(1, 11, "b", "v"), record(1, 12, "c", "v")));
        List<SourceRecord> polled = task.poll();

        task.commitRecord(polled.get(0), ack(1, 110));
        task.commitRecord(polled.get(1), ack(1, 111));
        now.addAndGet(1000);
        task.commitRecord(polled.get(2), ack(1, 112));

        List<ProducerRecord<byte[], byte[]>> sent = producer.history();
        assertEquals(2, sent.size());
        OffsetSyncs.Sync first = OffsetSyncs.decode(sent.get(0).key(), sent.get(0).value());
        assertEquals("_replicator-offset-syncs.test", sent.get(0).topic());
        assertEquals(new TopicPartition(SOURCE_TOPIC, 1), first.source);
        assertEquals(10, first.sourceOffset);
        assertEquals(110, first.targetOffset);
        OffsetSyncs.Sync second = OffsetSyncs.decode(sent.get(1).key(), sent.get(1).value());
        assertEquals(12, second.sourceOffset);
        assertEquals(112, second.targetOffset);

        task.stop();
        assertTrue(producer.closed(), "the syncs producer is closed with the task");
        task = null;
    }

    // ------------------------------------------------------------------ progress in the source group

    @Test
    @DisplayName("Offsets of acknowledged records are committed to the source group every few seconds")
    void commitsProgressToSource() throws Exception {
        task = support.startTask(baseProps());
        task.setClock(now::get);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.assignment()).thenReturn(new HashSet<>(partitions(0, 1)));
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(0, 7, "a", "v"), record(1, 3, "b", "v")));
        List<SourceRecord> polled = task.poll();
        task.commitRecord(polled.get(0), ack(0, 7));   // partition 1 not acknowledged yet

        now.addAndGet(2 * CustomSourceTask.SOURCE_COMMIT_INTERVAL_MS);
        when(consumer.poll(any(Duration.class))).thenReturn(org.apache.kafka.clients.consumer.ConsumerRecords.empty());
        task.poll();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> captor = ArgumentCaptor.forClass(Map.class);
        verify(consumer).commitAsync(captor.capture(), any(OffsetCommitCallback.class));
        assertEquals(Collections.singletonMap(tp(0), new OffsetAndMetadata(8)), captor.getValue());

        // nothing new: no second commit
        now.addAndGet(2 * CustomSourceTask.SOURCE_COMMIT_INTERVAL_MS);
        task.poll();
        verify(consumer, times(1)).commitAsync(anyMap(), any(OffsetCommitCallback.class));
    }

    @Test
    @DisplayName("source.offset.commit=false never commits to the source group")
    void sourceCommitOff() throws Exception {
        Map<String, String> props = baseProps();
        props.put("source.offset.commit", "false");
        task = support.startTask(props);
        task.setClock(now::get);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.assignment()).thenReturn(new HashSet<>(partitions(0)));
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(0, 7, "a", "v")));
        task.commitRecord(task.poll().get(0), ack(0, 7));
        now.addAndGet(2 * CustomSourceTask.SOURCE_COMMIT_INTERVAL_MS);
        task.poll();
        task.stop();
        task = null;
        verify(consumer, never()).commitAsync(anyMap(), any(OffsetCommitCallback.class));
        verify(consumer, never()).commitSync(anyMap(), any(Duration.class));
    }

    @Test
    @DisplayName("The last progress is committed synchronously when the task stops")
    void commitsOnStop() throws Exception {
        task = support.startTask(baseProps());
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.assignment()).thenReturn(new HashSet<>(partitions(0)));
        when(consumer.poll(any(Duration.class))).thenReturn(records(record(0, 7, "a", "v")));
        task.commitRecord(task.poll().get(0), ack(0, 7));
        task.stop();
        task = null;
        verify(consumer).commitSync(eq(Collections.singletonMap(tp(0), new OffsetAndMetadata(8))), any(Duration.class));
    }

    // ------------------------------------------------------------------ offset.start

    @Test
    @DisplayName("offset.start=consumer resumes from the source group's committed offset, ahead of Connect's")
    void offsetStartConsumer() {
        Map<String, String> props = baseProps();
        props.put("offset.start", "consumer");
        support.offsetStore.put(Map.of("source_topic", SOURCE_TOPIC, "source_partition", 0), Map.of("offset", 5L));
        support.offsetStore.put(Map.of("source_topic", SOURCE_TOPIC, "source_partition", 1), Map.of("offset", 9L));
        task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>();
        committed.put(tp(0), new OffsetAndMetadata(50));
        when(consumer.committed(anySet())).thenReturn(committed);

        Map<TopicPartition, Long> starts = support.startPositions(consumer, partitions(0, 1));
        assertEquals(50L, starts.get(tp(0)), "consumer group offset wins");
        assertEquals(9L, starts.get(tp(1)), "falls back to Connect's offset");
    }

    @Test
    @DisplayName("offset.start=connect (default) prefers Connect's offsets and doesn't look at the group")
    void offsetStartConnect() {
        support.offsetStore.put(Map.of("source_topic", SOURCE_TOPIC, "source_partition", 0), Map.of("offset", 5L));
        task = support.startTask(baseProps());
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        Map<TopicPartition, Long> starts = support.startPositions(consumer, partitions(0));
        assertEquals(5L, starts.get(tp(0)));
        verify(consumer, never()).committed(anySet());
    }
}
