package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** How consumed records are turned into SourceRecords for the target cluster. */
class CustomSourceTaskReplicationTest {

    private TaskTestSupport support;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = baseProps();
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private List<SourceRecord> pollOnce(ConsumerRecords<byte[], byte[]> records) throws InterruptedException {
        CustomSourceTask task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
        when(consumer.poll(any(Duration.class))).thenReturn(records);
        return task.poll();
    }

    @Test
    @DisplayName("Empty poll returns null")
    void emptyPollReturnsNull() throws InterruptedException {
        assertNull(pollOnce(ConsumerRecords.empty()));
    }

    @Test
    @DisplayName("Polls the source cluster using poll.timeout.ms")
    void usesConfiguredPollTimeout() throws InterruptedException {
        pollOnce(ConsumerRecords.empty());
        verify(support.lastConsumer()).poll(Duration.ofMillis(100));
    }

    @Test
    @DisplayName("Key and value bytes are replicated unchanged to the target topic")
    void replicatesKeyAndValue() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(record(0, 0, "key-1", "value-1")));

        assertEquals(1, result.size());
        SourceRecord sr = result.get(0);
        assertEquals(TARGET_TOPIC, sr.topic());
        assertArrayEquals(bytes("key-1"), (byte[]) sr.key());
        assertArrayEquals(bytes("value-1"), (byte[]) sr.value());
        assertEquals(Schema.OPTIONAL_BYTES_SCHEMA, sr.keySchema());
        assertEquals(Schema.OPTIONAL_BYTES_SCHEMA, sr.valueSchema());
    }

    @Test
    @DisplayName("Every polled record is returned, in order")
    void replicatesAllRecordsInOrder() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(range(0, 0, 5)));

        assertEquals(5, result.size());
        for (int i = 0; i < 5; i++) {
            assertArrayEquals(bytes("v" + i), (byte[]) result.get(i).value());
        }
    }

    @Test
    @DisplayName("Null keys and tombstones (null values) are preserved")
    void preservesNullKeyAndTombstone() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(record(0, 0, null, "v"), record(0, 1, "k", null)));

        assertNull(result.get(0).key());
        assertArrayEquals(bytes("v"), (byte[]) result.get(0).value());
        assertArrayEquals(bytes("k"), (byte[]) result.get(1).key());
        assertNull(result.get(1).value());
    }

    @Test
    @DisplayName("Headers are preserved with their raw bytes, including null header values")
    void preservesHeaders() throws InterruptedException {
        RecordHeaders headers = new RecordHeaders();
        headers.add("trace-id", bytes("abc"));
        headers.add("empty", null);

        List<SourceRecord> result = pollOnce(records(
                record(0, 0, 1000L, TimestampType.CREATE_TIME, "k", "v", headers)));

        Iterator<Header> it = result.get(0).headers().iterator();
        Header first = it.next();
        assertEquals("trace-id", first.key());
        assertArrayEquals(bytes("abc"), (byte[]) first.value());
        Header second = it.next();
        assertEquals("empty", second.key());
        assertNull(second.value());
        assertFalse(it.hasNext());
    }

    @Test
    @DisplayName("Target topic defaults to the source topic when target.topic is not set")
    void targetTopicDefaultsToSourceTopic() throws InterruptedException {
        props.remove("target.topic");
        List<SourceRecord> result = pollOnce(records(record(0, 0, "k", "v")));
        assertEquals(SOURCE_TOPIC, result.get(0).topic());
    }

    @Test
    @DisplayName("preserve.partitions=true writes to the same partition number")
    void preservesPartition() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(record(3, 0, "k", "v")));
        assertEquals(Integer.valueOf(3), result.get(0).kafkaPartition());
    }

    @Test
    @DisplayName("preserve.partitions=false lets the target producer choose the partition")
    void doesNotPreservePartitionWhenDisabled() throws InterruptedException {
        props.put("preserve.partitions", "false");
        List<SourceRecord> result = pollOnce(records(record(3, 0, "k", "v")));
        assertNull(result.get(0).kafkaPartition());
    }

    @Test
    @DisplayName("preserve.timestamps=true keeps the original timestamp")
    void preservesTimestamp() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(
                record(0, 0, 1234567L, TimestampType.CREATE_TIME, "k", "v", new RecordHeaders())));
        assertEquals(Long.valueOf(1234567L), result.get(0).timestamp());
    }

    @Test
    @DisplayName("preserve.timestamps=false lets the target producer set the timestamp")
    void doesNotPreserveTimestampWhenDisabled() throws InterruptedException {
        props.put("preserve.timestamps", "false");
        List<SourceRecord> result = pollOnce(records(
                record(0, 0, 1234567L, TimestampType.CREATE_TIME, "k", "v", new RecordHeaders())));
        assertNull(result.get(0).timestamp());
    }

    @Test
    @DisplayName("Records from different partitions are each replicated")
    void replicatesMultiplePartitions() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(range(0, 0, 2), range(1, 0, 3)));
        assertEquals(5, result.size());
    }

    @Test
    @DisplayName("[BUG-5] A source record without a timestamp (-1) is sent with a null timestamp")
    void missingTimestampIsNotForwardedAsMinusOne() throws InterruptedException {
        List<SourceRecord> result = pollOnce(records(
                record(0, 0, -1L, TimestampType.NO_TIMESTAMP_TYPE, "k", "v", new RecordHeaders())));

        // The producer rejects negative timestamps with "Invalid timestamp: -1"
        assertNull(result.get(0).timestamp(),
                "timestamp -1 (NO_TIMESTAMP) must be mapped to null, otherwise the producer fails the send");
    }
}
