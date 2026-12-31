package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class SchemaTranslatorTest {

    private static final String ORDER = "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"c\",\"type\":\"Customer\"}]}";
    private static final String CUSTOMER = "{\"type\":\"record\",\"name\":\"Customer\",\"fields\":[]}";

    private static byte[] wire(int id, String payload) {
        byte[] p = payload.getBytes();
        return ByteBuffer.allocate(5 + p.length).put((byte) 0).putInt(id).put(p).array();
    }

    private static int idOf(byte[] data) {
        return ByteBuffer.wrap(data, 1, 4).getInt();
    }

    private static TopicNamer namer(String format) {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "s:9092");
        props.put("topics.regex", ".*");
        props.put("topic.rename.format", format);
        return new TopicNamer(new CustomSourceConnectorConfig(props));
    }

    private static SchemaRegistryClient.Schema avro(String schema) {
        return new SchemaRegistryClient.Schema(schema, null, Collections.emptyList());
    }

    @Test
    @DisplayName("The schema ID is replaced by the target's; the subject follows the topic rename; payload untouched")
    void translatesIdAndSubject() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        FakeSchemaRegistry target = new FakeSchemaRegistry(100);
        int sourceId = source.register("orders-value", avro(CUSTOMER));
        SchemaTranslator translator = new SchemaTranslator(source, target, namer("dc1.${topic}"));

        byte[] out = translator.translate("orders", false, wire(sourceId, "payload"));
        assertEquals(100, idOf(out));
        assertEquals("payload", new String(out, 5, out.length - 5));
        assertEquals(List.of("dc1.orders-value"), target.subjects());

        int calls = source.calls + target.calls;
        translator.translate("orders", false, wire(sourceId, "again"));
        assertEquals(calls, source.calls + target.calls, "IDs are cached");
    }

    @Test
    @DisplayName("Keys use the -key subject; other naming strategies keep their subject")
    void subjects() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        FakeSchemaRegistry target = new FakeSchemaRegistry(50);
        int keyId = source.register("orders-key", avro("\"string\""));
        int recordNamed = source.register("com.acme.Customer", avro(CUSTOMER));
        SchemaTranslator translator = new SchemaTranslator(source, target, namer("dc1.${topic}"));
        translator.translate("orders", true, wire(keyId, "k"));
        translator.translate("orders", false, wire(recordNamed, "v"));
        assertTrue(target.subjects().containsAll(List.of("dc1.orders-key", "com.acme.Customer")), target.subjects().toString());
    }

    @Test
    @DisplayName("Referenced schemas are registered first and the references point at the target versions")
    void references() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        FakeSchemaRegistry target = new FakeSchemaRegistry(10);
        target.register("customer", avro("\"int\""));   // version 1 in the target is something else
        source.register("customer", avro(CUSTOMER));
        int orderId = source.register("orders-value", new SchemaRegistryClient.Schema(ORDER, null,
                List.of(new SchemaRegistryClient.Reference("Customer", "customer", 1))));

        byte[] out = new SchemaTranslator(source, target, namer("${topic}")).translate("orders", false, wire(orderId, "x"));
        SchemaRegistryClient.Schema registered = target.schemaById(idOf(out));
        assertEquals(ORDER, registered.schema);
        assertEquals(List.of(new SchemaRegistryClient.Reference("Customer", "customer", 2)), registered.references);
        assertEquals(CUSTOMER, target.schemaVersion("customer", 2).schema);
    }

    @Test
    @DisplayName("Data that isn't in the wire format, or has an unknown ID, is copied unchanged")
    void notWireFormat() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        SchemaTranslator translator = new SchemaTranslator(source, new FakeSchemaRegistry(1), namer("${topic}"));
        byte[] plain = "hello".getBytes();
        assertSame(plain, translator.translate("t", false, plain));
        assertNull(translator.translate("t", false, null));
        byte[] tiny = {0, 1};
        assertSame(tiny, translator.translate("t", false, tiny));
        byte[] unknown = wire(999, "x");
        assertSame(unknown, translator.translate("t", false, unknown));
        int calls = source.calls;
        translator.translate("t", false, unknown);
        assertEquals(calls, source.calls, "unknown IDs are remembered");
    }

    // ------------------------------------------------------------------ in the task

    private static Map<String, String> props() {
        Map<String, String> props = baseProps();
        props.put("schema.registry.source.url", "http://source-registry:8081");
        props.put("schema.registry.target.url", "http://target-registry:8081");
        return props;
    }

    private static CustomSourceTask start(TaskTestSupport support, Map<String, String> props, FakeSchemaRegistry source,
                                          FakeSchemaRegistry target) {
        CustomSourceTask task = new CustomSourceTask();
        task.setRegistryFactory((url, auth) -> url.contains("source") ? source : target);
        org.apache.kafka.connect.source.SourceTaskContext context = mock(org.apache.kafka.connect.source.SourceTaskContext.class);
        when(context.offsetStorageReader()).thenReturn(support.offsetStore);
        task.initialize(context);
        task.start(props);
        return task;
    }

    @Test
    @DisplayName("The task rewrites keys and values; schema.registry.translate.keys=false leaves keys alone")
    void taskTranslates() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        FakeSchemaRegistry target = new FakeSchemaRegistry(70);
        int id = source.register(SOURCE_TOPIC + "-value", avro(CUSTOMER));
        int keyId = source.register(SOURCE_TOPIC + "-key", avro("\"string\""));
        try (TaskTestSupport support = new TaskTestSupport()) {
            CustomSourceTask task = start(support, props(), source, target);
            when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                    new org.apache.kafka.clients.consumer.ConsumerRecord<>(SOURCE_TOPIC, 0, 0, wire(keyId, "k"), wire(id, "v"))));
            SourceRecord record = task.poll().get(0);
            assertNotEquals(keyId, idOf((byte[]) record.key()));
            assertNotEquals(id, idOf((byte[]) record.value()));
            task.stop();

            Map<String, String> noKeys = props();
            noKeys.put("schema.registry.translate.keys", "false");
            task = start(support, noKeys, source, target);
            when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                    new org.apache.kafka.clients.consumer.ConsumerRecord<>(SOURCE_TOPIC, 0, 0, wire(keyId, "k"), wire(id, "v"))));
            record = task.poll().get(0);
            assertEquals(keyId, idOf((byte[]) record.key()));
            task.stop();
        }
    }

    @Test
    @DisplayName("When a registry is down the batch is read again (no loss) and the error is retriable")
    void registryDownRewinds() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        int id = source.register(SOURCE_TOPIC + "-value", avro(CUSTOMER));
        source.failure = new IOException("connection refused");
        try (TaskTestSupport support = new TaskTestSupport()) {
            CustomSourceTask task = start(support, props(), source, new FakeSchemaRegistry(5));
            KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();
            when(consumer.poll(any(Duration.class))).thenReturn(records(
                    record(0, 40, "a", "plain"),
                    new org.apache.kafka.clients.consumer.ConsumerRecord<>(SOURCE_TOPIC, 0, 41, null, wire(id, "v")),
                    record(1, 7, "b", "plain")));
            assertThrows(RetriableException.class, task::poll);
            verify(consumer).seek(tp(0), 40);
            verify(consumer).seek(tp(1), 7);
            task.stop();
        }
    }

    @Test
    @DisplayName("A schema the target registry rejects fails the task")
    void rejectedFails() throws Exception {
        FakeSchemaRegistry source = new FakeSchemaRegistry(1);
        int id = source.register(SOURCE_TOPIC + "-value", avro(CUSTOMER));
        FakeSchemaRegistry target = new FakeSchemaRegistry(5);
        target.failure = new SchemaRegistryClient.RejectedException("409 incompatible");
        try (TaskTestSupport support = new TaskTestSupport()) {
            CustomSourceTask task = start(support, props(), source, target);
            when(support.lastConsumer().poll(any(Duration.class))).thenReturn(records(
                    new org.apache.kafka.clients.consumer.ConsumerRecord<>(SOURCE_TOPIC, 0, 0, null, wire(id, "v"))));
            ConnectException e = assertThrows(ConnectException.class, task::poll);
            assertFalse(e instanceof RetriableException);
            assertTrue(e.getMessage().contains("incompatible"), e.getMessage());
            task.stop();
        }
    }

    @Test
    @DisplayName("Both registry URLs must be set together")
    void urlsTogether() {
        Map<String, String> props = baseProps();
        props.put("schema.registry.source.url", "http://a:8081");
        assertThrows(org.apache.kafka.common.config.ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }
}
