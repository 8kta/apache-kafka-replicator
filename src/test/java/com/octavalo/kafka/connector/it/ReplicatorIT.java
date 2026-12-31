package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests: two real Kafka clusters plus a real Kafka Connect worker running the
 * packaged connector jar. Run with {@code mvn verify} (needs Docker).
 *
 * <pre>
 *   source (Kafka) --> [ Connect worker + replicator jar ] --> target (Kafka, also Connect's own cluster)
 * </pre>
 */
@Testcontainers
class ReplicatorIT {

    private static final String IMAGE = System.getProperty("kafka.image", "apache/kafka:3.7.0");
    private static final String CONNECTOR_CLASS = "com.octavalo.kafka.connector.CustomSourceConnector";
    private static final String BYTE_ARRAY_CONVERTER = "org.apache.kafka.connect.converters.ByteArrayConverter";
    private static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration SETTLE_TIME = Duration.ofSeconds(5);

    private static final Network NETWORK = Network.newNetwork();

    @Container
    private static final KafkaContainer SOURCE = new KafkaContainer(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("source")
            .withListener("source:19092");

    @Container
    private static final KafkaContainer TARGET = new KafkaContainer(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("target")
            .withListener("target:19092");

    @Container
    private static final GenericContainer<?> CONNECT = new GenericContainer<>(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("connect")
            .dependsOn(SOURCE, TARGET)
            .withExposedPorts(8083)
            .withCopyFileToContainer(MountableFile.forHostPath(connectorJar()), "/opt/connectors/replicator/replicator.jar")
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/bin/bash"))
            .withCommand("-c", String.join("\n",
                    "cat > /tmp/worker.properties <<'EOF'",
                    "bootstrap.servers=target:19092",
                    "group.id=replicator-it",
                    "config.storage.topic=_connect-configs",
                    "offset.storage.topic=_connect-offsets",
                    "status.storage.topic=_connect-status",
                    "config.storage.replication.factor=1",
                    "offset.storage.replication.factor=1",
                    "status.storage.replication.factor=1",
                    "offset.flush.interval.ms=1000",
                    // Worker defaults on purpose: the connector config must override them
                    "key.converter=org.apache.kafka.connect.json.JsonConverter",
                    "value.converter=org.apache.kafka.connect.json.JsonConverter",
                    "plugin.path=/opt/connectors",
                    "listeners=http://0.0.0.0:8083",
                    "rest.advertised.host.name=connect",
                    "EOF",
                    "exec /opt/kafka/bin/connect-distributed.sh /tmp/worker.properties"))
            .waitingFor(Wait.forHttp("/connector-plugins").forPort(8083).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(3));

    private static ConnectRestClient connect;
    private final List<String> connectorsToDelete = new ArrayList<>();

    private static Path connectorJar() {
        String configured = System.getProperty("connector.jar");
        Path jar = configured != null ? Paths.get(configured)
                : Paths.get("target", "kafka-connector-1.0.0-jar-with-dependencies.jar");
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("Connector jar not found at " + jar.toAbsolutePath()
                    + ". Run the end-to-end tests with 'mvn verify' so the jar is built first.");
        }
        return jar.toAbsolutePath();
    }

    @BeforeAll
    static void connectWorkerHasPlugin() {
        connect = new ConnectRestClient("http://" + CONNECT.getHost() + ":" + CONNECT.getMappedPort(8083));
        JsonNode plugins = connect.connectorPlugins();
        boolean found = false;
        for (JsonNode plugin : plugins) {
            found |= CONNECTOR_CLASS.equals(plugin.path("class").asText());
        }
        assertTrue(found, "Connect worker did not load " + CONNECTOR_CLASS + ". Plugins: " + plugins + "\n" + connectLogs());
    }

    @AfterEach
    void deleteConnectors() {
        for (String name : connectorsToDelete) {
            connect.deleteConnector(name);
        }
    }

    // ===================================================================== scenarios

    @Test
    @DisplayName("1. Keys, values, headers, timestamps, null keys and tombstones arrive unchanged, in the same partition and order")
    void replicatesRecordsUnchanged() throws Exception {
        String source = topic("basic-src"), target = topic("basic-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 3);

        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        long baseTimestamp = 1_600_000_000_000L; // fixed, clearly not "now"
        for (int i = 0; i < 30; i++) {
            RecordHeaders headers = new RecordHeaders();
            headers.add("trace-id", bytes("trace-" + i));
            headers.add("binary", new byte[]{0, (byte) i, (byte) 0xFF});
            sent.add(new ProducerRecord<>(source, i % 3, baseTimestamp + i, bytes("key-" + i), bytes("value-" + i), headers));
        }
        sent.add(new ProducerRecord<>(source, 0, baseTimestamp + 100, null, bytes("no-key")));
        sent.add(new ProducerRecord<>(source, 1, baseTimestamp + 101, bytes("deleted-key"), (byte[]) null)); // tombstone
        produce(SOURCE, sent);

        // Also exercises the target partition check passing against a real cluster
        startConnector(source, target, 1, Collections.singletonMap("target.bootstrap.servers", "target:19092"));
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertEquals(sent.size(), received.size(), "record count");
        for (int partition = 0; partition < 3; partition++) {
            final int p = partition;
            List<ProducerRecord<byte[], byte[]>> expected = sent.stream()
                    .filter(r -> r.partition() == p).collect(Collectors.toList());
            List<ConsumerRecord<byte[], byte[]>> actual = received.stream()
                    .filter(r -> r.partition() == p).collect(Collectors.toList());
            assertEquals(expected.size(), actual.size(), "records in partition " + p);
            for (int i = 0; i < expected.size(); i++) {
                ProducerRecord<byte[], byte[]> e = expected.get(i);
                ConsumerRecord<byte[], byte[]> a = actual.get(i);
                String where = "partition " + p + " position " + i;
                assertArrayEquals(e.key(), a.key(), "key at " + where);
                assertArrayEquals(e.value(), a.value(), "value at " + where);
                assertEquals(e.timestamp().longValue(), a.timestamp(), "timestamp at " + where);
                assertEquals(headerList(e.headers()), headerList(a.headers()), "headers at " + where);
            }
        }
    }

    @Test
    @DisplayName("2. With preserve.partitions/timestamps off, the target producer picks partition and timestamp")
    void preserveOptionsDisabled() throws Exception {
        String source = topic("nopreserve-src"), target = topic("nopreserve-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 1); // would be impossible with preserve.partitions=true

        long oldTimestamp = 1_500_000_000_000L;
        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            sent.add(new ProducerRecord<>(source, i % 3, oldTimestamp, bytes("key-" + i), bytes("value-" + i)));
        }
        produce(SOURCE, sent);

        long startedAt = System.currentTimeMillis();
        Map<String, String> overrides = new HashMap<>();
        overrides.put("preserve.partitions", "false");
        overrides.put("preserve.timestamps", "false");
        startConnector(source, target, 1, overrides);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertEquals(sent.size(), received.size());
        assertEquals(keysOf(sent), keysOfReceived(received));
        for (ConsumerRecord<byte[], byte[]> record : received) {
            assertEquals(0, record.partition());
            assertTrue(record.timestamp() >= startedAt - 60_000,
                    "timestamp should be set by the target producer, got " + record.timestamp());
        }
    }

    @Test
    @DisplayName("3. With tasks.max=3 on 6 partitions every record arrives exactly once")
    void multipleTasksDoNotDuplicate() throws Exception {
        String source = topic("tasks-src"), target = topic("tasks-tgt");
        createTopic(SOURCE, source, 6);
        createTopic(TARGET, target, 6);

        String name = startConnector(source, target, 3, Collections.emptyMap());
        JsonNode status = connect.status(name);
        assertEquals(3, status.path("tasks").size(), "expected 3 running tasks: " + status);

        List<ProducerRecord<byte[], byte[]>> sent = numbered(source, 6, 0, 600);
        produce(SOURCE, sent);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());

        assertNoLossOrDuplicates(sent, received);
    }

    @Test
    @DisplayName("4. After restarting the connector mid-stream nothing is lost or duplicated")
    void resumesAfterRestart() throws Exception {
        String source = topic("restart-src"), target = topic("restart-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 3);

        String name = startConnector(source, target, 1, Collections.emptyMap());
        List<ProducerRecord<byte[], byte[]>> batchA = numbered(source, 3, 0, 300);
        produce(SOURCE, batchA);
        consume(TARGET, target, batchA.size());
        Thread.sleep(3000); // let at least one offset flush (offset.flush.interval.ms=1000) happen

        connect.restartConnectorAndTasks(name);
        waitForRunning(name, 1);

        List<ProducerRecord<byte[], byte[]>> batchB = numbered(source, 3, 300, 600);
        produce(SOURCE, batchB);

        List<ProducerRecord<byte[], byte[]>> all = new ArrayList<>(batchA);
        all.addAll(batchB);
        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, all.size());

        assertNoLossOrDuplicates(all, received);
    }

    @Test
    @DisplayName("5. preserve.partitions with a smaller target topic fails the task with a clear error")
    void smallerTargetTopicFailsTask() throws Exception {
        String source = topic("small-src"), target = topic("small-tgt");
        createTopic(SOURCE, source, 3);
        createTopic(TARGET, target, 1);
        produce(SOURCE, numbered(source, 3, 0, 30));

        // Without target.bootstrap.servers the task would stall silently (RUNNING, copying nothing)
        String name = createConnector(source, target, 1,
                Collections.singletonMap("target.bootstrap.servers", "target:19092"));

        JsonNode failedTask = waitForFailedTask(name, Duration.ofSeconds(60));
        assertNotNull(failedTask, "task never reached FAILED; status: " + connect.status(name) + "\n" + connectLogs());
        String trace = failedTask.path("trace").asText();
        assertTrue(trace.contains("Target topic '" + target + "' has 1 partition(s)"),
                "error should explain the partition mismatch:\n" + trace);
        assertTrue(trace.contains("at least 3"), trace);
        assertEquals(0, consumeAvailable(TARGET, target).size(), "nothing should be written to the target topic");
    }

    // ===================================================================== connector helpers

    private Map<String, String> connectorConfig(String source, String target, int tasks, String name) {
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", String.valueOf(tasks));
        config.put("source.bootstrap.servers", "source:19092");
        config.put("source.topic", source);
        config.put("target.topic", target);
        config.put("source.group.id", name);
        config.put("poll.timeout.ms", "500");
        config.put("key.converter", BYTE_ARRAY_CONVERTER);
        config.put("value.converter", BYTE_ARRAY_CONVERTER);
        config.put("header.converter", BYTE_ARRAY_CONVERTER);
        return config;
    }

    private String createConnector(String source, String target, int tasks, Map<String, String> overrides) {
        String name = "replicator-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> config = connectorConfig(source, target, tasks, name);
        config.putAll(overrides);
        connect.createConnector(name, config);
        connectorsToDelete.add(name);
        return name;
    }

    private String startConnector(String source, String target, int tasks, Map<String, String> overrides)
            throws InterruptedException {
        String name = createConnector(source, target, tasks, overrides);
        waitForRunning(name, tasks);
        return name;
    }

    private void waitForRunning(String name, int tasks) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        JsonNode status = null;
        while (System.currentTimeMillis() < deadline) {
            status = connect.status(name);
            if (status != null) {
                for (JsonNode task : status.path("tasks")) {
                    if ("FAILED".equals(task.path("state").asText())) {
                        fail("task failed: " + task.path("trace").asText());
                    }
                }
                if ("RUNNING".equals(status.path("connector").path("state").asText())
                        && status.path("tasks").size() == tasks
                        && allTasksIn(status, "RUNNING")) {
                    return;
                }
            }
            Thread.sleep(500);
        }
        fail("connector " + name + " not RUNNING with " + tasks + " tasks; last status: " + status + "\n" + connectLogs());
    }

    private JsonNode waitForFailedTask(String name, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            JsonNode status = connect.status(name);
            if (status != null) {
                for (JsonNode task : status.path("tasks")) {
                    if ("FAILED".equals(task.path("state").asText())) {
                        return task;
                    }
                }
            }
            Thread.sleep(1000);
        }
        return null;
    }

    private static boolean allTasksIn(JsonNode status, String state) {
        for (JsonNode task : status.path("tasks")) {
            if (!state.equals(task.path("state").asText())) {
                return false;
            }
        }
        return true;
    }

    private static String connectLogs() {
        // Skip REST access-log lines (status polling) and multi-line client config dumps
        String[] lines = Arrays.stream(CONNECT.getLogs().split("\n"))
                .filter(line -> line.startsWith("[") && !line.contains("RestServer") && !line.contains("Config:"))
                .toArray(String[]::new);
        int from = Math.max(0, lines.length - 80);
        return "---- last Connect worker log lines ----\n"
                + String.join("\n", Arrays.copyOfRange(lines, from, lines.length));
    }

    // ===================================================================== kafka helpers

    private static String topic(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static void createTopic(KafkaContainer cluster, String name, int partitions) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(Collections.singleton(new NewTopic(name, partitions, (short) 1))).all().get();
        }
    }

    private static void produce(KafkaContainer cluster, List<ProducerRecord<byte[], byte[]>> records) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (ProducerRecord<byte[], byte[]> record : records) {
                producer.send(record).get();
            }
        }
    }

    /**
     * Reads the target topic from the beginning until {@code expected} records arrived, then keeps
     * reading for {@link #SETTLE_TIME} so duplicates show up too.
     */
    private static List<ConsumerRecord<byte[], byte[]>> consume(KafkaContainer cluster, String topic, int expected)
            throws InterruptedException {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        List<ConsumerRecord<byte[], byte[]>> received = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(topic, Duration.ofSeconds(30))) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.currentTimeMillis() + DELIVERY_TIMEOUT.toMillis();
            while (received.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(received::add);
            }
            if (received.size() < expected) {
                fail("only " + received.size() + " of " + expected + " records reached " + topic
                        + " within " + DELIVERY_TIMEOUT.getSeconds() + "s\n" + connectLogs());
            }
            long settleUntil = System.currentTimeMillis() + SETTLE_TIME.toMillis();
            while (System.currentTimeMillis() < settleUntil) {
                consumer.poll(Duration.ofMillis(500)).forEach(received::add);
            }
        }
        return received;
    }

    /** Everything currently in the topic, reading for a few seconds. */
    private static List<ConsumerRecord<byte[], byte[]>> consumeAvailable(KafkaContainer cluster, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ConsumerRecord<byte[], byte[]>> received = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(topic, Duration.ofSeconds(30))) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long until = System.currentTimeMillis() + SETTLE_TIME.toMillis();
            while (System.currentTimeMillis() < until) {
                consumer.poll(Duration.ofMillis(500)).forEach(received::add);
            }
        }
        return received;
    }

    private static List<ProducerRecord<byte[], byte[]>> numbered(String topic, int partitions, int from, int to) {
        List<ProducerRecord<byte[], byte[]>> records = new ArrayList<>();
        for (int i = from; i < to; i++) {
            records.add(new ProducerRecord<>(topic, i % partitions, bytes("key-" + i), bytes("value-" + i)));
        }
        return records;
    }

    private static void assertNoLossOrDuplicates(List<ProducerRecord<byte[], byte[]>> sent,
                                                 List<ConsumerRecord<byte[], byte[]>> received) {
        Set<String> expected = keysOf(sent);
        List<String> receivedKeys = received.stream().map(r -> str(r.key())).collect(Collectors.toList());
        Set<String> missing = new HashSet<>(expected);
        missing.removeAll(receivedKeys);
        Map<String, Long> duplicates = receivedKeys.stream()
                .collect(Collectors.groupingBy(k -> k, Collectors.counting()))
                .entrySet().stream().filter(e -> e.getValue() > 1)
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        assertTrue(missing.isEmpty(), missing.size() + " records lost, e.g. " + sample(missing));
        assertTrue(duplicates.isEmpty(), duplicates.size() + " records duplicated, e.g. " + sample(duplicates.keySet()));
        assertEquals(sent.size(), received.size());
    }

    private static Set<String> keysOf(List<ProducerRecord<byte[], byte[]>> records) {
        return records.stream().map(r -> str(r.key())).collect(Collectors.toSet());
    }

    private static Set<String> keysOfReceived(List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().map(r -> str(r.key())).collect(Collectors.toSet());
    }

    private static List<String> headerList(Iterable<Header> headers) {
        List<String> list = new ArrayList<>();
        for (Header header : headers) {
            list.add(header.key() + "=" + (header.value() == null ? "null" : Arrays.toString(header.value())));
        }
        return list;
    }

    private static String sample(Set<String> values) {
        return values.stream().sorted().limit(5).collect(Collectors.toList()).toString();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }
}
