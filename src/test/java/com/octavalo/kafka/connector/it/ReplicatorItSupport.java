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
import org.apache.kafka.common.Uuid;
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
 * Shared environment for the end-to-end tests: two real Kafka clusters plus a real Kafka Connect worker
 * running the packaged connector jar. The containers start once per test run and are shared by every
 * *IT class. Run with {@code mvn verify} (needs Docker).
 *
 * <pre>
 *   source (Kafka) --> [ Connect worker + replicator jar ] --> target (Kafka, also Connect's own cluster)
 * </pre>
 */
abstract class ReplicatorItSupport {

    protected static final String IMAGE = System.getProperty("kafka.image", "apache/kafka:3.7.0");
    protected static final String CONNECTOR_CLASS = "com.octavalo.kafka.connector.CustomSourceConnector";
    protected static final String BYTE_ARRAY_CONVERTER = "org.apache.kafka.connect.converters.ByteArrayConverter";
    protected static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(60);
    protected static final Duration SETTLE_TIME = Duration.ofSeconds(5);

    protected static final Network NETWORK = Network.newNetwork();

    protected static final KafkaContainer SOURCE = new KafkaContainer(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("source")
            .withListener("source:19092")
            // Testcontainers gives every KRaft broker the same default cluster ID; real clusters differ
            .withEnv("CLUSTER_ID", Uuid.randomUuid().toString())
            // An authorizer, for ACL sync; every test client is the unauthenticated super user, so nothing else changes
            .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .withEnv("KAFKA_SUPER_USERS", "User:ANONYMOUS");

    protected static final KafkaContainer TARGET = new KafkaContainer(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("target")
            .withListener("target:19092")
            .withEnv("CLUSTER_ID", Uuid.randomUuid().toString())
            .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .withEnv("KAFKA_SUPER_USERS", "User:ANONYMOUS");

    protected static final GenericContainer<?> CONNECT = newConnectWorker(connectorJar(), "connect", "replicator-it", "_connect");

    /**
     * A Kafka Connect worker (not started) on the shared network, storing its state in the target cluster and
     * loading {@code jar} as its only plugin. Workers with the same group and storage prefix form one Connect
     * cluster, so a new worker picks up the connectors and offsets of an old one.
     */
    protected static GenericContainer<?> newConnectWorker(Path jar, String alias, String groupId, String storagePrefix,
                                                          String... extraWorkerProperties) {
        return newConnectWorker(NETWORK, "target:19092", jar, alias, groupId, storagePrefix, extraWorkerProperties)
                .dependsOn(SOURCE, TARGET);
    }

    /** Like {@link #newConnectWorker(Path, String, String, String, String...)}, on any network and Kafka cluster. */
    protected static GenericContainer<?> newConnectWorker(Network network, String bootstrap, Path jar, String alias,
                                                          String groupId, String storagePrefix,
                                                          String... extraWorkerProperties) {
        return new GenericContainer<>(IMAGE)
                .withNetwork(network)
                .withNetworkAliases(alias)
                .withExposedPorts(8083)
                .withCopyFileToContainer(MountableFile.forHostPath(jar), "/opt/connectors/replicator/replicator.jar")
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/bin/bash"))
                .withCommand("-c", String.join("\n",
                        "cat > /tmp/worker.properties <<'EOF'",
                        "bootstrap.servers=" + bootstrap,
                        "group.id=" + groupId,
                        "config.storage.topic=" + storagePrefix + "-configs",
                        "offset.storage.topic=" + storagePrefix + "-offsets",
                        "status.storage.topic=" + storagePrefix + "-status",
                        "config.storage.replication.factor=1",
                        "offset.storage.replication.factor=1",
                        "status.storage.replication.factor=1",
                        "offset.flush.interval.ms=1000",
                        // Worker defaults on purpose: the connector config must override them
                        "key.converter=org.apache.kafka.connect.json.JsonConverter",
                        "value.converter=org.apache.kafka.connect.json.JsonConverter",
                        "plugin.path=/opt/connectors",
                        "listeners=http://0.0.0.0:8083",
                        "rest.advertised.host.name=" + alias,
                        String.join("\n", extraWorkerProperties),
                        "EOF",
                        "exec /opt/kafka/bin/connect-distributed.sh /tmp/worker.properties"))
                .waitingFor(Wait.forHttp("/connector-plugins").forPort(8083).forStatusCode(200))
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    protected static ConnectRestClient restClient(GenericContainer<?> worker) {
        return new ConnectRestClient("http://" + worker.getHost() + ":" + worker.getMappedPort(8083));
    }

    static {
        // Singleton containers: started once, shared by every IT class, removed by Testcontainers at JVM exit
        SOURCE.start();
        TARGET.start();
        CONNECT.start();
    }

    protected static ConnectRestClient connect;
    private final List<String> connectorsToDelete = new ArrayList<>();

    protected static Path connectorJar() {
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
        connect = restClient(CONNECT);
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

    // ===================================================================== connector helpers

    protected Map<String, String> connectorConfig(String source, String target, int tasks, String name) {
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

    protected String createConnector(String source, String target, int tasks, Map<String, String> overrides) {
        String name = "replicator-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> config = connectorConfig(source, target, tasks, name);
        config.putAll(overrides);
        connect.createConnector(name, config);
        connectorsToDelete.add(name);
        return name;
    }

    protected String startConnector(String source, String target, int tasks, Map<String, String> overrides)
            throws InterruptedException {
        String name = createConnector(source, target, tasks, overrides);
        waitForRunning(name, tasks);
        return name;
    }

    protected void waitForRunning(String name, int tasks) throws InterruptedException {
        waitForRunning(connect, CONNECT, name, tasks);
    }

    protected static void waitForRunning(ConnectRestClient client, GenericContainer<?> worker, String name, int tasks)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        JsonNode status = null;
        while (System.currentTimeMillis() < deadline) {
            status = client.status(name);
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
        fail("connector " + name + " not RUNNING with " + tasks + " tasks; last status: " + status + "\n" + connectLogs(worker));
    }

    /**
     * Waits until every task runs on {@code workerId}. After a worker crash, the status topic keeps showing the
     * dead worker's tasks as RUNNING until Connect notices, so RUNNING alone doesn't mean the new worker took over.
     */
    protected static void waitForTasksOn(ConnectRestClient client, GenericContainer<?> worker, String name, int tasks,
                                         String workerId) throws Exception {
        await("all " + tasks + " tasks of " + name + " RUNNING on " + workerId, Duration.ofMinutes(2), () -> {
            JsonNode status = client.status(name);
            if (status == null || status.path("tasks").size() != tasks) {
                return false;
            }
            for (JsonNode task : status.path("tasks")) {
                if (!"RUNNING".equals(task.path("state").asText()) || !workerId.equals(task.path("worker_id").asText())) {
                    return false;
                }
            }
            return true;
        });
    }

    protected JsonNode waitForFailedTask(String name, Duration timeout) throws InterruptedException {
        return waitForFailedTask(connect, name, timeout);
    }

    protected static JsonNode waitForFailedTask(ConnectRestClient client, String name, Duration timeout)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            JsonNode status = client.status(name);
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

    protected static boolean allTasksIn(JsonNode status, String state) {
        for (JsonNode task : status.path("tasks")) {
            if (!state.equals(task.path("state").asText())) {
                return false;
            }
        }
        return true;
    }

    protected static String connectLogs() {
        return connectLogs(CONNECT);
    }

    protected static String connectLogs(GenericContainer<?> worker) {
        // Skip REST access-log lines (status polling) and multi-line client config dumps
        String[] lines = Arrays.stream(worker.getLogs().split("\n"))
                .filter(line -> line.startsWith("[") && !line.contains("RestServer") && !line.contains("Config:"))
                .toArray(String[]::new);
        int from = Math.max(0, lines.length - 80);
        return "---- last Connect worker log lines ----\n"
                + String.join("\n", Arrays.copyOfRange(lines, from, lines.length));
    }

    // ===================================================================== kafka helpers

    protected static String topic(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    protected static void createTopic(KafkaContainer cluster, String name, int partitions) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(Collections.singleton(new NewTopic(name, partitions, (short) 1))).all().get();
        }
    }

    protected static void produce(KafkaContainer cluster, List<ProducerRecord<byte[], byte[]>> records) throws Exception {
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
    protected static List<ConsumerRecord<byte[], byte[]>> consume(KafkaContainer cluster, String topic, int expected)
            throws InterruptedException {
        return consume(cluster, topic, expected, false);
    }

    /** Like {@link #consume(KafkaContainer, String, int)}; with readCommitted, records of aborted transactions are skipped. */
    protected static List<ConsumerRecord<byte[], byte[]>> consume(KafkaContainer cluster, String topic, int expected,
                                                                  boolean readCommitted) throws InterruptedException {
        Properties props = new Properties();
        if (readCommitted) {
            props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Reading must never make the broker auto-create the topic with default settings
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");

        List<ConsumerRecord<byte[], byte[]>> received = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = waitForPartitions(consumer, topic);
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
    protected static List<ConsumerRecord<byte[], byte[]>> consumeAvailable(KafkaContainer cluster, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        List<ConsumerRecord<byte[], byte[]>> received = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = waitForPartitions(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long until = System.currentTimeMillis() + SETTLE_TIME.toMillis();
            while (System.currentTimeMillis() < until) {
                consumer.poll(Duration.ofMillis(500)).forEach(received::add);
            }
        }
        return received;
    }

    /** The topic's partitions, waiting until it exists (the connector may still be creating it). */
    private static List<TopicPartition> waitForPartitions(KafkaConsumer<byte[], byte[]> consumer, String topic) {
        long deadline = System.currentTimeMillis() + DELIVERY_TIMEOUT.toMillis();
        while (true) {
            List<PartitionInfo> infos = consumer.partitionsFor(topic, Duration.ofSeconds(10));
            if (infos != null && !infos.isEmpty()) {
                List<TopicPartition> partitions = new ArrayList<>();
                for (PartitionInfo info : infos) {
                    partitions.add(new TopicPartition(topic, info.partition()));
                }
                return partitions;
            }
            if (System.currentTimeMillis() > deadline) {
                fail("topic " + topic + " was never created\n" + connectLogs());
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    protected static List<ProducerRecord<byte[], byte[]>> numbered(String topic, int partitions, int from, int to) {
        List<ProducerRecord<byte[], byte[]>> records = new ArrayList<>();
        for (int i = from; i < to; i++) {
            records.add(new ProducerRecord<>(topic, i % partitions, bytes("key-" + i), bytes("value-" + i)));
        }
        return records;
    }

    protected static void assertNoLossOrDuplicates(List<ProducerRecord<byte[], byte[]>> sent,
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

    protected static Set<String> keysOf(List<ProducerRecord<byte[], byte[]>> records) {
        return records.stream().map(r -> str(r.key())).collect(Collectors.toSet());
    }

    protected static Set<String> keysOfReceived(List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().map(r -> str(r.key())).collect(Collectors.toSet());
    }

    protected static List<String> headerList(Iterable<Header> headers) {
        List<String> list = new ArrayList<>();
        for (Header header : headers) {
            list.add(header.key() + "=" + (header.value() == null ? "null" : Arrays.toString(header.value())));
        }
        return list;
    }

    protected static String sample(Set<String> values) {
        return values.stream().sorted().limit(5).collect(Collectors.toList()).toString();
    }

    protected static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    protected static String str(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    // ===================================================================== topic management helpers

    /** Connector config without topic selection; the caller adds topics / topics.regex and the rest. */
    protected String createConnectorWith(int tasks, Map<String, String> settings) {
        String name = "replicator-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", String.valueOf(tasks));
        config.put("source.bootstrap.servers", "source:19092");
        config.put("source.group.id", name);
        config.put("poll.timeout.ms", "500");
        config.put("key.converter", BYTE_ARRAY_CONVERTER);
        config.put("value.converter", BYTE_ARRAY_CONVERTER);
        config.put("header.converter", BYTE_ARRAY_CONVERTER);
        config.putAll(settings);
        connect.createConnector(name, config);
        connectorsToDelete.add(name);
        return name;
    }

    protected static String uniqueId() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    protected static Admin admin(KafkaContainer cluster) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        return Admin.create(props);
    }

    protected static void createTopic(KafkaContainer cluster, String name, int partitions, Map<String, String> configs)
            throws Exception {
        try (Admin admin = admin(cluster)) {
            admin.createTopics(Collections.singleton(new NewTopic(name, partitions, (short) 1).configs(configs))).all().get();
        }
    }

    protected static boolean topicExists(KafkaContainer cluster, String topic) throws Exception {
        try (Admin admin = admin(cluster)) {
            return admin.listTopics().names().get().contains(topic);
        }
    }

    protected static int partitionCount(KafkaContainer cluster, String topic) throws Exception {
        try (Admin admin = admin(cluster)) {
            return admin.describeTopics(Collections.singleton(topic)).allTopicNames().get().get(topic).partitions().size();
        }
    }

    protected static String topicConfig(KafkaContainer cluster, String topic, String key) throws Exception {
        try (Admin admin = admin(cluster)) {
            org.apache.kafka.common.config.ConfigResource resource =
                    new org.apache.kafka.common.config.ConfigResource(org.apache.kafka.common.config.ConfigResource.Type.TOPIC, topic);
            org.apache.kafka.clients.admin.ConfigEntry entry =
                    admin.describeConfigs(Collections.singleton(resource)).all().get().get(resource).get(key);
            return entry == null ? null : entry.value();
        }
    }

    protected static void setTopicConfig(KafkaContainer cluster, String topic, String key, String value) throws Exception {
        try (Admin admin = admin(cluster)) {
            org.apache.kafka.common.config.ConfigResource resource =
                    new org.apache.kafka.common.config.ConfigResource(org.apache.kafka.common.config.ConfigResource.Type.TOPIC, topic);
            org.apache.kafka.clients.admin.AlterConfigOp op = new org.apache.kafka.clients.admin.AlterConfigOp(
                    new org.apache.kafka.clients.admin.ConfigEntry(key, value), org.apache.kafka.clients.admin.AlterConfigOp.OpType.SET);
            admin.incrementalAlterConfigs(Collections.singletonMap(resource, Collections.singletonList(op))).all().get();
        }
    }

    protected static void increasePartitions(KafkaContainer cluster, String topic, int total) throws Exception {
        try (Admin admin = admin(cluster)) {
            admin.createPartitions(Collections.singletonMap(topic,
                    org.apache.kafka.clients.admin.NewPartitions.increaseTo(total))).all().get();
        }
    }

    @FunctionalInterface
    protected interface Condition {
        boolean holds() throws Exception;
    }

    /** Waits until {@code condition} holds, failing with {@code description} and the Connect log otherwise. */
    protected static void await(String description, Duration timeout, Condition condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.holds()) {
                return;
            }
            Thread.sleep(500);
        }
        fail("timed out after " + timeout.getSeconds() + "s waiting for: " + description + "\n" + connectLogs());
    }
}
