package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.Transferable;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Scenario 17: the Docker image built from target/docker (Connect worker + plugin + Prometheus endpoint),
 * configured only through environment variables, replicates records and reports them in its metrics.
 */
class DockerImageIT extends ReplicatorItSupport {

    private static GenericContainer<?> worker;
    private static ImageFromDockerfile image;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @BeforeAll
    static void startImage() {
        Path context = Paths.get(System.getProperty("docker.context", "target/docker"));
        assertTrue(Files.isRegularFile(context.resolve("Dockerfile")), "run mvn package first: " + context);
        // Same Kafka version as the test clusters (-Dit.kafka.image)
        image = new ImageFromDockerfile("kafka-replicator-it", true).withFileFromPath(".", context)
                .withBuildArg("KAFKA_IMAGE", IMAGE);
        worker = new GenericContainer<>(image)
                .withNetwork(NETWORK)
                .withNetworkAliases("connect-image")
                .withEnv("CONNECT_BOOTSTRAP_SERVERS", "target:19092")
                .withEnv("CONNECT_GROUP_ID", "docker-image-it")
                .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("CONNECT_OFFSET_FLUSH_INTERVAL_MS", "1000")
                .withEnv("CONNECT_REST_ADVERTISED_HOST_NAME", "connect-image")
                .withExposedPorts(8083, 9404)
                .waitingFor(Wait.forHttp("/connector-plugins").forPort(8083).forStatusCode(200))
                .withStartupTimeout(Duration.ofMinutes(3));
        worker.start();
    }

    @AfterAll
    static void stopImage() {
        if (worker != null) {
            worker.stop();
        }
    }

    private static String scrape() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(
                URI.create("http://" + worker.getHost() + ":" + worker.getMappedPort(9404) + "/metrics")).build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body();
    }

    /** Sum of every sample of {@code metric} whose labels contain all of {@code labels}. */
    private static double sum(String metrics, String metric, String... labels) {
        double total = 0;
        boolean found = false;
        Matcher m = Pattern.compile("(?m)^" + Pattern.quote(metric) + "\\{([^}]*)\\} (\\S+)$").matcher(metrics);
        outer:
        while (m.find()) {
            for (String label : labels) {
                if (!m.group(1).contains(label)) {
                    continue outer;
                }
            }
            found = true;
            total += Double.parseDouble(m.group(2));
        }
        return found ? total : Double.NaN;
    }

    @Test
    @DisplayName("17. The Docker image replicates records and exposes replication metrics to Prometheus")
    void imageReplicatesAndReportsMetrics() throws Exception {
        String id = uniqueId();
        String topic = "image-" + id;
        String name = "image-" + id;
        createTopic(SOURCE, topic, 3);

        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("tasks.max", "2");
        settings.put("source.bootstrap.servers", "source:19092");
        settings.put("source.group.id", name);
        settings.put("topics", topic);
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", BYTE_ARRAY_CONVERTER);
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);
        ConnectRestClient client = restClient(worker);
        client.createConnector(name, settings);
        waitForRunning(client, worker, name, 2);
        // Counters belong to a task instance; let Connect finish starting the tasks before counting
        Thread.sleep(5000);
        waitForRunning(client, worker, name, 2);

        List<ProducerRecord<byte[], byte[]>> sent = numbered(topic, 3, 0, 300);
        produce(SOURCE, sent);
        assertNoLossOrDuplicates(sent, consume(TARGET, topic, sent.size()));

        String connector = "connector=\"" + name + "\"";
        String[] last = new String[1];
        try {
            await("metrics report all 300 records and no lag", Duration.ofSeconds(60), () -> {
                last[0] = scrape();
                // Latency is averaged over the last minute, so it is checked while the copy is recent
                return sum(last[0], "kafka_replicator_task_records_replicated_total", connector) == 300
                        && sum(last[0], "kafka_replicator_partition_records_lag", connector) == 0
                        && !Double.isNaN(sum(last[0], "kafka_replicator_task_replication_latency_ms_max", connector));
            });
        } catch (AssertionError e) {
            String replicatorLines = last[0] == null ? "(no scrape)" : last[0].lines()
                    .filter(l -> l.contains("replicat")).limit(40).reduce((a, b) -> a + "\n" + b).orElse("(none)");
            String taskLog = worker.getLogs().lines().filter(l -> l.contains(name) && (l.contains("WARN") || l.contains("ERROR")
                    || l.contains("Starting CustomSourceTask") || l.contains("Stopping"))).limit(40)
                    .reduce((a, b) -> a + "\n" + b).orElse("(none)");
            fail(e.getMessage() + "\nreplicator metrics:\n" + replicatorLines + "\nworker log:\n" + taskLog);
        }
        String metrics = last[0];
        for (int p = 0; p < 3; p++) {
            assertEquals(100, sum(metrics, "kafka_replicator_partition_records_replicated_total", connector,
                    "topic=\"" + topic + "\"", "partition=\"" + p + "\""), "partition " + p);
        }
        assertEquals(3, sum(metrics, "kafka_replicator_task_assigned_partitions", connector), "partitions over both tasks");
        assertTrue(sum(metrics, "kafka_replicator_task_bytes_replicated_total", connector) > 0, "bytes");
        double latency = sum(metrics, "kafka_replicator_task_replication_latency_ms_max", connector);
        assertTrue(latency >= 0 && latency < 60_000, "latency max " + latency);
        // Connect's own metrics come through the catch-all rule
        assertTrue(metrics.contains("kafka_connect_"), "Connect worker metrics should be exported too");
        System.out.printf("[DockerImageIT] latency max %.0f ms; sample lines:%n%s%n", latency,
                metrics.lines().filter(l -> l.startsWith("kafka_replicator_task_") && l.contains(name)).limit(12)
                        .reduce((a, b) -> a + "\n" + b).orElse(""));
    }

    @Test
    @DisplayName("17b. Heartbeats: last-heartbeat-age-ms stays low while replication works and grows when it stalls")
    void heartbeatsRevealStalls() throws Exception {
        String id = uniqueId();
        String topic = "idle-" + id;
        String name = "beats-" + id;
        createTopic(SOURCE, topic, 1);

        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("tasks.max", "1");
        settings.put("source.bootstrap.servers", "source:19092");
        settings.put("source.group.id", name);
        settings.put("topics", topic);
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("heartbeats.enable", "true");
        settings.put("heartbeats.interval.ms", "500");
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", BYTE_ARRAY_CONVERTER);
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);
        ConnectRestClient client = restClient(worker);
        client.createConnector(name, settings);
        try {
            waitForRunning(client, worker, name, 1);
            String connector = "connector=\"" + name + "\"";
            String age = "kafka_replicator_task_last_heartbeat_age_ms";
            // The topic is idle, yet the heartbeats show replication is alive
            await("fresh heartbeats on the target", Duration.ofSeconds(60), () -> {
                double value = sum(scrape(), age, connector);
                return !Double.isNaN(value) && value < 3000;
            });
            assertTrue(consumeAvailable(TARGET, "_replicator-heartbeats." + name).size() > 0, "heartbeats copied to the target");

            // The source cluster stops responding: the age keeps growing
            DockerClientFactory.instance().client().pauseContainerCmd(SOURCE.getContainerId()).exec();
            try {
                await("heartbeat age above 10 s while the source is unreachable", Duration.ofSeconds(60),
                        () -> sum(scrape(), age, connector) > 10_000);
            } finally {
                DockerClientFactory.instance().client().unpauseContainerCmd(SOURCE.getContainerId()).exec();
            }
            await("heartbeats fresh again after the source recovered", Duration.ofSeconds(120),
                    () -> sum(scrape(), age, connector) < 3000);
        } finally {
            client.deleteConnector(name);
        }
    }

    /** A worker of the image in dedicated mode: its own Connect cluster, connectors from files. */
    private static GenericContainer<?> dedicatedWorker(String group, Map<String, String> files) {
        GenericContainer<?> container = new GenericContainer<>(image)
                .withNetwork(NETWORK)
                .withEnv("CONNECT_BOOTSTRAP_SERVERS", "target:19092")
                .withEnv("CONNECT_GROUP_ID", group)
                .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1")
                .withEnv("METRICS_PORT", "")
                .withExposedPorts(8083);
        files.forEach((name, content) -> container.withCopyToContainer(Transferable.of(content), "/etc/replicator/connectors/" + name));
        return container;
    }

    @Test
    @DisplayName("17c. Dedicated mode: connectors defined in files are created at startup, with ${env:...} values")
    void dedicatedMode() throws Exception {
        String id = uniqueId();
        String first = "dedicated-a-" + id, second = "dedicated-b-" + id;
        createTopic(SOURCE, first, 1);
        createTopic(SOURCE, second, 1);
        produce(SOURCE, numbered(first, 1, 0, 20));
        produce(SOURCE, numbered(second, 1, 0, 30));

        String common = "connector.class=" + CONNECTOR_CLASS + "\n"
                + "source.bootstrap.servers=source:19092\n"
                + "target.bootstrap.servers=target:19092\n"
                + "key.converter=" + BYTE_ARRAY_CONVERTER + "\n"
                + "value.converter=" + BYTE_ARRAY_CONVERTER + "\n"
                + "header.converter=" + BYTE_ARRAY_CONVERTER + "\n";
        Map<String, String> files = new HashMap<>();
        files.put("orders.properties", common + "topics=${env:FIRST_TOPIC}\ntopic.rename.format=${topic}.dedicated\n");
        files.put("payments.json", "{\"name\":\"payments-" + id + "\",\"config\":{"
                + "\"connector.class\":\"" + CONNECTOR_CLASS + "\",\"source.bootstrap.servers\":\"source:19092\","
                + "\"target.bootstrap.servers\":\"target:19092\",\"topics\":\"" + second + "\","
                + "\"topic.rename.format\":\"${topic}.dedicated\",\"tasks.max\":1,"
                + "\"key.converter\":\"" + BYTE_ARRAY_CONVERTER + "\",\"value.converter\":\"" + BYTE_ARRAY_CONVERTER + "\","
                + "\"header.converter\":\"" + BYTE_ARRAY_CONVERTER + "\"}}");
        GenericContainer<?> dedicated = dedicatedWorker("dedicated-" + id, files)
                .withEnv("FIRST_TOPIC", first)
                .waitingFor(Wait.forLogMessage(".*connector 'payments-" + id + "' created.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
        try {
            dedicated.start();
            assertTrue(dedicated.getLogs().contains("connector 'orders' created from orders.properties"), dedicated.getLogs());
            assertNoLossOrDuplicates(numbered(first, 1, 0, 20), consume(TARGET, first + ".dedicated", 20));
            assertNoLossOrDuplicates(numbered(second, 1, 0, 30), consume(TARGET, second + ".dedicated", 30));
            ConnectRestClient client = restClient(dedicated);
            assertEquals("RUNNING", client.status("orders").path("connector").path("state").asText());
        } finally {
            dedicated.stop();
        }
    }

    @Test
    @DisplayName("17d. Dedicated mode: an invalid connector file stops the container with the reason")
    void dedicatedModeRejectsBadConfig() throws Exception {
        String id = uniqueId();
        Map<String, String> files = new HashMap<>();
        files.put("broken.properties", "connector.class=" + CONNECTOR_CLASS + "\nsource.bootstrap.servers=source:19092\n");
        StringBuffer output = new StringBuffer();
        GenericContainer<?> dedicated = dedicatedWorker("dedicated-bad-" + id, files)
                .withLogConsumer(frame -> output.append(frame.getUtf8String()))
                .withStartupCheckStrategy(new org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy()
                        .withTimeout(Duration.ofMinutes(3)));
        try {
            assertThrows(Exception.class, dedicated::start, "the container must exit with an error");
            String logs = output.toString();
            assertTrue(logs.contains("Connector 'broken' from broken.properties was rejected"), logs);
            assertTrue(logs.contains("key.converter must be set"), "Connect's validation message is shown:\n" + logs);
        } finally {
            dedicated.stop();
        }
    }
}
