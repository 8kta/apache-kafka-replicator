package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;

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
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @BeforeAll
    static void startImage() {
        Path context = Paths.get(System.getProperty("docker.context", "target/docker"));
        assertTrue(Files.isRegularFile(context.resolve("Dockerfile")), "run mvn package first: " + context);
        worker = new GenericContainer<>(new ImageFromDockerfile("kafka-replicator-it", true).withFileFromPath(".", context))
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
            fail(e.getMessage() + "\nreplicator metrics:\n" + replicatorLines);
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
}
