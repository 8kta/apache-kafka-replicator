package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Scenario 22: each cluster has its own Schema Registry; the connector registers the schemas in the target
 * registry and rewrites the schema IDs in the records.
 */
class SchemaRegistryIT extends ReplicatorItSupport {

    private static final String REGISTRY_IMAGE = System.getProperty("schema.registry.image", "confluentinc/cp-schema-registry:7.6.1");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final GenericContainer<?> SOURCE_REGISTRY = registry("source-registry", "source:19092");
    private static final GenericContainer<?> TARGET_REGISTRY = registry("target-registry", "target:19092");

    private static GenericContainer<?> registry(String alias, String kafka) {
        return new GenericContainer<>(REGISTRY_IMAGE)
                .withNetwork(NETWORK)
                .withNetworkAliases(alias)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", alias)
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://" + kafka)
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC", "_schemas")
                .withExposedPorts(8081)
                .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200))
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    @BeforeAll
    static void startRegistries() {
        SOURCE_REGISTRY.start();
        TARGET_REGISTRY.start();
    }

    @AfterAll
    static void stopRegistries() {
        SOURCE_REGISTRY.stop();
        TARGET_REGISTRY.stop();
    }

    private static String url(GenericContainer<?> registry) {
        return "http://" + registry.getHost() + ":" + registry.getMappedPort(8081);
    }

    private static JsonNode call(GenericContainer<?> registry, String method, String path, Object body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url(registry) + path))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json");
        request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        HttpResponse<String> response = HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), method + " " + path + ": " + response.body());
        return JSON.readTree(response.body());
    }

    private static int register(GenericContainer<?> registry, String subject, String schema, List<Map<String, Object>> refs)
            throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("schema", schema);
        if (refs != null) {
            body.put("references", refs);
        }
        return call(registry, "POST", "/subjects/" + subject + "/versions", body).path("id").asInt();
    }

    private static byte[] wire(int id, String payload) {
        byte[] p = payload.getBytes();
        return ByteBuffer.allocate(5 + p.length).put((byte) 0).putInt(id).put(p).array();
    }

    @Test
    @DisplayName("22. With a registry per cluster, schemas are registered in the target and schema IDs rewritten")
    void schemaIdsTranslated() throws Exception {
        String id = uniqueId();
        String topic = "sr-" + id;
        String target = "dc1." + topic;
        createTopic(SOURCE, topic, 1);

        // Shift the target registry's IDs so they can't match the source's by accident
        for (int i = 0; i < 3; i++) {
            register(TARGET_REGISTRY, "filler-" + id + "-" + i, "{\"type\":\"enum\",\"name\":\"F" + i + "\",\"symbols\":[\"A" + i + "\"]}", null);
        }
        String customer = "{\"type\":\"record\",\"name\":\"Customer" + id.replace("-", "") + "\",\"fields\":[{\"name\":\"n\",\"type\":\"string\"}]}";
        String customerName = "Customer" + id.replace("-", "");
        register(SOURCE_REGISTRY, "customer-" + id, customer, null);
        String order = "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"c\",\"type\":\"" + customerName + "\"}]}";
        Map<String, Object> ref = new HashMap<>();
        ref.put("name", customerName);
        ref.put("subject", "customer-" + id);
        ref.put("version", 1);
        int valueId = register(SOURCE_REGISTRY, topic + "-value", order, List.of(ref));
        int keyId = register(SOURCE_REGISTRY, topic + "-key", "\"string\"", null);

        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            sent.add(new ProducerRecord<>(topic, 0, wire(keyId, "key-" + i), wire(valueId, "payload-" + i)));
        }
        sent.add(new ProducerRecord<>(topic, 0, bytes("plain-key"), bytes("plain value")));
        produce(SOURCE, sent);

        Map<String, String> settings = new HashMap<>();
        settings.put("topics", topic);
        settings.put("topic.rename.format", "dc1.${topic}");
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("schema.registry.source.url", "http://source-registry:8081");
        settings.put("schema.registry.target.url", "http://target-registry:8081");
        waitForRunning(createConnectorWith(1, settings), 1);

        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, sent.size());
        assertEquals(sent.size(), received.size());
        int targetValueId = ByteBuffer.wrap(received.get(0).value(), 1, 4).getInt();
        int targetKeyId = ByteBuffer.wrap(received.get(0).key(), 1, 4).getInt();
        assertNotEquals(valueId, targetValueId, "IDs differ between the registries");
        for (int i = 0; i < 20; i++) {
            byte[] value = received.get(i).value();
            assertEquals(0, value[0]);
            assertEquals(targetValueId, ByteBuffer.wrap(value, 1, 4).getInt());
            assertEquals("payload-" + i, new String(value, 5, value.length - 5), "payload unchanged");
            assertEquals(targetKeyId, ByteBuffer.wrap(received.get(i).key(), 1, 4).getInt());
        }
        assertArrayEquals(bytes("plain value"), received.get(20).value(), "non-registry data copied unchanged");

        JsonNode registered = call(TARGET_REGISTRY, "GET", "/schemas/ids/" + targetValueId, null);
        assertEquals(JSON.readTree(order), JSON.readTree(registered.path("schema").asText()));
        assertEquals("customer-" + id, registered.path("references").get(0).path("subject").asText());
        JsonNode subjects = call(TARGET_REGISTRY, "GET", "/schemas/ids/" + targetValueId + "/versions", null);
        assertEquals(target + "-value", subjects.get(0).path("subject").asText());
        JsonNode keySubjects = call(TARGET_REGISTRY, "GET", "/schemas/ids/" + targetKeyId + "/versions", null);
        assertTrue(keySubjects.toString().contains(target + "-key"), keySubjects.toString());
        JsonNode referenced = call(TARGET_REGISTRY, "GET", "/subjects/customer-" + id + "/versions/latest", null);
        assertEquals(JSON.readTree(customer), JSON.readTree(referenced.path("schema").asText()));
        System.out.printf("[SchemaRegistryIT] value schema %d -> %d, key schema %d -> %d%n", valueId, targetValueId, keyId, targetKeyId);
    }
}
