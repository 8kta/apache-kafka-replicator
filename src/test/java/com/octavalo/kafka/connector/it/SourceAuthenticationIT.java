package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Scenario 6: a source cluster that requires SASL/PLAIN authentication.
 *
 * The broker has a SASL_PLAINTEXT listener ({@code secure:9093}) for the replicator, and a PLAINTEXT listener
 * on localhost inside the container that the test uses to create topics and produce data with the Kafka CLI.
 */
class SourceAuthenticationIT extends ReplicatorItSupport {

    private static final String USER = "replicator";
    private static final String PASSWORD = "replicator-secret";

    private static final GenericContainer<?> SECURE_SOURCE = new GenericContainer<>(IMAGE)
            .withNetwork(NETWORK)
            .withNetworkAliases("secure")
            .withEnv("CLUSTER_ID", Uuid.randomUuid().toString())
            .withEnv("KAFKA_NODE_ID", "1")
            .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
            .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9095")
            .withEnv("KAFKA_LISTENERS", "SASL_PLAINTEXT://0.0.0.0:9093,PLAINTEXT://localhost:9094,CONTROLLER://localhost:9095")
            .withEnv("KAFKA_ADVERTISED_LISTENERS", "SASL_PLAINTEXT://secure:9093,PLAINTEXT://localhost:9094")
            .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT")
            .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
            .withEnv("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
            // The image requires a JAAS file (via KAFKA_OPTS) when a SASL listener is configured; it lists
            // the users the broker accepts
            .withCopyToContainer(Transferable.of(String.join("\n",
                    "KafkaServer {",
                    "  org.apache.kafka.common.security.plain.PlainLoginModule required",
                    "  username=\"admin\" password=\"admin-secret\"",
                    "  user_admin=\"admin-secret\"",
                    "  user_" + USER + "=\"" + PASSWORD + "\";",
                    "};")), "/tmp/kafka_server_jaas.conf")
            .withEnv("KAFKA_OPTS", "-Djava.security.auth.login.config=/tmp/kafka_server_jaas.conf")
            .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
            .withStartupTimeout(Duration.ofMinutes(2));

    @BeforeAll
    static void startSecureSource() {
        SECURE_SOURCE.start();
    }

    @AfterAll
    static void stopSecureSource() {
        SECURE_SOURCE.stop();
    }

    private static void kafkaCli(String command) throws Exception {
        Container.ExecResult result = SECURE_SOURCE.execInContainer("bash", "-c", command);
        assertEquals(0, result.getExitCode(), command + "\n" + result.getStdout() + result.getStderr());
    }

    /** Creates a topic on the secure source and writes {@code count} keyed records to it. */
    private static void createAndFill(String topic, int partitions, int count) throws Exception {
        kafkaCli("/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --create --topic " + topic
                + " --partitions " + partitions + " --replication-factor 1");
        kafkaCli("for i in $(seq 0 " + (count - 1) + "); do echo \"key-$i:value-$i\"; done | "
                + "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9094 --topic " + topic
                + " --property parse.key=true --property key.separator=:");
    }

    private static Map<String, String> saslSettings(String topic, String password) {
        Map<String, String> settings = new HashMap<>();
        settings.put("source.bootstrap.servers", "secure:9093");
        settings.put("source.security.protocol", "SASL_PLAINTEXT");
        settings.put("source.sasl.mechanism", "PLAIN");
        settings.put("source.sasl.username", USER);
        settings.put("source.sasl.password", password);
        settings.put("topics", topic);
        return settings;
    }

    @Test
    @DisplayName("6a. With the right SASL/PLAIN credentials records are replicated")
    void correctCredentialsReplicate() throws Exception {
        String topic = "sasl-ok-" + uniqueId();
        createAndFill(topic, 2, 20);
        createTopic(TARGET, topic, 2);

        String name = createConnectorWith(1, saslSettings(topic, PASSWORD));
        waitForRunning(name, 1);

        assertEquals(20, consume(TARGET, topic, 20).size());
    }

    @Test
    @DisplayName("6b. A wrong password fails the task with an authentication error instead of retrying forever")
    void wrongPasswordFailsTask() throws Exception {
        String topic = "sasl-bad-" + uniqueId();
        createAndFill(topic, 1, 5);
        createTopic(TARGET, topic, 1);

        String name = createConnectorWith(1, saslSettings(topic, "wrong-password"));

        JsonNode failed = waitForFailedTask(name, Duration.ofSeconds(60));
        assertNotNull(failed, "task never reached FAILED; status: " + connect.status(name) + "\n" + connectLogs());
        String trace = failed.path("trace").asText();
        assertTrue(trace.contains("Authentication failed"), trace);
        assertFalse(trace.contains("RetriableException"), "authentication errors must not be retried:\n" + trace);
    }

    @Test
    @DisplayName("6c. With topic management on, a wrong password fails the connector itself at start")
    void wrongPasswordFailsConnectorWithTopicManagement() throws Exception {
        String topic = "sasl-bad-admin-" + uniqueId();
        createAndFill(topic, 1, 5);

        Map<String, String> settings = saslSettings(topic, "wrong-password");
        settings.put("target.bootstrap.servers", "target:19092");
        String name = createConnectorWith(1, settings);

        JsonNode[] status = new JsonNode[1];
        await("connector FAILED", Duration.ofSeconds(90), () -> {
            status[0] = connect.status(name);
            return status[0] != null && "FAILED".equals(status[0].path("connector").path("state").asText());
        });
        String trace = status[0].path("connector").path("trace").asText();
        assertTrue(trace.contains("Authentication failed"), trace);
        assertFalse(topicExists(TARGET, topic), "nothing should be created on the target");
    }
}
