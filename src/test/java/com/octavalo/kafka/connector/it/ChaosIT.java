package com.octavalo.kafka.connector.it;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ContainerNetwork;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Scenarios 23-26: broker crashes and network partitions while records are being replicated.
 *
 * These tests break their clusters, so they get their own: two single-broker clusters ("chaos-source",
 * "chaos-target") and a Connect worker storing its state in chaos-target. A restarted container gets new host
 * ports, so all reading and writing goes through the Kafka CLI inside the brokers. A record counts as lost only
 * if it is in the source topic at the end but not in the target topic: records the test producer itself failed
 * to write during a failure don't count.
 */
class ChaosIT extends ReplicatorItSupport {

    private static final Network CHAOS = Network.newNetwork();
    private static final GenericContainer<?> CHAOS_SOURCE = broker("chaos-source");
    private static final GenericContainer<?> CHAOS_TARGET = broker("chaos-target");
    /** A plain worker, and one with exactly.once.source.support=enabled, each its own Connect cluster. */
    private static GenericContainer<?> worker;
    private static GenericContainer<?> eosWorker;
    private static ConnectRestClient client;
    private static ConnectRestClient eosClient;
    private static final DockerClient DOCKER = DockerClientFactory.instance().client();

    private static GenericContainer<?> broker(String alias) {
        return new GenericContainer<>(IMAGE)
                .withNetwork(CHAOS)
                .withNetworkAliases(alias)
                .withEnv("CLUSTER_ID", Uuid.randomUuid().toString())
                .withEnv("KAFKA_NODE_ID", "1")
                .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                .withEnv("KAFKA_LISTENERS", "PLAINTEXT://0.0.0.0:9092,CONTROLLER://localhost:9093")
                .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://" + alias + ":9092")
                .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
                .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withEnv("KAFKA_LOG_DIRS", "/tmp/chaos-logs")
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(2));
    }

    @BeforeAll
    static void startChaosClusters() {
        CHAOS_SOURCE.start();
        CHAOS_TARGET.start();
        // When the cluster holding Connect's state is gone, the worker rejoins its group as a new member, and
        // Connect waits scheduled.rebalance.max.delay.ms (default 5 min) before reassigning the old member's work
        String fastRecovery = "scheduled.rebalance.max.delay.ms=10000";
        worker = newConnectWorker(CHAOS, "chaos-target:9092", connectorJar(), "chaos-connect", "chaos", "_chaos",
                fastRecovery);
        eosWorker = newConnectWorker(CHAOS, "chaos-target:9092", connectorJar(), "chaos-eos-connect", "chaos-eos",
                "_chaos-eos", "exactly.once.source.support=enabled", fastRecovery);
        worker.start();
        eosWorker.start();
        client = restClient(worker);
        eosClient = restClient(eosWorker);
    }

    @AfterAll
    static void stopChaosClusters() {
        if (worker != null) {
            worker.stop();
        }
        if (eosWorker != null) {
            eosWorker.stop();
        }
        CHAOS_SOURCE.stop();
        CHAOS_TARGET.stop();
    }

    // ===================================================================== helpers

    private static String cli(GenericContainer<?> broker, String command) throws Exception {
        Container.ExecResult result = broker.execInContainer("bash", "-c", command);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException(command + " failed:\n" + result.getStdout() + result.getStderr());
        }
        return result.getStdout();
    }

    private static void createChaosTopic(GenericContainer<?> broker, String topic, int partitions) throws Exception {
        cli(broker, "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic " + topic
                + " --partitions " + partitions + " --replication-factor 1");
    }

    /**
     * Writes key-from..key-(to-1) at roughly {@code perSecond} records per second, in the background. Errors
     * (e.g. while the broker is down) are tolerated: the producer retries for a while, then gives up on a record.
     */
    private static CompletableFuture<Void> produceInBackground(String topic, int from, int to, int perSecond) {
        int batch = Math.max(1, perSecond / 10);
        String script = "i=" + from + "; while [ $i -lt " + to + " ]; do "
                + "end=$((i+" + batch + ")); [ $end -gt " + to + " ] && end=" + to + "; "
                + "while [ $i -lt $end ]; do echo \"key-$i:value-$i\"; i=$((i+1)); done; sleep 0.1; done | "
                + "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic " + topic
                + " --property parse.key=true --property key.separator=: "
                + "--producer-property delivery.timeout.ms=120000 --producer-property retries=2147483647 "
                + "--producer-property acks=all 2>/dev/null || true";
        return CompletableFuture.runAsync(() -> {
            try {
                CHAOS_SOURCE.execInContainer("bash", "-c", script);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    /** Keys of every record in the topic. */
    private static List<String> keys(GenericContainer<?> broker, String topic, boolean readCommitted) throws Exception {
        String output = cli(broker, "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "
                + topic + " --from-beginning --timeout-ms 15000 --property print.key=true --property key.separator=: "
                + (readCommitted ? "--isolation-level read_committed " : "") + "2>/dev/null || true");
        List<String> keys = new ArrayList<>();
        for (String line : output.split("\n")) {
            int colon = line.indexOf(':');
            if (line.startsWith("key-") && colon > 0) {
                keys.add(line.substring(0, colon));
            }
        }
        return keys;
    }

    private static long endOffsetSum(GenericContainer<?> broker, String topic) throws Exception {
        String output = cli(broker, "/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic " + topic
                + " 2>/dev/null || true");
        long sum = 0;
        for (String line : output.split("\n")) {
            String[] parts = line.trim().split(":");
            if (parts.length == 3) {
                sum += Long.parseLong(parts[2]);
            }
        }
        return sum;
    }

    private String startReplication(String topic, Map<String, String> extra) throws Exception {
        return startReplication(client, worker, topic, extra);
    }

    private String startReplication(ConnectRestClient client, GenericContainer<?> worker, String topic,
                                    Map<String, String> extra) throws Exception {
        String name = "chaos-" + uniqueId();
        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("tasks.max", "2");
        settings.put("source.bootstrap.servers", "chaos-source:9092");
        settings.put("source.group.id", name);
        settings.put("topics", topic);
        settings.put("target.bootstrap.servers", "chaos-target:9092");
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", BYTE_ARRAY_CONVERTER);
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);
        settings.putAll(extra);
        client.createConnector(name, settings);
        waitForRunning(client, worker, name, 2);
        return name;
    }

    private static void crashAndRestart(GenericContainer<?> broker, Duration down) throws Exception {
        DOCKER.killContainerCmd(broker.getContainerId()).exec();     // like kill -9 / power loss
        Thread.sleep(down.toMillis());
        DOCKER.startContainerCmd(broker.getContainerId()).exec();
        await(broker.getNetworkAliases().get(0) + " back", Duration.ofMinutes(2), () -> {
            try {
                cli(broker, "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list");
                return true;
            } catch (Exception e) {
                return false;
            }
        });
    }

    private static void partition(GenericContainer<?> container, Duration duration) throws Exception {
        String alias = container.getNetworkAliases().get(container.getNetworkAliases().size() - 1);
        DOCKER.disconnectFromNetworkCmd().withNetworkId(CHAOS.getId()).withContainerId(container.getContainerId())
                .withForce(true).exec();
        Thread.sleep(duration.toMillis());
        DOCKER.connectToNetworkCmd().withNetworkId(CHAOS.getId()).withContainerId(container.getContainerId())
                .withContainerNetwork(new ContainerNetwork().withAliases(alias)).exec();
    }

    /**
     * Waits until the target holds at least as many records as the source, then compares keys. Returns the
     * number of duplicates; fails on any loss.
     */
    private static long assertNothingLost(String topic, boolean readCommitted, Duration timeout) throws Exception {
        long sourceCount = endOffsetSum(CHAOS_SOURCE, topic);
        try {
            await("target caught up with " + sourceCount + " source records", timeout,
                    () -> endOffsetSum(CHAOS_TARGET, topic) >= sourceCount);
        } catch (AssertionError e) {
            String errors = worker.getLogs().lines().filter(l -> l.contains(" ERROR ") || l.contains("Exception:"))
                    .limit(30).collect(Collectors.joining("\n"));
            try {
                java.nio.file.Files.writeString(java.nio.file.Paths.get("target", "chaos-worker-" + topic + ".log"), worker.getLogs());
            } catch (java.io.IOException ignored) {
                // diagnostics only
            }
            fail(e.getMessage() + " (target has " + endOffsetSum(CHAOS_TARGET, topic) + ")\nconnectors: "
                    + client.connectorNames().stream().map(n -> n + "=" + client.status(n)).collect(Collectors.joining("\n"))
                    + "\nworker errors:\n" + errors);
        }
        Set<String> source = new HashSet<>(keys(CHAOS_SOURCE, topic, false));
        List<String> target = keys(CHAOS_TARGET, topic, readCommitted);
        Set<String> missing = new HashSet<>(source);
        missing.removeAll(target);
        assertTrue(missing.isEmpty(), missing.size() + " of " + source.size() + " records lost, e.g. " + sample(missing));
        Map<String, Long> counts = target.stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        long duplicates = target.size() - counts.size();
        System.out.printf("[ChaosIT] %s: %d records in the source, %d in the target, %d duplicates%n",
                topic, source.size(), target.size(), duplicates);
        return duplicates;
    }

    // ===================================================================== scenarios

    @Test
    @DisplayName("23. The source broker crashes and restarts mid-stream: nothing is lost")
    void sourceBrokerCrash() throws Exception {
        String topic = "crash-src-" + uniqueId();
        createChaosTopic(CHAOS_SOURCE, topic, 4);
        createChaosTopic(CHAOS_TARGET, topic, 4);
        CompletableFuture<Void> producer = produceInBackground(topic, 0, 6000, 400);
        String name = startReplication(topic, Map.of());
        Thread.sleep(4000);
        crashAndRestart(CHAOS_SOURCE, Duration.ofSeconds(10));
        producer.get(); // the in-container producer died with the broker
        // Records written after the restart must be replicated too
        produceInBackground(topic, 100_000, 102_000, 1000).get();
        assertNothingLost(topic, false, Duration.ofMinutes(3));
        assertTrue(allTasksIn(client.status(name), "RUNNING"), "tasks recover by themselves: " + client.status(name));
        client.deleteConnector(name);
    }

    @Test
    @DisplayName("24. The target broker (which also holds Connect's state) crashes and restarts: nothing is lost")
    void targetBrokerCrash() throws Exception {
        String topic = "crash-tgt-" + uniqueId();
        createChaosTopic(CHAOS_SOURCE, topic, 4);
        createChaosTopic(CHAOS_TARGET, topic, 4);
        CompletableFuture<Void> producer = produceInBackground(topic, 0, 6000, 400);
        String name = startReplication(topic, Map.of());
        Thread.sleep(4000);
        crashAndRestart(CHAOS_TARGET, Duration.ofSeconds(10));
        producer.get();
        assertNothingLost(topic, false, Duration.ofMinutes(3));
        await("tasks RUNNING again", Duration.ofMinutes(2), () -> allTasksIn(client.status(name), "RUNNING"));
        client.deleteConnector(name);
    }

    @Test
    @DisplayName("25. A network partition cuts the Connect worker off from the source for 30 s: nothing is lost")
    void networkPartitionFromSource() throws Exception {
        String topic = "partition-" + uniqueId();
        createChaosTopic(CHAOS_SOURCE, topic, 4);
        createChaosTopic(CHAOS_TARGET, topic, 4);
        CompletableFuture<Void> producer = produceInBackground(topic, 0, 8000, 400);
        String name = startReplication(topic, Map.of());
        Thread.sleep(4000);
        // The source broker leaves the network: the worker can't reach it, the in-container producer still can
        partition(CHAOS_SOURCE, Duration.ofSeconds(30));
        producer.get();
        assertNothingLost(topic, false, Duration.ofMinutes(3));
        await("tasks RUNNING again", Duration.ofMinutes(2), () -> allTasksIn(client.status(name), "RUNNING"));
        client.deleteConnector(name);
    }

    @Test
    @DisplayName("26. Exactly-once: the target broker crashes mid-stream, and read_committed consumers see every record once")
    void exactlyOnceThroughTargetCrash() throws Exception {
        String topic = "crash-eos-" + uniqueId();
        createChaosTopic(CHAOS_SOURCE, topic, 4);
        createChaosTopic(CHAOS_TARGET, topic, 4);
        CompletableFuture<Void> producer = produceInBackground(topic, 0, 6000, 400);
        String name = startReplication(eosClient, eosWorker, topic,
                Map.of("exactly.once.support", "required", "max.poll.records", "50"));
        Thread.sleep(4000);
        crashAndRestart(CHAOS_TARGET, Duration.ofSeconds(10));
        producer.get();
        long duplicates = assertNothingLost(topic, true, Duration.ofMinutes(4));
        assertEquals(0, duplicates, "exactly-once must not duplicate committed records");
        eosClient.deleteConnector(name);
    }
}
