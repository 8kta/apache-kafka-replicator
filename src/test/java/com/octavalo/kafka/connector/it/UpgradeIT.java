package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Scenario 7: upgrading a running deployment from the original connector (commit 9a250b8 on main, kept as
 * src/test/resources/upgrade/kafka-connector-1.0.0-9a250b8.jar) to the current build.
 *
 * Like a real upgrade, a Connect worker with the old jar runs the connectors and is stopped; a worker with the
 * new jar then joins the same Connect cluster (same group and internal topics) and takes over the stored
 * connector configs and offsets.
 */
class UpgradeIT extends ReplicatorItSupport {

    private static final String OLD_JAR = "/upgrade/kafka-connector-1.0.0-9a250b8.jar";

    private static Path oldJar() throws URISyntaxException {
        return Paths.get(UpgradeIT.class.getResource(OLD_JAR).toURI());
    }

    /** The settings the original version understood. */
    private static Map<String, String> legacyConfig(String name, String source, String target) {
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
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

    private static List<String> keys(List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().map(r -> new String(r.key())).collect(Collectors.toList());
    }

    @Test
    @DisplayName("7. Upgrading from the original version resumes from its stored offsets without losing records")
    void upgradeFromOriginalVersion() throws Exception {
        String id = uniqueId();
        String group = "upgrade-" + id, storage = "_upgrade-" + id;

        // One single-partition and one 3-partition topic, each with its own connector
        String single = "upg-single-" + id, multi = "upg-multi-" + id;
        createTopic(SOURCE, single, 1);
        createTopic(TARGET, single + "-copy", 1);
        createTopic(SOURCE, multi, 3);
        createTopic(TARGET, multi + "-copy", 3);

        // ---- old version
        GenericContainer<?> oldWorker = newConnectWorker(oldJar(), "connect-old-" + id, group, storage);
        oldWorker.start();
        ConnectRestClient oldConnect = restClient(oldWorker);
        String singleConnector = "upg-single-" + id, multiConnector = "upg-multi-" + id;
        oldConnect.createConnector(singleConnector, legacyConfig(singleConnector, single, single + "-copy"));
        oldConnect.createConnector(multiConnector, legacyConfig(multiConnector, multi, multi + "-copy"));
        waitForRunning(oldConnect, oldWorker, singleConnector, 1);
        waitForRunning(oldConnect, oldWorker, multiConnector, 1);

        List<ProducerRecord<byte[], byte[]>> singleA = numbered(single, 1, 0, 50);
        List<ProducerRecord<byte[], byte[]>> multiA = numbered(multi, 3, 0, 300);
        produce(SOURCE, singleA);
        produce(SOURCE, multiA);
        consume(TARGET, single + "-copy", singleA.size());
        consume(TARGET, multi + "-copy", multiA.size());
        Thread.sleep(4000); // offset.flush.interval.ms=1000: make sure the old version stored its offsets
        oldWorker.stop();

        // ---- new version joins the same Connect cluster and takes over
        GenericContainer<?> newWorker = newConnectWorker(connectorJar(), "connect-new-" + id, group, storage);
        try {
            newWorker.start();
            ConnectRestClient newConnect = restClient(newWorker);
            waitForRunning(newConnect, newWorker, singleConnector, 1);
            waitForRunning(newConnect, newWorker, multiConnector, 1);

            List<ProducerRecord<byte[], byte[]>> singleB = numbered(single, 1, 50, 100);
            List<ProducerRecord<byte[], byte[]>> multiB = numbered(multi, 3, 300, 600);
            produce(SOURCE, singleB);
            produce(SOURCE, multiB);

            // Single partition: the old version's offset fully describes its progress, so nothing is re-copied
            List<ProducerRecord<byte[], byte[]>> singleAll = new ArrayList<>(singleA);
            singleAll.addAll(singleB);
            assertNoLossOrDuplicates(singleAll, consume(TARGET, single + "-copy", singleAll.size()));

            // Several partitions: the old version kept only the offset of the last partition it read (BUG-1),
            // so the other partitions start over. Nothing may be lost, and the partition it remembered must
            // resume exactly.
            List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, multi + "-copy", multiA.size() + multiB.size());
            Set<String> expected = new HashSet<>();
            multiA.forEach(r -> expected.add(new String(r.key())));
            multiB.forEach(r -> expected.add(new String(r.key())));
            Set<String> missing = new HashSet<>(expected);
            missing.removeAll(keys(received));
            assertTrue(missing.isEmpty(), missing.size() + " records lost after the upgrade");

            int partitionsResumedExactly = 0;
            for (int partition = 0; partition < 3; partition++) {
                final int p = partition;
                List<String> inPartition = keys(received.stream().filter(r -> r.partition() == p).collect(Collectors.toList()));
                if (inPartition.size() == new HashSet<>(inPartition).size()) {
                    partitionsResumedExactly++;
                }
            }
            long duplicates = received.size() - new HashSet<>(keys(received)).size();
            System.out.printf("[UpgradeIT] 3-partition topic: %d of %d records re-copied after the upgrade, "
                    + "%d of 3 partitions resumed exactly%n", duplicates, multiA.size(), partitionsResumedExactly);
            assertTrue(partitionsResumedExactly >= 1,
                    "the partition whose offset the old version stored should resume without duplicates");
            for (ConsumerRecord<byte[], byte[]> record : received) {
                int n = Integer.parseInt(new String(record.key()).substring("key-".length()));
                if (n >= 300) {
                    assertEquals(1, keys(received).stream().filter(k -> k.equals("key-" + n)).count(),
                            "records produced after the upgrade must be copied exactly once");
                }
            }

            JsonNode status = newConnect.status(multiConnector);
            assertEquals("RUNNING", status.path("tasks").get(0).path("state").asText(), status.toString());
        } finally {
            newWorker.stop();
        }
    }
}
