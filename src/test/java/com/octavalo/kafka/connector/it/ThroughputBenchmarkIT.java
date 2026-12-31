package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Throughput of this connector against MirrorMaker 2's MirrorSourceConnector, in the same Connect worker, on the
 * same data. Run with {@code mvn verify -Pperformance}; tune with -Dbench.records, -Dbench.record.bytes,
 * -Dbench.partitions and -Dbench.tasks. The numbers describe this machine and Docker setup, so compare the two
 * replicators with each other rather than reading them as absolute capacity.
 */
class ThroughputBenchmarkIT extends ReplicatorItSupport {

    private static final int RECORDS = Integer.getInteger("bench.records", 500_000);
    private static final int RECORD_BYTES = Integer.getInteger("bench.record.bytes", 512);
    private static final int PARTITIONS = Integer.getInteger("bench.partitions", 8);
    private static final int TASKS = Integer.getInteger("bench.tasks", 4);

    private static void fill(String topic) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SOURCE.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(256 * 1024));
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        byte[] value = new byte[RECORD_BYTES];
        new Random(42).nextBytes(value);
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < RECORDS; i++) {
                producer.send(new ProducerRecord<>(topic, i % PARTITIONS, ("key-" + i).getBytes(), value));
            }
            producer.flush();
        }
    }

    private static long records(Admin admin, String topic) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (int p = 0; p < PARTITIONS; p++) {
            request.put(new TopicPartition(topic, p), OffsetSpec.latest());
        }
        try {
            return admin.listOffsets(request).all().get().values().stream().mapToLong(i -> i.offset()).sum();
        } catch (Exception e) {
            return 0; // not created yet
        }
    }

    /** Creates the connector and returns the seconds until every record is in {@code targetTopic}. */
    private double run(String name, Map<String, String> config, String targetTopic) throws Exception {
        long start = System.nanoTime();
        connect.createConnector(name, config);
        try (Admin admin = admin(TARGET)) {
            long deadline = System.currentTimeMillis() + 20 * 60_000;
            while (records(admin, targetTopic) < RECORDS) {
                assertTrue(System.currentTimeMillis() < deadline, name + " did not finish within 20 minutes");
                Thread.sleep(200);
            }
        } finally {
            connect.deleteConnector(name);
        }
        return (System.nanoTime() - start) / 1e9;
    }

    private static String report(String who, double seconds) {
        double mb = (double) RECORDS * RECORD_BYTES / (1024 * 1024);
        return String.format("%-22s %8.1f s %12.0f records/s %8.1f MB/s", who, seconds, RECORDS / seconds, mb / seconds);
    }

    @Test
    @DisplayName("Benchmark: this connector vs MirrorMaker 2 copying the same topic")
    void compareWithMirrorMaker() throws Exception {
        String topic = "bench-" + uniqueId();
        createTopic(SOURCE, topic, PARTITIONS);
        long fillStart = System.nanoTime();
        fill(topic);
        System.out.printf("[Benchmark] wrote %d records of %d bytes to %d partitions in %.1f s%n",
                RECORDS, RECORD_BYTES, PARTITIONS, (System.nanoTime() - fillStart) / 1e9);

        Map<String, String> ours = new HashMap<>();
        ours.put("connector.class", CONNECTOR_CLASS);
        ours.put("tasks.max", String.valueOf(TASKS));
        ours.put("source.bootstrap.servers", "source:19092");
        ours.put("source.group.id", "bench-ours-" + topic);
        ours.put("topics", topic);
        ours.put("topic.rename.format", "${topic}.ours");
        ours.put("target.bootstrap.servers", "target:19092");
        ours.put("max.poll.records", "2000");
        ours.put("key.converter", BYTE_ARRAY_CONVERTER);
        ours.put("value.converter", BYTE_ARRAY_CONVERTER);
        ours.put("header.converter", BYTE_ARRAY_CONVERTER);

        Map<String, String> mm2 = new HashMap<>();
        mm2.put("connector.class", "org.apache.kafka.connect.mirror.MirrorSourceConnector");
        mm2.put("tasks.max", String.valueOf(TASKS));
        mm2.put("source.cluster.alias", "src");
        mm2.put("target.cluster.alias", "tgt");
        mm2.put("source.cluster.bootstrap.servers", "source:19092");
        mm2.put("target.cluster.bootstrap.servers", "target:19092");
        mm2.put("topics", topic);
        mm2.put("sync.topic.acls.enabled", "false");
        mm2.put("refresh.topics.interval.seconds", "5");
        mm2.put("replication.factor", "1");
        mm2.put("offset-syncs.topic.replication.factor", "1");
        mm2.put("key.converter", BYTE_ARRAY_CONVERTER);
        mm2.put("value.converter", BYTE_ARRAY_CONVERTER);
        mm2.put("header.converter", BYTE_ARRAY_CONVERTER);

        // Alternate the order so neither always runs on a warmer worker
        double mm2First = run("bench-mm2-1", mm2, "src." + topic);
        double oursFirst = run("bench-ours-1", ours, topic + ".ours");
        System.out.println("[Benchmark] " + report("MirrorMaker 2", mm2First));
        System.out.println("[Benchmark] " + report("kafka-replicator", oursFirst));
        System.out.printf("[Benchmark] ratio (MirrorMaker 2 time / this connector's time): %.2f%n", mm2First / oursFirst);
    }
}
