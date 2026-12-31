package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/** Phase 3 end-to-end tests: the converter check, static partition assignment and exactly-once delivery. */
class DeliveryIT extends ReplicatorItSupport {

    private static Map<String, String> config(String... keyValues) {
        Map<String, String> config = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            config.put(keyValues[i], keyValues[i + 1]);
        }
        return config;
    }

    // ===================================================================== converter check

    @Test
    @DisplayName("14a. A connector with a non-byte-array converter is rejected when it is created")
    void jsonConverterRejected() throws Exception {
        String topic = "conv-" + uniqueId();
        createTopic(SOURCE, topic, 1);

        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("source.bootstrap.servers", "source:19092");
        settings.put("topics", topic);
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);

        JsonNode error = connect.createConnectorExpectingRejection("conv-" + uniqueId(), settings);
        String message = error.path("message").asText();
        assertTrue(message.contains("value.converter"), message);
        assertTrue(message.contains("converter.check=false"), message);
    }

    @Test
    @DisplayName("14b. With converter.check=false the connector is accepted, and the records are re-encoded (why the check exists)")
    void converterCheckCanBeDisabled() throws Exception {
        String topic = "conv-off-" + uniqueId();
        createTopic(SOURCE, topic, 1);
        createTopic(TARGET, topic, 1);
        produce(SOURCE, numbered(topic, 1, 0, 3));

        String name = createConnectorWith(1, config(
                "topics", topic,
                "converter.check", "false",
                "value.converter", "org.apache.kafka.connect.json.JsonConverter"));
        waitForRunning(name, 1);

        List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, topic, 3);
        String value = new String(received.get(0).value());
        assertNotEquals("value-0", value, "JsonConverter should have wrapped the bytes");
        assertTrue(value.contains("schema") || value.contains("payload"), value);
    }

    // ===================================================================== static assignment

    @Test
    @DisplayName("15. Static assignment: fixed partitions per task, exactly once, and added partitions are picked up")
    void staticAssignment() throws Exception {
        String topic = "static-" + uniqueId();
        String target = topic + ".static";
        createTopic(SOURCE, topic, 4);

        String name = createConnectorWith(2, config(
                "topics", topic,
                "partition.assignment", "static",
                "topic.rename.format", "${topic}.static",
                "target.bootstrap.servers", "target:19092",
                "topic.poll.interval.ms", "3000"));
        waitForRunning(name, 2);

        List<ProducerRecord<byte[], byte[]>> sent = numbered(topic, 4, 0, 400);
        produce(SOURCE, sent);
        assertNoLossOrDuplicates(sent, consume(TARGET, target, sent.size()));

        increasePartitions(SOURCE, topic, 6);
        await("target topic expanded to 6 partitions", Duration.ofSeconds(60), () -> partitionCount(TARGET, target) == 6);
        List<ProducerRecord<byte[], byte[]>> toNew = new ArrayList<>();
        for (int i = 400; i < 440; i++) {
            toNew.add(new ProducerRecord<>(topic, 4 + i % 2, ("key-" + i).getBytes(), ("value-" + i).getBytes()));
        }
        produce(SOURCE, toNew);

        List<ProducerRecord<byte[], byte[]>> all = new ArrayList<>(sent);
        all.addAll(toNew);
        assertNoLossOrDuplicates(all, consume(TARGET, target, all.size()));
        waitForRunning(name, 2);
    }

    // ===================================================================== exactly-once

    @Test
    @DisplayName("16. Exactly-once: after the Connect worker is killed mid-stream, every record is still committed exactly once")
    void exactlyOnceSurvivesWorkerCrash() throws Exception {
        String id = uniqueId();
        String topic = "eos-" + id;
        String target = topic + ".eos";
        createTopic(SOURCE, topic, 4);
        // Keep producing during the whole test, so the connector is guaranteed to be mid-stream when killed
        BackgroundProducer producer = new BackgroundProducer(topic, 4);
        producer.start();

        String group = "eos-" + id, storage = "_eos-" + id;
        String[] eosWorker = {"exactly.once.source.support=enabled"};
        GenericContainer<?> first = newConnectWorker(connectorJar(), "connect-eos1-" + id, group, storage, eosWorker);
        first.start();
        ConnectRestClient firstConnect = restClient(first);

        String name = "eos-" + id;
        Map<String, String> settings = new HashMap<>();
        settings.put("connector.class", CONNECTOR_CLASS);
        settings.put("tasks.max", "2");
        settings.put("source.bootstrap.servers", "source:19092");
        settings.put("source.group.id", name);
        settings.put("topics", topic);
        settings.put("topic.rename.format", "${topic}.eos");
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("exactly.once.support", "required");   // implies partition.assignment=static
        settings.put("max.poll.records", "10");             // many small transactions, so the kill lands mid-stream
        settings.put("key.converter", BYTE_ARRAY_CONVERTER);
        settings.put("value.converter", BYTE_ARRAY_CONVERTER);
        settings.put("header.converter", BYTE_ARRAY_CONVERTER);
        firstConnect.createConnector(name, settings);
        waitForRunning(firstConnect, first, name, 2);

        waitForCommitted(target, 3000);
        long producedAtKill = producer.produced();
        DockerClientFactory.instance().client().killContainerCmd(first.getContainerId()).exec(); // like kill -9
        first.stop();
        Thread.sleep(2000);
        int total = producer.stopAndCount();
        assertTrue(total > producedAtKill, "the producer must still have been running when the worker was killed");

        GenericContainer<?> second = newConnectWorker(connectorJar(), "connect-eos2-" + id, group, storage, eosWorker);
        try {
            second.start();
            waitForTasksOn(restClient(second), second, name, 2, "connect-eos2-" + id + ":8083");

            List<ProducerRecord<byte[], byte[]>> sent = numbered(topic, 4, 0, total);
            List<ConsumerRecord<byte[], byte[]>> received = consume(TARGET, target, total, true);
            System.out.printf("[DeliveryIT] worker killed mid-stream (%d records produced at that moment, %d in total)%n",
                    producedAtKill, total);
            assertNoLossOrDuplicates(sent, received);
        } finally {
            second.stop();
        }
    }

    /** Writes key-0, key-1, ... round-robin over the partitions, about 2,000 records per second, until stopped. */
    private static final class BackgroundProducer extends Thread {
        private final String topic;
        private final int partitions;
        private volatile boolean running = true;
        private volatile int produced;

        BackgroundProducer(String topic, int partitions) {
            super("background-producer");
            this.topic = topic;
            this.partitions = partitions;
        }

        @Override
        public void run() {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SOURCE.getBootstrapServers());
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
                int i = 0;
                while (running) {
                    for (int n = 0; n < 20; n++, i++) {
                        producer.send(new ProducerRecord<>(topic, i % partitions, ("key-" + i).getBytes(), ("value-" + i).getBytes()));
                    }
                    producer.flush();
                    produced = i;
                    Thread.sleep(10);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        int produced() {
            return produced;
        }

        int stopAndCount() throws InterruptedException {
            running = false;
            join(30_000);
            return produced;
        }
    }

    /** Waits until at least {@code threshold} committed records are in the topic; returns how many there were. */
    private static long waitForCommitted(String topic, int threshold) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, TARGET.getBootstrapServers());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            await("target topic created", Duration.ofSeconds(60), () -> !consumer.partitionsFor(topic, Duration.ofSeconds(5)).isEmpty());
            List<TopicPartition> partitions = new ArrayList<>();
            consumer.partitionsFor(topic).forEach(info -> partitions.add(new TopicPartition(topic, info.partition())));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long count = 0;
            long deadline = System.currentTimeMillis() + 120_000;
            while (count < threshold && System.currentTimeMillis() < deadline) {
                count += consumer.poll(Duration.ofMillis(200)).count();
            }
            assertTrue(count >= threshold, "only " + count + " records committed within 120 s");
            return count;
        }
    }
}
