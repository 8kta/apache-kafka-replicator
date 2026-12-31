package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Many topics: topic discovery, target topic creation, replication and offset translation at scale.
 * Run with {@code mvn verify -Pperformance}; -Dscale.topics, -Dscale.partitions and -Dscale.groups tune it.
 */
class ScaleBenchmarkIT extends ReplicatorItSupport {

    private static final int TOPICS = Integer.getInteger("scale.topics", 300);
    private static final int PARTITIONS = Integer.getInteger("scale.partitions", 3);
    private static final int GROUPS = Integer.getInteger("scale.groups", 50);
    private static final int RECORDS_PER_TOPIC = 10;

    private static void createTopics(List<String> names) throws Exception {
        try (Admin admin = admin(SOURCE)) {
            for (int i = 0; i < names.size(); i += 100) {
                List<NewTopic> batch = new ArrayList<>();
                for (String name : names.subList(i, Math.min(names.size(), i + 100))) {
                    batch.add(new NewTopic(name, PARTITIONS, (short) 1));
                }
                admin.createTopics(batch).all().get();
            }
        }
    }

    private static void fill(List<String> topics) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SOURCE.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (String topic : topics) {
                for (int i = 0; i < RECORDS_PER_TOPIC; i++) {
                    producer.send(new ProducerRecord<>(topic, i % PARTITIONS, ("k" + i).getBytes(), ("v" + i).getBytes()));
                }
            }
            producer.flush();
        }
    }

    private static long totalRecords(Admin admin, List<String> topics) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (String topic : topics) {
            for (int p = 0; p < PARTITIONS; p++) {
                request.put(new TopicPartition(topic, p), OffsetSpec.latest());
            }
        }
        try {
            return admin.listOffsets(request).all().get().values().stream().mapToLong(i -> i.offset()).sum();
        } catch (Exception e) {
            return -1; // some target topics don't exist yet
        }
    }

    private static List<String> names(String prefix, int from, int to) {
        List<String> names = new ArrayList<>();
        for (int i = from; i < to; i++) {
            names.add(String.format("%s-%04d", prefix, i));
        }
        return names;
    }

    @Test
    @DisplayName("Scale: hundreds of topics are discovered, created on the target, replicated, and their groups translated")
    void manyTopics() throws Exception {
        String prefix = "scale-" + uniqueId();
        List<String> topics = names(prefix, 0, TOPICS);
        long t0 = System.nanoTime();
        createTopics(topics);
        fill(topics);
        System.out.printf("[Scale] %d topics x %d partitions created and filled in %.1f s%n", TOPICS, PARTITIONS,
                (System.nanoTime() - t0) / 1e9);

        Map<String, String> settings = new HashMap<>();
        settings.put("topics.regex", prefix + "-.*");
        settings.put("topic.rename.format", "${topic}.copy");
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("topic.poll.interval.ms", "10000");
        settings.put("offset.translation.enable", "true");
        settings.put("offset.translation.interval.ms", "5000");
        settings.put("offset.translation.groups", prefix + "-group-.*");
        long start = System.nanoTime();
        String name = createConnectorWith(4, settings);

        List<String> targets = new ArrayList<>();
        topics.forEach(t -> targets.add(t + ".copy"));
        long expected = (long) TOPICS * RECORDS_PER_TOPIC;
        try (Admin target = admin(TARGET)) {
            await("all " + TOPICS + " target topics created", Duration.ofMinutes(10), () -> {
                Set<String> existing = target.listTopics().names().get();
                return existing.containsAll(targets);
            });
            double created = (System.nanoTime() - start) / 1e9;
            await("all " + expected + " records replicated", Duration.ofMinutes(10),
                    () -> totalRecords(target, targets) >= expected);
            double replicated = (System.nanoTime() - start) / 1e9;
            System.out.printf("[Scale] connector start -> %d target topics created: %.1f s, all records copied: %.1f s%n",
                    TOPICS, created, replicated);
            assertEquals(expected, totalRecords(target, targets), "no duplicates");

            // Consumer groups that read part of the topics on the source get their offsets on the target
            try (Admin source = admin(SOURCE)) {
                for (int g = 0; g < GROUPS; g++) {
                    String topic = topics.get(g % TOPICS);
                    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                    for (int p = 0; p < PARTITIONS; p++) {
                        offsets.put(new TopicPartition(topic, p), new OffsetAndMetadata(1));
                    }
                    source.alterConsumerGroupOffsets(prefix + "-group-" + g, offsets).all().get();
                }
            }
            long translationStart = System.nanoTime();
            await(GROUPS + " groups translated", Duration.ofMinutes(5), () -> {
                for (int g = 0; g < GROUPS; g++) {
                    if (target.listConsumerGroupOffsets(prefix + "-group-" + g).partitionsToOffsetAndMetadata().get().size() < PARTITIONS) {
                        return false;
                    }
                }
                return true;
            });
            System.out.printf("[Scale] %d consumer groups translated in %.1f s%n", GROUPS, (System.nanoTime() - translationStart) / 1e9);

            // New topics are picked up while running
            List<String> more = names(prefix, TOPICS, TOPICS + 20);
            createTopics(more);
            fill(more);
            long added = System.nanoTime();
            List<String> moreTargets = new ArrayList<>();
            more.forEach(t -> moreTargets.add(t + ".copy"));
            await("20 new topics replicated", Duration.ofMinutes(3),
                    () -> totalRecords(target, moreTargets) >= 20L * RECORDS_PER_TOPIC);
            System.out.printf("[Scale] 20 topics added while running were replicated after %.1f s (poll interval 10 s)%n",
                    (System.nanoTime() - added) / 1e9);
        }
        assertTrue(allTasksIn(connect.status(name), "RUNNING"), connect.status(name).toString());
    }
}
