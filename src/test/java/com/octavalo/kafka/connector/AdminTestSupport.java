package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/** In-memory Kafka clusters for unit tests, based on Kafka's own MockAdminClient. */
final class AdminTestSupport {

    private AdminTestSupport() {
    }

    /**
     * A mock cluster with {@code brokers} brokers. MockAdminClient can't add partitions, so it is wrapped in a
     * spy that implements createPartitions by re-creating the topic with more partitions.
     */
    static MockAdminClient cluster(String clusterId, int brokers) {
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < brokers; i++) {
            nodes.add(new Node(i, "broker-" + i, 9092));
        }
        MockAdminClient admin = spy(new MockAdminClient.Builder().clusterId(clusterId).brokers(nodes).build());
        doAnswer(invocation -> {
            Map<String, NewPartitions> request = invocation.getArgument(0);
            Map<String, KafkaFuture<Void>> results = new HashMap<>();
            for (Map.Entry<String, NewPartitions> entry : request.entrySet()) {
                String topic = entry.getKey();
                TopicDescription description = describe(admin, topic);
                Map<String, String> configs = configs(admin, topic);
                int rf = description.partitions().get(0).replicas().size();
                admin.deleteTopics(Collections.singleton(topic)).all().get();
                addTopic(admin, topic, entry.getValue().totalCount(), rf, configs);
                results.put(topic, KafkaFuture.completedFuture(null));
            }
            CreatePartitionsResult result = org.mockito.Mockito.mock(CreatePartitionsResult.class);
            org.mockito.Mockito.when(result.values()).thenReturn(results);
            org.mockito.Mockito.when(result.all()).thenReturn(KafkaFuture.allOf(results.values().toArray(new KafkaFuture[0])));
            return result;
        }).when(admin).createPartitions(anyMap(), any());
        return admin;
    }

    static void addTopic(MockAdminClient admin, String name, int partitions, int replicationFactor, Map<String, String> configs) {
        List<Node> nodes;
        try {
            nodes = new ArrayList<>(admin.describeCluster().nodes().get());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        List<Node> replicas = nodes.subList(0, replicationFactor);
        List<TopicPartitionInfo> infos = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            infos.add(new TopicPartitionInfo(i, replicas.get(0), replicas, replicas));
        }
        admin.addTopic(false, name, infos, new HashMap<>(configs));
    }

    static void addTopic(MockAdminClient admin, String name, int partitions) {
        addTopic(admin, name, partitions, 1, Collections.emptyMap());
    }

    static TopicDescription describe(MockAdminClient admin, String topic) {
        try {
            return admin.describeTopics(Collections.singleton(topic)).allTopicNames().get().get(topic);
        } catch (Exception e) {
            return null;
        }
    }

    static boolean exists(MockAdminClient admin, String topic) {
        return describe(admin, topic) != null;
    }

    static int partitions(MockAdminClient admin, String topic) {
        return describe(admin, topic).partitions().size();
    }

    static int replicationFactor(MockAdminClient admin, String topic) {
        return describe(admin, topic).partitions().get(0).replicas().size();
    }

    static Map<String, String> configs(MockAdminClient admin, String topic) {
        try {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Config config = admin.describeConfigs(Collections.singleton(resource)).all().get().get(resource);
            Map<String, String> result = new HashMap<>();
            for (ConfigEntry entry : config.entries()) {
                result.put(entry.name(), entry.value());
            }
            return result;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static Map<String, String> map(String... keyValues) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
