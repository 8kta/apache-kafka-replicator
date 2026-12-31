package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Keeps target topics in line with their source topics: creates missing ones (topic.auto.create),
 * adds partitions (topic.auto.resize) and copies topic-level configs (topic.config.sync).
 * Runs in the connector only, so tasks never race each other on topic changes.
 */
final class TopicManager {

    private static final Logger log = LoggerFactory.getLogger(TopicManager.class);
    private static final long TIMEOUT_MS = 30_000;

    static final String TIMESTAMP_TYPE = "message.timestamp.type";
    private static final String MIN_ISR = "min.insync.replicas";

    /** Settings that describe one cluster's layout or operations, never copied. */
    static final Set<String> NEVER_COPIED = new HashSet<>(Arrays.asList(
            "leader.replication.throttled.replicas",
            "follower.replication.throttled.replicas",
            "message.format.version",
            "message.downconversion.enable"));
    private static final String CONFLUENT_PREFIX = "confluent.";

    private final Admin source;
    private final Admin target;
    private final TopicNamer namer;
    private final boolean autoCreate;
    private final boolean autoResize;
    private final boolean configSync;
    private final int replicationFactor;
    private final String timestampType;
    private final Set<String> excluded;

    TopicManager(Admin source, Admin target, CustomSourceConnectorConfig config, TopicNamer namer) {
        this.source = source;
        this.target = target;
        this.namer = namer;
        this.autoCreate = config.getTopicAutoCreate();
        this.autoResize = config.getTopicAutoResize();
        this.configSync = config.getTopicConfigSync();
        this.replicationFactor = config.getTopicReplicationFactor();
        this.timestampType = config.getTopicTimestampType();
        this.excluded = new HashSet<>(NEVER_COPIED);
        for (String name : config.getTopicConfigSyncExclude()) {
            if (!name.trim().isEmpty()) {
                excluded.add(name.trim());
            }
        }
    }

    boolean isActive() {
        return autoCreate || autoResize || configSync;
    }

    /** Brings the target topics of {@code sourceTopics} in line. Problems with one topic don't stop the others. */
    void reconcile(Collection<String> sourceTopics) throws Exception {
        if (!isActive() || sourceTopics.isEmpty()) {
            return;
        }
        Map<String, TopicDescription> sourceDescriptions = describe(source, sourceTopics);
        Map<String, Map<String, String>> sourceConfigs = (autoCreate || configSync)
                ? topicOverrides(source, sourceDescriptions.keySet())
                : Collections.emptyMap();

        Map<String, String> targetNames = new HashMap<>();
        for (String topic : sourceDescriptions.keySet()) {
            targetNames.put(topic, namer.targetTopic(topic));
        }
        Set<String> existingTargets = target.listTopics().names().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        Set<String> presentTargets = new HashSet<>(targetNames.values());
        presentTargets.retainAll(existingTargets);
        Map<String, TopicDescription> targetDescriptions = describe(target, presentTargets);
        Map<String, Map<String, String>> targetConfigs = configSync
                ? topicOverrides(target, targetDescriptions.keySet())
                : Collections.emptyMap();

        List<NewTopic> toCreate = new ArrayList<>();
        Map<String, NewPartitions> toExpand = new HashMap<>();
        Map<ConfigResource, Collection<AlterConfigOp>> toAlter = new HashMap<>();
        int targetBrokers = -1;

        for (Map.Entry<String, TopicDescription> entry : sourceDescriptions.entrySet()) {
            String sourceTopic = entry.getKey();
            TopicDescription sourceDescription = entry.getValue();
            String targetTopic = targetNames.get(sourceTopic);
            int sourcePartitions = sourceDescription.partitions().size();
            TopicDescription targetDescription = targetDescriptions.get(targetTopic);

            if (targetDescription == null) {
                if (!autoCreate) {
                    continue;
                }
                if (targetBrokers < 0) {
                    targetBrokers = target.describeCluster().nodes().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).size();
                }
                short rf = replicationFactorFor(sourceDescription, targetBrokers);
                Map<String, String> configs = configsToCopy(sourceConfigs.get(sourceTopic), rf);
                if (timestampType != null) {
                    configs.put(TIMESTAMP_TYPE, timestampType);
                }
                log.info("Creating target topic '{}' for '{}': {} partitions, replication factor {}, configs {}",
                        targetTopic, sourceTopic, sourcePartitions, rf, configs);
                toCreate.add(new NewTopic(targetTopic, sourcePartitions, rf).configs(configs));
                continue;
            }

            int targetPartitions = targetDescription.partitions().size();
            if (autoResize && targetPartitions < sourcePartitions) {
                log.info("Expanding target topic '{}' from {} to {} partitions to match '{}'",
                        targetTopic, targetPartitions, sourcePartitions, sourceTopic);
                toExpand.put(targetTopic, NewPartitions.increaseTo(sourcePartitions));
            }

            if (configSync) {
                int targetRf = targetDescription.partitions().isEmpty()
                        ? Short.MAX_VALUE : targetDescription.partitions().get(0).replicas().size();
                Map<String, String> wanted = configsToCopy(sourceConfigs.get(sourceTopic), targetRf);
                if (timestampType != null) {
                    wanted.put(TIMESTAMP_TYPE, timestampType);
                }
                Map<String, String> current = targetConfigs.getOrDefault(targetTopic, Collections.emptyMap());
                List<AlterConfigOp> ops = new ArrayList<>();
                for (Map.Entry<String, String> config : wanted.entrySet()) {
                    if (!config.getValue().equals(current.get(config.getKey()))) {
                        ops.add(new AlterConfigOp(new ConfigEntry(config.getKey(), config.getValue()), AlterConfigOp.OpType.SET));
                    }
                }
                if (!ops.isEmpty()) {
                    log.info("Syncing configs of target topic '{}' from '{}': {}", targetTopic, sourceTopic, ops);
                    toAlter.put(new ConfigResource(ConfigResource.Type.TOPIC, targetTopic), ops);
                }
            }
        }

        if (!toCreate.isEmpty()) {
            for (Map.Entry<String, KafkaFuture<Void>> result : target.createTopics(toCreate).values().entrySet()) {
                waitFor(result.getValue(), "create target topic '" + result.getKey() + "'", TopicExistsException.class);
            }
        }
        if (!toExpand.isEmpty()) {
            for (Map.Entry<String, KafkaFuture<Void>> result : target.createPartitions(toExpand).values().entrySet()) {
                waitFor(result.getValue(), "add partitions to target topic '" + result.getKey() + "'", null);
            }
        }
        if (!toAlter.isEmpty()) {
            for (Map.Entry<ConfigResource, KafkaFuture<Void>> result : target.incrementalAlterConfigs(toAlter).values().entrySet()) {
                waitFor(result.getValue(), "sync configs of target topic '" + result.getKey().name() + "'", null);
            }
        }
    }

    private short replicationFactorFor(TopicDescription sourceDescription, int targetBrokers) {
        int rf = replicationFactor;
        if (rf == -1) {
            int sourceRf = sourceDescription.partitions().isEmpty()
                    ? 1 : sourceDescription.partitions().get(0).replicas().size();
            rf = Math.min(sourceRf, Math.max(1, targetBrokers));
        }
        return (short) rf;
    }

    /** Source overrides that should exist on the target topic. */
    private Map<String, String> configsToCopy(Map<String, String> sourceOverrides, int targetRf) {
        Map<String, String> configs = new HashMap<>();
        if (sourceOverrides == null) {
            return configs;
        }
        for (Map.Entry<String, String> config : sourceOverrides.entrySet()) {
            String name = config.getKey();
            if (excluded.contains(name) || name.startsWith(CONFLUENT_PREFIX)) {
                continue;
            }
            if (timestampType != null && TIMESTAMP_TYPE.equals(name)) {
                continue;
            }
            // min.insync.replicas above the target's replication factor would reject every acks=all write
            if (MIN_ISR.equals(name) && parseInt(config.getValue()) > targetRf) {
                log.warn("Not copying {}={} to a target topic with replication factor {}", name, config.getValue(), targetRf);
                continue;
            }
            configs.put(name, config.getValue());
        }
        return configs;
    }

    private static Map<String, TopicDescription> describe(Admin admin, Collection<String> topics) throws Exception {
        Map<String, TopicDescription> result = new HashMap<>();
        if (topics.isEmpty()) {
            return result;
        }
        for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : admin.describeTopics(topics).topicNameValues().entrySet()) {
            try {
                result.put(entry.getKey(), entry.getValue().get(TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                    log.debug("Topic '{}' disappeared while being described", entry.getKey());
                } else {
                    throw e;
                }
            }
        }
        return result;
    }

    /** Configs set on the topic itself (not inherited from broker or defaults). */
    private static Map<String, Map<String, String>> topicOverrides(Admin admin, Collection<String> topics) throws Exception {
        Map<String, Map<String, String>> result = new HashMap<>();
        if (topics.isEmpty()) {
            return result;
        }
        List<ConfigResource> resources = new ArrayList<>();
        for (String topic : topics) {
            resources.add(new ConfigResource(ConfigResource.Type.TOPIC, topic));
        }
        for (Map.Entry<ConfigResource, KafkaFuture<Config>> entry : admin.describeConfigs(resources).values().entrySet()) {
            Map<String, String> overrides = new HashMap<>();
            try {
                for (ConfigEntry config : entry.getValue().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).entries()) {
                    boolean setOnTopic = config.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG
                            || config.source() == ConfigEntry.ConfigSource.UNKNOWN;
                    if (setOnTopic && !config.isSensitive() && config.value() != null) {
                        overrides.put(config.name(), config.value());
                    }
                }
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                    throw e;
                }
            }
            result.put(entry.getKey().name(), overrides);
        }
        return result;
    }

    private static void waitFor(KafkaFuture<Void> future, String what, Class<? extends Throwable> ignored) {
        try {
            future.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (ignored != null && ignored.isInstance(e.getCause())) {
                return;
            }
            log.error("Failed to {}: {}", what, e.getCause().getMessage());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.error("Failed to {}: {}", what, e.getMessage());
        }
    }

    private static int parseInt(String value) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return Integer.MAX_VALUE;
        }
    }
}
