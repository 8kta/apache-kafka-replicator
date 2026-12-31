package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class CustomSourceConnector extends SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(CustomSourceConnector.class);

    /** Task config key carrying the comma-separated source topics a task subscribes to. */
    static final String TASK_TOPICS_CONFIG = "task.topics";
    /** Task config key carrying the fixed partitions of a task with static assignment: "topic:p,topic:p". */
    static final String TASK_PARTITIONS_CONFIG = "task.partitions";

    /** Task config keys for the failover features, set by the connector. */
    static final String TASK_SOURCE_CLUSTER_ID_CONFIG = "task.source.cluster.id";
    static final String TASK_TARGET_CLUSTER_ID_CONFIG = "task.target.cluster.id";
    static final String TASK_OFFSET_SYNCS_TOPIC_CONFIG = "task.offset.syncs.topic";
    static final String TASK_HEARTBEATS_TOPIC_CONFIG = "task.heartbeats.topic";

    private static final long ADMIN_TIMEOUT_MS = 30_000;

    private CustomSourceConnectorConfig config;
    private Map<String, String> configProps;

    private Function<Properties, Admin> adminFactory = Admin::create;
    private Admin sourceAdmin;
    private Admin targetAdmin;
    private TopicNamer namer;
    private TopicSelector selector;
    private TopicManager topicManager;
    private ScheduledExecutorService topicMonitor;
    private volatile Set<String> currentTopics = Collections.emptySet();
    /** Source partition count per replicated topic; only tracked with static assignment. */
    private volatile Map<String, Integer> currentPartitions = Collections.emptyMap();
    private boolean staticAssignment;
    private String sourceClusterId;
    private String targetClusterId;
    private String syncsTopic;
    private OffsetTranslator offsetTranslator;
    private Function<Properties, org.apache.kafka.clients.consumer.Consumer<byte[], byte[]>> syncsConsumerFactory =
            OffsetTranslator::defaultConsumer;

    private String heartbeatsTopic;
    private HeartbeatEmitter heartbeats;
    private AclSync aclSync;
    private Function<Properties, org.apache.kafka.clients.producer.Producer<byte[], byte[]>> heartbeatProducerFactory =
            HeartbeatEmitter::defaultProducer;

    /** For tests: replaces how the heartbeat producer is created. */
    void setHeartbeatProducerFactory(Function<Properties, org.apache.kafka.clients.producer.Producer<byte[], byte[]>> factory) {
        this.heartbeatProducerFactory = factory;
    }

    /** For tests: replaces how the consumer of the offset syncs topic is created. */
    void setSyncsConsumerFactory(Function<Properties, org.apache.kafka.clients.consumer.Consumer<byte[], byte[]>> factory) {
        this.syncsConsumerFactory = factory;
    }

    /** For tests: replaces how Admin clients for the source and target clusters are created. */
    void setAdminFactory(Function<Properties, Admin> adminFactory) {
        this.adminFactory = adminFactory;
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        log.info("Starting CustomSourceConnector for Kafka replication");
        try {
            if (props == null || props.isEmpty()) {
                throw new ConnectException("Configuration properties cannot be null or empty");
            }

            log.debug("Validating connector configuration");
            config = new CustomSourceConnectorConfig(props);
            configProps = new HashMap<>(props);
            namer = new TopicNamer(config);

            Properties targetProps = config.getTargetAdminProperties();
            if (targetProps != null) {
                targetAdmin = adminFactory.apply(targetProps);
            }
            staticAssignment = config.useStaticAssignment();
            // Listing topics (regex), describing source topics (topic management) and knowing the partitions to
            // hand out (static assignment) need a source admin
            if (config.getTopicsRegex() != null || targetAdmin != null || staticAssignment || config.getHeartbeatsEnabled()) {
                sourceAdmin = adminFactory.apply(config.getSourceClientProperties());
            }

            boolean sameCluster = isSameCluster();
            if (sameCluster && namer.isIdentity()) {
                throw new ConnectException("Source and target are the same Kafka cluster, so "
                        + CustomSourceConnectorConfig.TOPIC_RENAME_FORMAT_CONFIG + " must change topic names "
                        + "(e.g. ${topic}.replica); otherwise every topic would be copied onto itself");
            }
            selector = new TopicSelector(config, namer, sameCluster);
            if (targetAdmin != null) {
                topicManager = new TopicManager(sourceAdmin, targetAdmin, config, namer);
                if (!topicManager.isActive()) {
                    topicManager = null;
                }
            } else {
                log.info("target.bootstrap.servers is not set: target topics are not created, expanded or synced");
            }

            if (config.getHeartbeatsEnabled()) {
                heartbeatsTopic = config.getHeartbeatsTopic(connectorName());
                InternalTopics.ensure(sourceAdmin, heartbeatsTopic, HeartbeatEmitter.RETENTION_MS, "source");
            }

            currentTopics = discoverTopics();
            if (topicManager != null) {
                topicManager.reconcile(currentTopics);
            }
            if (config.getAclSyncEnabled()) {
                aclSync = AclSync.create(sourceAdmin, targetAdmin, namer, config);
                aclSync.sync(currentTopics);
            }
            if (staticAssignment) {
                currentPartitions = sourcePartitionCounts(currentTopics);
                log.info("Static partition assignment{}: {}",
                        config.isExactlyOnceRequired() ? " (exactly-once)" : "", currentPartitions);
            }

            if (config.getOffsetTranslationEnabled()) {
                syncsTopic = config.getOffsetSyncsTopic(connectorName());
                OffsetTranslator.ensureSyncsTopic(targetAdmin, syncsTopic);
                offsetTranslator = OffsetTranslator.create(config, namer, sourceAdmin, targetAdmin,
                        () -> currentTopics, syncsTopic, syncsConsumerFactory);
            }

            if (sourceAdmin != null) {
                long interval = config.getTopicPollIntervalMs();
                topicMonitor = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread thread = new Thread(r, "replicator-topic-monitor");
                    thread.setDaemon(true);
                    return thread;
                });
                topicMonitor.scheduleWithFixedDelay(this::refreshTopics, interval, interval, TimeUnit.MILLISECONDS);
                if (offsetTranslator != null) {
                    long translation = config.getOffsetTranslationIntervalMs();
                    OffsetTranslator translator = offsetTranslator;
                    topicMonitor.scheduleWithFixedDelay(translator::run, translation, translation, TimeUnit.MILLISECONDS);
                    log.info("Translating consumer group offsets every {} ms (offset syncs in '{}')", translation, syncsTopic);
                }
            }

            if (heartbeatsTopic != null) {
                heartbeats = new HeartbeatEmitter(heartbeatProducerFactory.apply(
                        HeartbeatEmitter.producerProperties(config, connectorName())), heartbeatsTopic, connectorName(),
                        System::currentTimeMillis);
                heartbeats.start(config.getHeartbeatsIntervalMs());
                log.info("Writing heartbeats to '{}' every {} ms", heartbeatsTopic, config.getHeartbeatsIntervalMs());
            }

            log.info("CustomSourceConnector started successfully");
            log.info("Source cluster: {}", config.getSourceBootstrapServers());
            log.info("Replicating {} topic(s): {}", currentTopics.size(), currentTopics);
            log.info("Consumer group: {}", config.getSourceGroupId());
            log.info("Security protocol: {}", config.getSourceSecurityProtocol());

        } catch (ConnectException e) {
            log.error("Failed to start connector: {}", e.getMessage());
            closeResources();
            throw e;
        } catch (ConfigException e) {
            log.error("Configuration error while starting connector: {}", e.getMessage());
            closeResources();
            throw new ConnectException("Invalid connector configuration: " + e.getMessage(), e);
        } catch (Exception e) {
            log.error("Unexpected error while starting connector: {}", e.getMessage(), e);
            closeResources();
            throw new ConnectException("Failed to start connector: " + e.getMessage(), e);
        }
    }

    /**
     * Cluster IDs are compared first. Matching IDs are not proof: a KRaft cluster ID copied between clusters
     * (or test containers using a fixed default) makes distinct clusters report the same one. Topic IDs are
     * random UUIDs assigned when a topic is created, so one cluster seen twice shares them and two clusters
     * never do.
     */
    private boolean isSameCluster() throws Exception {
        if (sourceAdmin == null || targetAdmin == null) {
            return false;
        }
        String sourceId = sourceAdmin.describeCluster().clusterId().get(ADMIN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        String targetId = targetAdmin.describeCluster().clusterId().get(ADMIN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        sourceClusterId = sourceId;
        targetClusterId = targetId;
        if (sourceId == null || !sourceId.equals(targetId)) {
            return false;
        }
        Set<Uuid> sourceTopicIds = topicIds(sourceAdmin);
        Set<Uuid> targetTopicIds = topicIds(targetAdmin);
        if (sourceTopicIds.isEmpty() || targetTopicIds.isEmpty()) {
            log.info("Source and target report the same cluster ID ({}); treating them as the same cluster", sourceId);
            return true;
        }
        sourceTopicIds.retainAll(targetTopicIds);
        if (sourceTopicIds.isEmpty()) {
            log.warn("Source and target report the same cluster ID ({}) but share no topics, so they are different "
                    + "clusters. Duplicate cluster IDs usually come from copying a KRaft cluster ID between clusters.", sourceId);
            return false;
        }
        log.info("Source and target are the same cluster ({}); the connector's own output topics are excluded", sourceId);
        return true;
    }

    private static Set<Uuid> topicIds(Admin admin) throws Exception {
        Set<Uuid> ids = new HashSet<>();
        for (TopicListing listing : admin.listTopics(new ListTopicsOptions().listInternal(true))
                .listings().get(ADMIN_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            if (listing.topicId() != null && !Uuid.ZERO_UUID.equals(listing.topicId())) {
                ids.add(listing.topicId());
            }
        }
        return ids;
    }

    private Set<String> discoverTopics() throws Exception {
        Set<String> selected;
        if (sourceAdmin != null) {
            Set<String> existing = sourceAdmin.listTopics().names().get(ADMIN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            selected = selector.select(existing);
        } else {
            selected = selector.literalTopics();
        }
        Set<String> valid = new TreeSet<>();
        if (heartbeatsTopic != null) {
            // Replicated whatever the selection says; it is excluded by name pattern like other internal topics
            valid.add(heartbeatsTopic);
        }
        for (String topic : selected) {
            String target = namer.targetTopic(topic);
            if (TopicNamer.isLegalTopicName(target)) {
                valid.add(topic);
            } else {
                log.error("Not replicating '{}': target topic name '{}' is not a legal Kafka topic name", topic, target);
            }
        }
        return valid;
    }

    /** Runs on the topic monitor: picks up new or removed topics and keeps target topics in line. */
    void refreshTopics() {
        try {
            Set<String> found = discoverTopics();
            if (topicManager != null) {
                topicManager.reconcile(found);
            }
            if (aclSync != null) {
                aclSync.sync(found);
            }
            Map<String, Integer> partitions = staticAssignment ? sourcePartitionCounts(found) : Collections.emptyMap();
            boolean topicsChanged = !Objects.equals(found, currentTopics);
            boolean partitionsChanged = staticAssignment && !Objects.equals(partitions, currentPartitions);
            if (topicsChanged || partitionsChanged) {
                log.info("Replicated {} changed from {} to {}; reconfiguring tasks",
                        partitionsChanged ? "partitions" : "topics",
                        partitionsChanged ? currentPartitions : currentTopics, partitionsChanged ? partitions : found);
                currentTopics = found;
                currentPartitions = partitions;
                context.requestTaskReconfiguration();
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                return;
            }
            log.warn("Topic refresh failed, will retry in {} ms: {}", config.getTopicPollIntervalMs(), e.getMessage());
        }
    }

    /** Partition count of each topic; topics deleted in the meantime are left out. */
    private Map<String, Integer> sourcePartitionCounts(Set<String> topics) throws Exception {
        Map<String, Integer> counts = new TreeMap<>();
        if (topics.isEmpty()) {
            return counts;
        }
        for (Map.Entry<String, KafkaFuture<TopicDescription>> entry
                : sourceAdmin.describeTopics(topics).topicNameValues().entrySet()) {
            try {
                counts.put(entry.getKey(), entry.getValue().get(ADMIN_TIMEOUT_MS, TimeUnit.MILLISECONDS).partitions().size());
            } catch (ExecutionException e) {
                log.warn("Could not describe source topic '{}': {}", entry.getKey(), e.getCause().getMessage());
            }
        }
        return counts;
    }

    Set<String> currentTopics() {
        return currentTopics;
    }

    OffsetTranslator offsetTranslator() {
        return offsetTranslator;
    }

    private String connectorName() {
        String name = configProps.get("name");
        return name == null || name.trim().isEmpty() ? config.getSourceGroupId() : name.trim();
    }

    /** Settings every task gets: the connector config plus what the connector found out. */
    private Map<String, String> baseTaskConfig(int taskId) {
        Map<String, String> taskConfig = new HashMap<>(configProps);
        taskConfig.put("task.id", String.valueOf(taskId));
        if (sourceClusterId != null && targetClusterId != null) {
            taskConfig.put(TASK_SOURCE_CLUSTER_ID_CONFIG, sourceClusterId);
            taskConfig.put(TASK_TARGET_CLUSTER_ID_CONFIG, targetClusterId);
        }
        if (syncsTopic != null) {
            taskConfig.put(TASK_OFFSET_SYNCS_TOPIC_CONFIG, syncsTopic);
        }
        if (heartbeatsTopic != null) {
            taskConfig.put(TASK_HEARTBEATS_TOPIC_CONFIG, heartbeatsTopic);
        }
        return taskConfig;
    }

    // ------------------------------------------------------------------ exactly-once and validation

    /**
     * Exactly-once delivery (Connect 3.3+, worker exactly.once.source.support=enabled) is only safe with static
     * assignment: when partitions move between tasks of one consumer group, a task's open transaction can still
     * hold records of a partition another task has already resumed from the committed offsets.
     */
    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        try {
            return new CustomSourceConnectorConfig(connectorConfig).useStaticAssignment()
                    ? ExactlyOnceSupport.SUPPORTED
                    : ExactlyOnceSupport.UNSUPPORTED;
        } catch (ConfigException e) {
            return ExactlyOnceSupport.UNSUPPORTED;
        }
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        Config result = super.validate(connectorConfigs);
        Map<String, ConfigValue> values = new HashMap<>();
        for (ConfigValue value : result.configValues()) {
            values.put(value.name(), value);
        }

        ConfigValue converterCheck = values.get(CustomSourceConnectorConfig.CONVERTER_CHECK_CONFIG);
        if (converterCheck != null && !Boolean.FALSE.equals(converterCheck.value())) {
            for (String key : Arrays.asList("key.converter", "value.converter", "header.converter")) {
                String converter = connectorConfigs.get(key);
                if (!CustomSourceConnectorConfig.BYTE_ARRAY_CONVERTER.equals(converter == null ? null : converter.trim())) {
                    converterCheck.addErrorMessage(String.format(
                            "%s must be set to %s in the connector config (it is %s). Other converters re-encode "
                                    + "records instead of copying them byte for byte. Set %s=false to allow it anyway.",
                            key, CustomSourceConnectorConfig.BYTE_ARRAY_CONVERTER,
                            converter == null ? "not set, so the worker default applies" : converter,
                            CustomSourceConnectorConfig.CONVERTER_CHECK_CONFIG));
                }
            }
        }

        ConfigValue assignment = values.get(CustomSourceConnectorConfig.PARTITION_ASSIGNMENT_CONFIG);
        String exactlyOnce = connectorConfigs.get(CustomSourceConnectorConfig.EXACTLY_ONCE_SUPPORT_CONFIG);
        if (assignment != null && CustomSourceConnectorConfig.ASSIGNMENT_GROUP.equals(assignment.value())
                && exactlyOnce != null && "required".equalsIgnoreCase(exactlyOnce.trim())) {
            assignment.addErrorMessage("exactly.once.support=required needs partition.assignment=static (or unset): "
                    + "with group assignment a rebalance can duplicate records despite transactions");
        }
        return result;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return CustomSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        log.info("Creating {} task configuration(s)", maxTasks);
        try {
            if (maxTasks <= 0) {
                log.warn("Invalid maxTasks value: {}. Setting to 1", maxTasks);
                maxTasks = 1;
            }

            if (configProps == null) {
                throw new ConnectException("Connector has not been started. Configuration is null.");
            }

            Set<String> topics = currentTopics;
            if (topics.isEmpty()) {
                log.warn("No source topics match the selection yet; no tasks will run until one appears");
                return Collections.emptyList();
            }

            if (staticAssignment) {
                return staticTaskConfigs(maxTasks);
            }

            String topicList = String.join(",", topics);
            List<Map<String, String>> configs = new ArrayList<>();
            for (int i = 0; i < maxTasks; i++) {
                Map<String, String> taskConfig = baseTaskConfig(i);
                taskConfig.put(TASK_TOPICS_CONFIG, topicList);
                configs.add(taskConfig);
                log.debug("Created task configuration for task {}", i);
            }

            log.info("Successfully created {} task configuration(s)", configs.size());
            return configs;

        } catch (ConnectException e) {
            log.error("Error creating task configurations: {}", e.getMessage());
            throw e;
        } catch (Exception e) {
            log.error("Error creating task configurations: {}", e.getMessage(), e);
            throw new ConnectException("Failed to create task configurations", e);
        }
    }

    /** Spreads every source partition round-robin over at most maxTasks tasks. */
    private List<Map<String, String>> staticTaskConfigs(int maxTasks) {
        List<String> partitions = new ArrayList<>();
        for (Map.Entry<String, Integer> topic : currentPartitions.entrySet()) {
            for (int p = 0; p < topic.getValue(); p++) {
                partitions.add(topic.getKey() + ":" + p);
            }
        }
        if (partitions.isEmpty()) {
            log.warn("No source partitions to assign yet; no tasks will run until a topic appears");
            return Collections.emptyList();
        }
        int tasks = Math.min(maxTasks, partitions.size());
        List<List<String>> perTask = new ArrayList<>();
        List<Set<String>> topicsPerTask = new ArrayList<>();
        for (int i = 0; i < tasks; i++) {
            perTask.add(new ArrayList<>());
            topicsPerTask.add(new TreeSet<>());
        }
        for (int i = 0; i < partitions.size(); i++) {
            String partition = partitions.get(i);
            perTask.get(i % tasks).add(partition);
            topicsPerTask.get(i % tasks).add(partition.substring(0, partition.lastIndexOf(':')));
        }
        List<Map<String, String>> configs = new ArrayList<>();
        for (int i = 0; i < tasks; i++) {
            Map<String, String> taskConfig = baseTaskConfig(i);
            taskConfig.put(TASK_TOPICS_CONFIG, String.join(",", topicsPerTask.get(i)));
            taskConfig.put(TASK_PARTITIONS_CONFIG, String.join(",", perTask.get(i)));
            configs.add(taskConfig);
        }
        log.info("Assigned {} partitions to {} task(s)", partitions.size(), tasks);
        return configs;
    }

    @Override
    public void stop() {
        log.info("Stopping CustomSourceConnector");
        try {
            closeResources();
            config = null;
            configProps = null;
            currentTopics = Collections.emptySet();
            currentPartitions = Collections.emptyMap();
            log.info("CustomSourceConnector stopped successfully");
        } catch (Exception e) {
            log.error("Error while stopping connector: {}", e.getMessage(), e);
        }
    }

    private void closeResources() {
        if (topicMonitor != null) {
            topicMonitor.shutdownNow();
            try {
                // Connect allows 5 s for a connector to stop; admin calls in progress are cut short below
                topicMonitor.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            topicMonitor = null;
        }
        if (heartbeats != null) {
            heartbeats.close();
            heartbeats = null;
        }
        heartbeatsTopic = null;
        aclSync = null;
        if (offsetTranslator != null) {
            offsetTranslator.close();
            offsetTranslator = null;
        }
        syncsTopic = null;
        sourceClusterId = null;
        targetClusterId = null;
        closeQuietly(sourceAdmin);
        closeQuietly(targetAdmin);
        sourceAdmin = null;
        targetAdmin = null;
        topicManager = null;
    }

    private static void closeQuietly(Admin admin) {
        if (admin != null) {
            try {
                admin.close(Duration.ZERO);
            } catch (Exception e) {
                log.warn("Error closing admin client: {}", e.getMessage());
            }
        }
    }

    @Override
    public ConfigDef config() {
        return CustomSourceConnectorConfig.config();
    }
}
