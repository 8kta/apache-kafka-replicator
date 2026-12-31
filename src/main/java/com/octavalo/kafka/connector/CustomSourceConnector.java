package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class CustomSourceConnector extends SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(CustomSourceConnector.class);

    /** Task config key carrying the comma-separated source topics a task subscribes to. */
    static final String TASK_TOPICS_CONFIG = "task.topics";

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
            // Listing topics (regex) and describing source topics (topic management) need a source admin
            if (config.getTopicsRegex() != null || targetAdmin != null) {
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

            currentTopics = discoverTopics();
            if (topicManager != null) {
                topicManager.reconcile(currentTopics);
            }

            if (sourceAdmin != null) {
                long interval = config.getTopicPollIntervalMs();
                topicMonitor = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread thread = new Thread(r, "replicator-topic-monitor");
                    thread.setDaemon(true);
                    return thread;
                });
                topicMonitor.scheduleWithFixedDelay(this::refreshTopics, interval, interval, TimeUnit.MILLISECONDS);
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
            if (!Objects.equals(found, currentTopics)) {
                log.info("Replicated topics changed from {} to {}; reconfiguring tasks", currentTopics, found);
                currentTopics = found;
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

    Set<String> currentTopics() {
        return currentTopics;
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

            String topicList = String.join(",", topics);
            List<Map<String, String>> configs = new ArrayList<>();
            for (int i = 0; i < maxTasks; i++) {
                Map<String, String> taskConfig = new HashMap<>(configProps);
                taskConfig.put("task.id", String.valueOf(i));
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

    @Override
    public void stop() {
        log.info("Stopping CustomSourceConnector");
        try {
            closeResources();
            config = null;
            configProps = null;
            currentTopics = Collections.emptySet();
            log.info("CustomSourceConnector stopped successfully");
        } catch (Exception e) {
            log.error("Error while stopping connector: {}", e.getMessage(), e);
        }
    }

    private void closeResources() {
        if (topicMonitor != null) {
            topicMonitor.shutdownNow();
            try {
                topicMonitor.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            topicMonitor = null;
        }
        closeQuietly(sourceAdmin);
        closeQuietly(targetAdmin);
        sourceAdmin = null;
        targetAdmin = null;
        topicManager = null;
    }

    private static void closeQuietly(Admin admin) {
        if (admin != null) {
            try {
                admin.close(Duration.ofSeconds(10));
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
