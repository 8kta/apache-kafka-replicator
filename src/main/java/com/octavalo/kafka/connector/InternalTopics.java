package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Creates the replicator's own single-partition topics (offset syncs, heartbeats). */
final class InternalTopics {

    private static final Logger log = LoggerFactory.getLogger(InternalTopics.class);
    private static final long TIMEOUT_MS = 30_000;

    private InternalTopics() {
    }

    /** Creates {@code topic} with one partition, replication factor min(3, brokers) and the given retention. */
    static void ensure(Admin admin, String topic, long retentionMs, String clusterName) throws Exception {
        if (admin.listTopics().names().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).contains(topic)) {
            return;
        }
        int brokers = admin.describeCluster().nodes().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).size();
        Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);
        configs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retentionMs));
        NewTopic newTopic = new NewTopic(topic, 1, (short) Math.max(1, Math.min(3, brokers))).configs(configs);
        try {
            admin.createTopics(Collections.singleton(newTopic)).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            log.info("Created topic '{}' on the {} cluster", topic, clusterName);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }
}
