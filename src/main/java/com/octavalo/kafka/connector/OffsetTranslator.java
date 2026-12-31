package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Translates consumer group offsets from the source cluster to the target cluster, so consumers can fail over.
 * Runs in the connector, on a schedule:
 * <ol>
 *   <li>reads new offset syncs (written by the tasks) from the syncs topic on the target cluster;</li>
 *   <li>for every selected source group, translates its committed offsets on replicated topics;</li>
 *   <li>writes them to the same group on the target cluster, if the group has no active members there and
 *       only where this moves the group forward.</li>
 * </ol>
 */
final class OffsetTranslator implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OffsetTranslator.class);
    private static final long TIMEOUT_MS = 30_000;
    /** Sync records are small and only needed for recent offsets. */
    static final long SYNCS_RETENTION_MS = TimeUnit.DAYS.toMillis(1);

    /** Consumer group operations on both clusters; an interface so the translation logic can be tested alone. */
    interface Groups {
        Collection<String> sourceGroups() throws Exception;

        Map<TopicPartition, Long> sourceOffsets(String group) throws Exception;

        /** True when the group has no active members on the target (or does not exist there). */
        boolean inactiveOnTarget(String group) throws Exception;

        Map<TopicPartition, Long> targetOffsets(String group) throws Exception;

        void writeTargetOffsets(String group, Map<TopicPartition, Long> offsets) throws Exception;
    }

    private final OffsetSyncs.Store store = new OffsetSyncs.Store();
    private final Groups groups;
    private final TopicNamer namer;
    private final Supplier<Set<String>> replicatedTopics;
    private final List<Pattern> include;
    private final List<Pattern> exclude;
    private final String ownGroup;
    private final Consumer<byte[], byte[]> syncsConsumer;
    private final String syncsTopic;

    OffsetTranslator(Groups groups, TopicNamer namer, Supplier<Set<String>> replicatedTopics, List<Pattern> include,
                     List<Pattern> exclude, String ownGroup, Consumer<byte[], byte[]> syncsConsumer, String syncsTopic) {
        this.groups = groups;
        this.namer = namer;
        this.replicatedTopics = replicatedTopics;
        this.include = include;
        this.exclude = exclude;
        this.ownGroup = ownGroup;
        this.syncsConsumer = syncsConsumer;
        this.syncsTopic = syncsTopic;
    }

    /** Builds a translator talking to real clusters. */
    static OffsetTranslator create(CustomSourceConnectorConfig config, TopicNamer namer, Admin sourceAdmin,
                                   Admin targetAdmin, Supplier<Set<String>> replicatedTopics, String syncsTopic,
                                   Function<Properties, Consumer<byte[], byte[]>> consumerFactory) {
        Properties props = config.getTargetAdminProperties();
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        props.remove(ConsumerConfig.GROUP_ID_CONFIG);
        Consumer<byte[], byte[]> consumer = consumerFactory.apply(props);
        return new OffsetTranslator(new AdminGroups(sourceAdmin, targetAdmin), namer, replicatedTopics,
                config.getOffsetTranslationGroups(), config.getOffsetTranslationGroupsExclude(),
                config.getSourceGroupId(), consumer, syncsTopic);
    }

    static Consumer<byte[], byte[]> defaultConsumer(Properties props) {
        return new KafkaConsumer<>(props);
    }

    /** Creates the syncs topic on the target cluster when it does not exist yet. */
    static void ensureSyncsTopic(Admin targetAdmin, String topic) throws Exception {
        if (targetAdmin.listTopics().names().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).contains(topic)) {
            return;
        }
        int brokers = targetAdmin.describeCluster().nodes().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).size();
        Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);
        configs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(SYNCS_RETENTION_MS));
        NewTopic newTopic = new NewTopic(topic, 1, (short) Math.max(1, Math.min(3, brokers))).configs(configs);
        try {
            targetAdmin.createTopics(Collections.singleton(newTopic)).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            log.info("Created offset syncs topic '{}' on the target cluster", topic);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }

    OffsetSyncs.Store store() {
        return store;
    }

    /** One scheduled run: catch up on syncs, then translate. Errors are logged; the next run tries again. */
    void run() {
        try {
            readSyncs();
            translateGroups();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Consumer offset translation failed, will retry: {}", e.getMessage());
        }
    }

    /** Reads the syncs topic up to its current end. */
    void readSyncs() {
        if (syncsConsumer == null) {
            return;
        }
        if (syncsConsumer.assignment().isEmpty()) {
            List<TopicPartition> partitions = new ArrayList<>();
            syncsConsumer.partitionsFor(syncsTopic, Duration.ofMillis(TIMEOUT_MS))
                    .forEach(info -> partitions.add(new TopicPartition(info.topic(), info.partition())));
            if (partitions.isEmpty()) {
                return;
            }
            syncsConsumer.assign(partitions);
            syncsConsumer.seekToBeginning(partitions);
        }
        Map<TopicPartition, Long> end = syncsConsumer.endOffsets(syncsConsumer.assignment(), Duration.ofMillis(TIMEOUT_MS));
        long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        int read = 0;
        while (!caughtUp(end) && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<byte[], byte[]> record : syncsConsumer.poll(Duration.ofMillis(500))) {
                OffsetSyncs.Sync sync = OffsetSyncs.decode(record.key(), record.value());
                if (sync != null) {
                    store.add(sync);
                    read++;
                }
            }
        }
        log.debug("Read {} offset syncs", read);
    }

    private boolean caughtUp(Map<TopicPartition, Long> end) {
        for (Map.Entry<TopicPartition, Long> entry : end.entrySet()) {
            if (syncsConsumer.position(entry.getKey(), Duration.ofMillis(TIMEOUT_MS)) < entry.getValue()) {
                return false;
            }
        }
        return true;
    }

    /** Translates every selected group; returns the offsets written per group (for tests and logging). */
    Map<String, Map<TopicPartition, Long>> translateGroups() throws Exception {
        Set<String> topics = replicatedTopics.get();
        Map<String, Map<TopicPartition, Long>> written = new HashMap<>();
        for (String group : groups.sourceGroups()) {
            if (!selected(group)) {
                continue;
            }
            try {
                Map<TopicPartition, Long> offsets = translateGroup(group, topics);
                if (!offsets.isEmpty()) {
                    written.put(group, offsets);
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                log.warn("Could not translate offsets of consumer group '{}': {}", group, e.getMessage());
            }
        }
        return written;
    }

    boolean selected(String group) {
        if (group.equals(ownGroup)) {
            return false;
        }
        for (Pattern pattern : exclude) {
            if (pattern.matcher(group).matches()) {
                return false;
            }
        }
        for (Pattern pattern : include) {
            if (pattern.matcher(group).matches()) {
                return true;
            }
        }
        return false;
    }

    private Map<TopicPartition, Long> translateGroup(String group, Set<String> topics) throws Exception {
        Map<TopicPartition, Long> translated = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : groups.sourceOffsets(group).entrySet()) {
            TopicPartition source = entry.getKey();
            if (!topics.contains(source.topic())) {
                continue;
            }
            OptionalLong target = store.translate(source, entry.getValue());
            if (target.isPresent()) {
                translated.put(new TopicPartition(namer.targetTopic(source.topic()), source.partition()), target.getAsLong());
            } else {
                log.debug("No offset sync for {} at or before offset {} yet (group '{}')", source, entry.getValue(), group);
            }
        }
        if (translated.isEmpty()) {
            return translated;
        }
        if (!groups.inactiveOnTarget(group)) {
            log.debug("Consumer group '{}' is active on the target cluster; not changing its offsets", group);
            return Collections.emptyMap();
        }
        // Never move a group backwards: consumers may already have read further on the target
        Map<TopicPartition, Long> existing = groups.targetOffsets(group);
        translated.entrySet().removeIf(e -> existing.containsKey(e.getKey()) && existing.get(e.getKey()) >= e.getValue());
        if (!translated.isEmpty()) {
            groups.writeTargetOffsets(group, translated);
            log.info("Translated offsets of consumer group '{}' to the target cluster: {}", group, translated);
        }
        return translated;
    }

    @Override
    public void close() {
        if (syncsConsumer != null) {
            try {
                syncsConsumer.close(Duration.ofSeconds(10));
            } catch (Exception e) {
                log.warn("Error closing the offset syncs consumer: {}", e.getMessage());
            }
        }
    }

    /** {@link Groups} backed by Admin clients for both clusters. */
    static final class AdminGroups implements Groups {
        private final Admin source;
        private final Admin target;

        AdminGroups(Admin source, Admin target) {
            this.source = source;
            this.target = target;
        }

        @Override
        public Collection<String> sourceGroups() throws Exception {
            List<String> names = new ArrayList<>();
            for (ConsumerGroupListing listing : source.listConsumerGroups().all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                names.add(listing.groupId());
            }
            return names;
        }

        @Override
        public Map<TopicPartition, Long> sourceOffsets(String group) throws Exception {
            return offsets(source, group);
        }

        @Override
        public boolean inactiveOnTarget(String group) throws Exception {
            ConsumerGroupDescription description = target.describeConsumerGroups(Collections.singleton(group))
                    .describedGroups().get(group).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            ConsumerGroupState state = description.state();
            return state == ConsumerGroupState.EMPTY || state == ConsumerGroupState.DEAD;
        }

        @Override
        public Map<TopicPartition, Long> targetOffsets(String group) throws Exception {
            return offsets(target, group);
        }

        @Override
        public void writeTargetOffsets(String group, Map<TopicPartition, Long> offsets) throws Exception {
            Map<TopicPartition, OffsetAndMetadata> request = new HashMap<>();
            offsets.forEach((tp, offset) -> request.put(tp, new OffsetAndMetadata(offset)));
            target.alterConsumerGroupOffsets(group, request).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }

        private static Map<TopicPartition, Long> offsets(Admin admin, String group) throws Exception {
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            Map<TopicPartition, Long> result = new HashMap<>();
            committed.forEach((tp, offset) -> {
                if (offset != null) {
                    result.put(tp, offset.offset());
                }
            });
            return result;
        }
    }
}
