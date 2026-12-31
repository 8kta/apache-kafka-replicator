package com.octavalo.kafka.connector;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class OffsetTranslatorTest {

    /** Consumer groups on both clusters, in memory. */
    private static class FakeGroups implements OffsetTranslator.Groups {
        final Map<String, Map<TopicPartition, Long>> source = new HashMap<>();
        final Map<String, Map<TopicPartition, Long>> target = new HashMap<>();
        final Set<String> activeOnTarget = new HashSet<>();

        @Override
        public Collection<String> sourceGroups() {
            return source.keySet();
        }

        @Override
        public Map<TopicPartition, Long> sourceOffsets(String group) {
            return source.getOrDefault(group, Collections.emptyMap());
        }

        @Override
        public boolean inactiveOnTarget(String group) {
            return !activeOnTarget.contains(group);
        }

        @Override
        public Map<TopicPartition, Long> targetOffsets(String group) {
            return target.getOrDefault(group, Collections.emptyMap());
        }

        @Override
        public void writeTargetOffsets(String group, Map<TopicPartition, Long> offsets) {
            target.computeIfAbsent(group, g -> new HashMap<>()).putAll(offsets);
        }
    }

    private FakeGroups groups;
    private OffsetTranslator translator;
    private Set<String> replicated;

    private static TopicPartition tp(String topic, int partition) {
        return new TopicPartition(topic, partition);
    }

    private static Map<TopicPartition, Long> offsets(Object... topicPartitionOffset) {
        Map<TopicPartition, Long> map = new HashMap<>();
        for (int i = 0; i < topicPartitionOffset.length; i += 3) {
            map.put(tp((String) topicPartitionOffset[i], (Integer) topicPartitionOffset[i + 1]),
                    ((Number) topicPartitionOffset[i + 2]).longValue());
        }
        return map;
    }

    @BeforeEach
    void setUp() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "source:9092");
        props.put("topics.regex", ".*");
        props.put("topic.rename.format", "dc1.${topic}");
        CustomSourceConnectorConfig config = new CustomSourceConnectorConfig(props);
        groups = new FakeGroups();
        replicated = new HashSet<>(Arrays.asList("orders", "payments"));
        List<Pattern> include = Collections.singletonList(Pattern.compile(".*"));
        List<Pattern> exclude = Collections.singletonList(Pattern.compile("connect-.*"));
        translator = new OffsetTranslator(groups, new TopicNamer(config), () -> replicated, include, exclude,
                "replicator", null, "_replicator-offset-syncs.test");
        OffsetSyncs.Store store = translator.store();
        store.add(new OffsetSyncs.Sync(tp("orders", 0), 100, 140));
        store.add(new OffsetSyncs.Sync(tp("orders", 1), 50, 50));
        store.add(new OffsetSyncs.Sync(tp("payments", 0), 10, 12));
    }

    @Test
    @DisplayName("Committed offsets are translated to the renamed target topic, same partition")
    void translatesToTargetTopic() throws Exception {
        groups.source.put("billing", offsets("orders", 0, 100, "orders", 1, 80, "payments", 0, 10));
        translator.translateGroups();
        assertEquals(offsets("dc1.orders", 0, 140, "dc1.orders", 1, 51, "dc1.payments", 0, 12), groups.target.get("billing"));
    }

    @Test
    @DisplayName("The replicator's own group, excluded groups and topics that aren't replicated are left out")
    void selection() throws Exception {
        groups.source.put("replicator", offsets("orders", 0, 100));
        groups.source.put("connect-sink", offsets("orders", 0, 100));
        groups.source.put("analytics", offsets("orders", 0, 100, "audit-log", 0, 7));
        translator.translateGroups();
        assertNull(groups.target.get("replicator"));
        assertNull(groups.target.get("connect-sink"));
        assertEquals(offsets("dc1.orders", 0, 140), groups.target.get("analytics"));
        assertFalse(translator.selected("replicator"));
        assertTrue(translator.selected("analytics"));
    }

    @Test
    @DisplayName("A group with active members on the target is not touched")
    void activeGroupLeftAlone() throws Exception {
        groups.source.put("billing", offsets("orders", 0, 100));
        groups.activeOnTarget.add("billing");
        assertTrue(translator.translateGroups().isEmpty());
        assertNull(groups.target.get("billing"));
    }

    @Test
    @DisplayName("Offsets on the target are never moved backwards")
    void neverBackwards() throws Exception {
        groups.source.put("billing", offsets("orders", 0, 100, "orders", 1, 80));
        groups.target.put("billing", offsets("dc1.orders", 0, 500, "dc1.orders", 1, 10));
        Map<String, Map<TopicPartition, Long>> written = translator.translateGroups();
        assertEquals(offsets("dc1.orders", 1, 51), written.get("billing"), "only the partition that moves forward");
        assertEquals(500L, groups.target.get("billing").get(tp("dc1.orders", 0)));
    }

    @Test
    @DisplayName("Offsets older than every known sync are not translated")
    void tooOld() throws Exception {
        groups.source.put("slow", offsets("orders", 0, 5));
        assertTrue(translator.translateGroups().isEmpty());
        assertNull(groups.target.get("slow"));
    }

    @Test
    @DisplayName("A failure for one group doesn't stop the others")
    void failureIsolated() throws Exception {
        FakeGroups failing = new FakeGroups() {
            @Override
            public Map<TopicPartition, Long> sourceOffsets(String group) {
                if (group.equals("broken")) {
                    throw new IllegalStateException("boom");
                }
                return super.sourceOffsets(group);
            }
        };
        failing.source.put("broken", offsets("orders", 0, 100));
        failing.source.put("fine", offsets("orders", 0, 100));
        OffsetTranslator t = new OffsetTranslator(failing, new TopicNamer(new CustomSourceConnectorConfig(Map.of(
                "source.bootstrap.servers", "s:9092", "topics", "orders"))), () -> replicated,
                Collections.singletonList(Pattern.compile(".*")), Collections.emptyList(), "replicator", null, "syncs");
        t.store().add(new OffsetSyncs.Sync(tp("orders", 0), 100, 100));
        t.translateGroups();
        assertEquals(offsets("orders", 0, 100), failing.target.get("fine"));
    }
}
