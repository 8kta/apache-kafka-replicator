package com.octavalo.kafka.connector;

import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.*;

/** Topic selection (topics, topics.regex, topics.exclude) and renaming (topic.rename.format). */
class TopicNamerAndSelectorTest {

    private static final List<String> CLUSTER_TOPICS = Arrays.asList(
            "orders", "orders-eu", "orders-us", "orders-test", "payments", "__consumer_offsets",
            "_connect-offsets", "connect-configs", "_schemas", "_confluent-metrics", "orders.replica");

    private static Map<String, String> props(String... keyValues) {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "localhost:9092");
        for (int i = 0; i < keyValues.length; i += 2) {
            props.put(keyValues[i], keyValues[i + 1]);
        }
        return props;
    }

    private static CustomSourceConnectorConfig config(String... keyValues) {
        return new CustomSourceConnectorConfig(props(keyValues));
    }

    private static Set<String> select(boolean sameCluster, String... keyValues) {
        CustomSourceConnectorConfig config = config(keyValues);
        return new TopicSelector(config, new TopicNamer(config), sameCluster).select(CLUSTER_TOPICS);
    }

    private static Set<String> set(String... names) {
        return new TreeSet<>(Arrays.asList(names));
    }

    // ------------------------------------------------------------------ selection

    @Test
    @DisplayName("topics selects exactly the named topics that exist")
    void literalTopics() {
        assertEquals(set("orders", "payments"), select(false, "topics", "orders,payments,missing"));
    }

    @Test
    @DisplayName("source.topic still works and combines with topics")
    void legacySourceTopic() {
        assertEquals(set("orders", "payments"), select(false, "source.topic", "orders", "topics", "payments",
                "topic.rename.format", "${topic}"));
    }

    @Test
    @DisplayName("topics.regex must match the whole topic name")
    void regexMatchesWholeName() {
        assertEquals(set("orders-eu", "orders-us", "orders-test"), select(false, "topics.regex", "orders-.*"));
        assertEquals(set(), select(false, "topics.regex", "rders"));
    }

    @Test
    @DisplayName("topics.exclude removes topics matched by topics.regex or named in topics")
    void excludeWins() {
        assertEquals(set("orders-eu", "orders-us"), select(false, "topics.regex", "orders-.*", "topics.exclude", ".*-test"));
        assertEquals(set("payments"), select(false, "topics", "orders,payments", "topics.exclude", "orders"));
    }

    @Test
    @DisplayName("Internal topics are never matched by a regex")
    void internalTopicsExcludedFromRegex() {
        Set<String> all = select(false, "topics.regex", ".*");
        for (String internal : Arrays.asList("__consumer_offsets", "_connect-offsets", "connect-configs", "_schemas", "_confluent-metrics")) {
            assertFalse(all.contains(internal), internal + " should be excluded");
        }
        assertTrue(all.contains("orders"));
    }

    @Test
    @DisplayName("An internal topic can still be replicated by naming it explicitly")
    void internalTopicCanBeNamed() {
        assertEquals(set("_schemas"), select(false, "topics", "_schemas"));
    }

    @Test
    @DisplayName("Without listing, the literal selection is the named topics minus excludes")
    void literalSelectionWithoutListing() {
        CustomSourceConnectorConfig config = config("topics", "a,b,c", "topics.exclude", "b");
        TopicSelector selector = new TopicSelector(config, new TopicNamer(config), false);
        assertFalse(selector.needsListing());
        assertEquals(set("a", "c"), selector.literalTopics());
    }

    @Test
    @DisplayName("Same cluster: topics the connector produces are never selected again")
    void sameClusterExcludesOwnOutput() {
        Set<String> selected = select(true, "topics.regex", "orders.*", "topic.rename.format", "${topic}.replica");
        assertFalse(selected.contains("orders.replica"), "would copy orders.replica to orders.replica.replica");
        assertTrue(selected.contains("orders"));
        // On different clusters a topic that merely looks like an output is a normal topic
        assertTrue(select(false, "topics.regex", "orders.*", "topic.rename.format", "${topic}.replica").contains("orders.replica"));
    }

    // ------------------------------------------------------------------ renaming

    @Test
    @DisplayName("topic.rename.format replaces ${topic}, also more than once")
    void renameFormat() {
        assertEquals("dc1.orders", new TopicNamer(config("topics", "orders", "topic.rename.format", "dc1.${topic}")).targetTopic("orders"));
        assertEquals("orders-orders", new TopicNamer(config("topics", "orders", "topic.rename.format", "${topic}-${topic}")).targetTopic("orders"));
    }

    @Test
    @DisplayName("Default format keeps the source name")
    void defaultFormatIsIdentity() {
        TopicNamer namer = new TopicNamer(config("topics", "orders"));
        assertEquals("orders", namer.targetTopic("orders"));
        assertTrue(namer.isIdentity());
        assertNull(namer.outputPattern());
    }

    @Test
    @DisplayName("Legacy target.topic renames source.topic")
    void legacyTargetTopic() {
        TopicNamer namer = new TopicNamer(config("source.topic", "orders", "target.topic", "orders-copy"));
        assertEquals("orders-copy", namer.targetTopic("orders"));
        assertFalse(namer.isIdentity());
        assertTrue(namer.outputPattern().matcher("orders-copy").matches());
    }

    @Test
    @DisplayName("The output pattern matches only names the format can produce")
    void outputPattern() {
        TopicNamer namer = new TopicNamer(config("topics.regex", ".*", "topic.rename.format", "dc1.${topic}.v2"));
        assertTrue(namer.outputPattern().matcher("dc1.orders.v2").matches());
        assertFalse(namer.outputPattern().matcher("dc1Xorders.v2").matches(), "dots must be literal");
        assertFalse(namer.outputPattern().matcher("orders").matches());
    }

    @Test
    @DisplayName("Illegal target names are detected")
    void legalNames() {
        assertTrue(TopicNamer.isLegalTopicName("orders.replica-1_x"));
        assertFalse(TopicNamer.isLegalTopicName("orders/replica"));
        assertFalse(TopicNamer.isLegalTopicName(".."));
        assertFalse(TopicNamer.isLegalTopicName(new String(new char[250]).replace('\0', 'a')));
    }

    // ------------------------------------------------------------------ validation

    @Test
    @DisplayName("At least one of source.topic, topics or topics.regex is required")
    void selectionRequired() {
        ConfigException e = assertThrows(ConfigException.class, () -> config());
        assertTrue(e.getMessage().contains("source.topic"), e.getMessage());
    }

    @Test
    @DisplayName("An invalid regex is rejected with its property name")
    void invalidRegexRejected() {
        ConfigException e = assertThrows(ConfigException.class, () -> config("topics.regex", "orders-("));
        assertTrue(e.getMessage().contains("topics.regex"), e.getMessage());
        assertThrows(ConfigException.class, () -> config("topics", "a", "topics.exclude", "[x"));
    }

    @Test
    @DisplayName("A rename format without ${topic} is rejected when several topics can match")
    void formatNeedsPlaceholderForManyTopics() {
        assertThrows(ConfigException.class, () -> config("topics.regex", "orders-.*", "topic.rename.format", "all-orders"));
        assertThrows(ConfigException.class, () -> config("topics", "a,b", "topic.rename.format", "all"));
        assertDoesNotThrow(() -> config("topics", "a", "topic.rename.format", "renamed-a"));
    }

    @Test
    @DisplayName("target.topic only works with source.topic alone")
    void legacyTargetTopicRestrictions() {
        assertThrows(ConfigException.class, () -> config("topics.regex", ".*", "target.topic", "x"));
        assertThrows(ConfigException.class, () -> config("source.topic", "a", "topics", "b", "target.topic", "x"));
        assertThrows(ConfigException.class, () -> config("source.topic", "a", "target.topic", "x", "topic.rename.format", "${topic}.y"));
    }

    @Test
    @DisplayName("Explicitly enabling topic management without target.bootstrap.servers is rejected")
    void topicManagementNeedsTarget() {
        for (String key : Arrays.asList("topic.auto.create", "topic.auto.resize", "topic.config.sync")) {
            ConfigException e = assertThrows(ConfigException.class, () -> config("topics", "a", key, "true"));
            assertTrue(e.getMessage().contains("target.bootstrap.servers"), e.getMessage());
        }
        CustomSourceConnectorConfig defaults = config("topics", "a");
        assertFalse(defaults.getTopicAutoCreate(), "on by default, but inactive without a target cluster");
        assertFalse(defaults.getTopicConfigSync());
    }

    @Test
    @DisplayName("Topic management settings are validated")
    void topicManagementValidation() {
        assertThrows(ConfigException.class, () -> config("topics", "a", "topic.poll.interval.ms", "10"));
        assertThrows(ConfigException.class, () -> config("topics", "a", "topic.replication.factor", "0"));
        assertThrows(ConfigException.class, () -> config("topics", "a", "topic.timestamp.type", "Wallclock"));
        assertDoesNotThrow(() -> config("topics", "a", "topic.timestamp.type", "LogAppendTime"));
    }

    @Test
    @DisplayName("topic.auto.resize is only active with preserve.partitions=true")
    void autoResizeNeedsPreservePartitions() {
        assertTrue(config("topics", "a", "target.bootstrap.servers", "t:9092").getTopicAutoResize());
        assertFalse(config("topics", "a", "target.bootstrap.servers", "t:9092", "preserve.partitions", "false").getTopicAutoResize());
    }
}
