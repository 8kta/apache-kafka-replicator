package com.octavalo.kafka.connector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** Decides which source topics are replicated (topics, topics.regex, topics.exclude). */
final class TopicSelector {

    private static final Logger log = LoggerFactory.getLogger(TopicSelector.class);

    /** Never replicated unless named explicitly in topics / source.topic. */
    static final List<Pattern> INTERNAL_TOPICS = Arrays.asList(
            Pattern.compile("__.*"),
            Pattern.compile("_connect.*"),
            Pattern.compile("connect-(configs|offsets|status)"),
            Pattern.compile("_schemas"),
            Pattern.compile("_confluent.*"),
            // the replicator's offset syncs, and the Connect topics of the Docker image's defaults
            Pattern.compile("_replicator-.*"),
            Pattern.compile("_kafka-replicator-.*"));

    private final Set<String> literal;
    private final Pattern regex;
    private final List<Pattern> exclude;
    /** On a single cluster: names the connector itself produces, which must never be replicated again. */
    private final Pattern ownOutput;

    TopicSelector(CustomSourceConnectorConfig config, TopicNamer namer, boolean sameCluster) {
        this.literal = new LinkedHashSet<>(config.getTopics());
        this.regex = config.getTopicsRegex();
        this.exclude = config.getTopicsExclude();
        this.ownOutput = sameCluster ? namer.outputPattern() : null;
    }

    /** Whether selecting topics requires listing the source cluster's topics. */
    boolean needsListing() {
        return regex != null;
    }

    /** Selection when the source cluster's topics are not listed: the explicitly named topics. */
    Set<String> literalTopics() {
        Set<String> selected = new TreeSet<>();
        for (String topic : literal) {
            if (!excluded(topic, true)) {
                selected.add(topic);
            }
        }
        return selected;
    }

    /** Selection among the topics that exist on the source cluster. */
    Set<String> select(Collection<String> existingTopics) {
        Set<String> selected = new TreeSet<>();
        for (String topic : existingTopics) {
            if (matches(topic)) {
                selected.add(topic);
            }
        }
        for (String topic : literal) {
            if (!existingTopics.contains(topic) && !excluded(topic, true)) {
                log.warn("Source topic '{}' does not exist yet; it will be replicated once it is created", topic);
            }
        }
        return selected;
    }

    boolean matches(String topic) {
        boolean named = literal.contains(topic);
        if (!named && (regex == null || !regex.matcher(topic).matches())) {
            return false;
        }
        return !excluded(topic, named);
    }

    private boolean excluded(String topic, boolean named) {
        if (ownOutput != null && ownOutput.matcher(topic).matches()) {
            return true;
        }
        for (Pattern pattern : exclude) {
            if (pattern.matcher(topic).matches()) {
                return true;
            }
        }
        if (!named) {
            for (Pattern pattern : INTERNAL_TOPICS) {
                if (pattern.matcher(topic).matches()) {
                    return true;
                }
            }
        }
        return false;
    }
}
