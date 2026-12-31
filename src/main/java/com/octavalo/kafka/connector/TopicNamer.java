package com.octavalo.kafka.connector;

import java.util.regex.Pattern;

import static com.octavalo.kafka.connector.CustomSourceConnectorConfig.TOPIC_PLACEHOLDER;

/** Maps source topic names to target topic names (topic.rename.format, or the legacy target.topic). */
final class TopicNamer {

    private static final Pattern LEGAL_TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

    private final String format;
    private final String legacySource;
    private final String legacyTarget;

    TopicNamer(CustomSourceConnectorConfig config) {
        this.format = config.getTopicRenameFormat();
        this.legacyTarget = config.getLegacyTargetTopic();
        String source = config.getString(CustomSourceConnectorConfig.SOURCE_TOPIC_CONFIG);
        this.legacySource = source == null ? null : source.trim();
    }

    String targetTopic(String sourceTopic) {
        if (legacyTarget != null && sourceTopic.equals(legacySource)) {
            return legacyTarget;
        }
        return format.replace(TOPIC_PLACEHOLDER, sourceTopic);
    }

    /** Whether target topics keep the source topic's name. */
    boolean isIdentity() {
        if (legacyTarget != null) {
            return legacyTarget.equals(legacySource);
        }
        return TOPIC_PLACEHOLDER.equals(format);
    }

    /** True if the name could be a legal Kafka topic name. */
    static boolean isLegalTopicName(String name) {
        return LEGAL_TOPIC.matcher(name).matches() && !".".equals(name) && !"..".equals(name);
    }

    /**
     * Pattern matching every name this namer can produce, or null when names are unchanged.
     * Used on a single cluster so the connector never replicates its own output again.
     */
    Pattern outputPattern() {
        if (isIdentity()) {
            return null;
        }
        if (legacyTarget != null) {
            return Pattern.compile(Pattern.quote(legacyTarget));
        }
        StringBuilder regex = new StringBuilder();
        String rest = format;
        int index;
        while ((index = rest.indexOf(TOPIC_PLACEHOLDER)) >= 0) {
            if (index > 0) {
                regex.append(Pattern.quote(rest.substring(0, index)));
            }
            regex.append(".+");
            rest = rest.substring(index + TOPIC_PLACEHOLDER.length());
        }
        if (!rest.isEmpty()) {
            regex.append(Pattern.quote(rest));
        }
        return Pattern.compile(regex.toString());
    }
}
