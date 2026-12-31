package com.octavalo.kafka.connector;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

public class CustomSourceConnectorConfig extends AbstractConfig {

    private static final Logger log = LoggerFactory.getLogger(CustomSourceConnectorConfig.class);

    public static final String SOURCE_BOOTSTRAP_SERVERS_CONFIG = "source.bootstrap.servers";
    private static final String SOURCE_BOOTSTRAP_SERVERS_DOC = "Source Kafka cluster bootstrap servers";

    public static final String SOURCE_TOPIC_CONFIG = "source.topic";
    private static final String SOURCE_TOPIC_DOC = "A single source topic to replicate (kept for compatibility; "
            + "same as topics=<name>)";

    public static final String TARGET_TOPIC_CONFIG = "target.topic";
    private static final String TARGET_TOPIC_DOC = "Target topic name for source.topic (kept for compatibility). "
            + "Only valid with source.topic alone; use topic.rename.format otherwise";

    public static final String TOPICS_CONFIG = "topics";
    private static final String TOPICS_DOC = "Comma-separated list of source topic names to replicate";

    public static final String TOPICS_REGEX_CONFIG = "topics.regex";
    private static final String TOPICS_REGEX_DOC = "Java regular expression; every source topic whose whole name "
            + "matches is replicated. New matching topics are picked up every topic.poll.interval.ms";

    public static final String TOPICS_EXCLUDE_CONFIG = "topics.exclude";
    private static final String TOPICS_EXCLUDE_DOC = "Comma-separated list of regular expressions; matching topics "
            + "are never replicated, even if listed in topics or matched by topics.regex. Internal topics "
            + "(__*, _connect*, connect-configs/offsets/status, _schemas, _confluent*) are always excluded "
            + "unless named explicitly in topics or source.topic";

    public static final String TOPIC_RENAME_FORMAT_CONFIG = "topic.rename.format";
    public static final String TOPIC_PLACEHOLDER = "${topic}";
    private static final String TOPIC_RENAME_FORMAT_DOC = "Name of the target topic; " + "${topic}"
            + " is replaced by the source topic name, e.g. ${topic}.replica";

    public static final String TOPIC_POLL_INTERVAL_MS_CONFIG = "topic.poll.interval.ms";
    private static final String TOPIC_POLL_INTERVAL_MS_DOC = "How often the connector looks for new or removed "
            + "source topics and, when a target cluster is configured, creates, expands and syncs target topics";
    private static final long TOPIC_POLL_INTERVAL_MS_DEFAULT = 120_000L;

    public static final String TOPIC_AUTO_CREATE_CONFIG = "topic.auto.create";
    private static final String TOPIC_AUTO_CREATE_DOC = "Create missing target topics with the source topic's "
            + "partition count, replication factor and topic-level configs. Requires target.bootstrap.servers";

    public static final String TOPIC_AUTO_RESIZE_CONFIG = "topic.auto.resize";
    private static final String TOPIC_AUTO_RESIZE_DOC = "With preserve.partitions=true, add partitions to a target "
            + "topic that has fewer partitions than its source topic. Requires target.bootstrap.servers";

    public static final String TOPIC_CONFIG_SYNC_CONFIG = "topic.config.sync";
    private static final String TOPIC_CONFIG_SYNC_DOC = "Copy topic-level config overrides from source topics to "
            + "target topics, checking every topic.poll.interval.ms. Requires target.bootstrap.servers";

    public static final String TOPIC_CONFIG_SYNC_EXCLUDE_CONFIG = "topic.config.sync.exclude";
    private static final String TOPIC_CONFIG_SYNC_EXCLUDE_DOC = "Comma-separated topic config names that are never "
            + "copied to target topics, in addition to the built-in cluster-specific ones";

    public static final String TOPIC_REPLICATION_FACTOR_CONFIG = "topic.replication.factor";
    private static final String TOPIC_REPLICATION_FACTOR_DOC = "Replication factor for created target topics. "
            + "-1 (default) uses the source topic's replication factor, capped at the number of target brokers";

    public static final String TOPIC_TIMESTAMP_TYPE_CONFIG = "topic.timestamp.type";
    private static final String TOPIC_TIMESTAMP_TYPE_DOC = "message.timestamp.type for created target topics "
            + "(CreateTime or LogAppendTime). Unset (default) copies the source topic's setting. When set, it is "
            + "also enforced by config sync";

    public static final String SOURCE_GROUP_ID_CONFIG = "source.group.id";
    private static final String SOURCE_GROUP_ID_DOC = "Consumer group ID for source cluster";
    private static final String SOURCE_GROUP_ID_DEFAULT = "kafka-replicator-connector";

    public static final String POLL_TIMEOUT_MS_CONFIG = "poll.timeout.ms";
    private static final String POLL_TIMEOUT_MS_DOC = "Timeout in milliseconds for polling source cluster";
    private static final int POLL_TIMEOUT_MS_DEFAULT = 1000;

    public static final String MAX_POLL_RECORDS_CONFIG = "max.poll.records";
    private static final String MAX_POLL_RECORDS_DOC = "Maximum number of records to poll in a single batch";
    private static final int MAX_POLL_RECORDS_DEFAULT = 500;

    public static final String SOURCE_SECURITY_PROTOCOL_CONFIG = "source.security.protocol";
    private static final String SOURCE_SECURITY_PROTOCOL_DOC = "Security protocol for source cluster (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)";
    private static final String SOURCE_SECURITY_PROTOCOL_DEFAULT = "PLAINTEXT";

    public static final String SOURCE_SASL_MECHANISM_CONFIG = "source.sasl.mechanism";
    private static final String SOURCE_SASL_MECHANISM_DOC = "SASL mechanism for source cluster authentication";

    public static final String SOURCE_SASL_JAAS_CONFIG = "source.sasl.jaas.config";
    private static final String SOURCE_SASL_JAAS_CONFIG_DOC = "JAAS configuration for source cluster SASL authentication";

    public static final String SOURCE_SASL_USERNAME_CONFIG = "source.sasl.username";
    private static final String SOURCE_SASL_USERNAME_DOC = "Username for SASL authentication (used to build JAAS config if source.sasl.jaas.config is not provided)";

    public static final String SOURCE_SASL_PASSWORD_CONFIG = "source.sasl.password";
    private static final String SOURCE_SASL_PASSWORD_DOC = "Password for SASL authentication (used to build JAAS config if source.sasl.jaas.config is not provided)";

    public static final String SOURCE_SSL_TRUSTSTORE_LOCATION_CONFIG = "source.ssl.truststore.location";
    private static final String SOURCE_SSL_TRUSTSTORE_LOCATION_DOC = "Location of the truststore file for SSL";

    public static final String SOURCE_SSL_TRUSTSTORE_PASSWORD_CONFIG = "source.ssl.truststore.password";
    private static final String SOURCE_SSL_TRUSTSTORE_PASSWORD_DOC = "Password for the truststore";

    public static final String SOURCE_SSL_KEYSTORE_LOCATION_CONFIG = "source.ssl.keystore.location";
    private static final String SOURCE_SSL_KEYSTORE_LOCATION_DOC = "Location of the keystore file for SSL";

    public static final String SOURCE_SSL_KEYSTORE_PASSWORD_CONFIG = "source.ssl.keystore.password";
    private static final String SOURCE_SSL_KEYSTORE_PASSWORD_DOC = "Password for the keystore";

    public static final String SOURCE_SSL_KEY_PASSWORD_CONFIG = "source.ssl.key.password";
    private static final String SOURCE_SSL_KEY_PASSWORD_DOC = "Password for the key in the keystore";

    public static final String PRESERVE_PARTITIONS_CONFIG = "preserve.partitions";
    private static final String PRESERVE_PARTITIONS_DOC = "Preserve source partition assignment in target topic";
    private static final boolean PRESERVE_PARTITIONS_DEFAULT = true;

    public static final String PRESERVE_TIMESTAMPS_CONFIG = "preserve.timestamps";
    private static final String PRESERVE_TIMESTAMPS_DOC = "Preserve original message timestamps";
    private static final boolean PRESERVE_TIMESTAMPS_DEFAULT = true;

    public static final String TARGET_BOOTSTRAP_SERVERS_CONFIG = "target.bootstrap.servers";
    private static final String TARGET_BOOTSTRAP_SERVERS_DOC = "Bootstrap servers of the target cluster. Optional. "
            + "When set and preserve.partitions=true, each task checks that the target topic has enough partitions "
            + "and fails with a clear error otherwise (without it, a too-small target topic makes the task stall silently). "
            + "Client settings for this check (security, SASL, SSL) are taken from properties prefixed with '"
            + "target.admin.', e.g. target.admin.security.protocol.";

    public static final String CONVERTER_CHECK_CONFIG = "converter.check";
    private static final String CONVERTER_CHECK_DOC = "Reject connector configs whose key.converter, value.converter "
            + "or header.converter is not org.apache.kafka.connect.converters.ByteArrayConverter. Any other converter "
            + "re-encodes the data instead of copying it byte for byte";
    public static final String BYTE_ARRAY_CONVERTER = "org.apache.kafka.connect.converters.ByteArrayConverter";

    public static final String PARTITION_ASSIGNMENT_CONFIG = "partition.assignment";
    public static final String ASSIGNMENT_GROUP = "group";
    public static final String ASSIGNMENT_STATIC = "static";
    private static final String PARTITION_ASSIGNMENT_DOC = "How source partitions are spread over tasks. 'group': tasks "
            + "share a consumer group and Kafka balances partitions between them (moves partitions of failed tasks). "
            + "'static': the connector gives each task a fixed set of partitions and reconfigures tasks when partitions "
            + "change; required for exactly-once delivery. Default: static when exactly.once.support=required, else group";
    /** Connect's own connector property for exactly-once source support (KIP-618). */
    public static final String EXACTLY_ONCE_SUPPORT_CONFIG = "exactly.once.support";

    // ------------------------------------------------------------------ failover (Phase 4)

    public static final String OFFSET_START_CONFIG = "offset.start";
    public static final String OFFSET_START_CONNECT = "connect";
    public static final String OFFSET_START_CONSUMER = "consumer";
    private static final String OFFSET_START_DOC = "Where a source partition starts. 'connect' (default): the offset "
            + "Kafka Connect stored for this connector, else the offset committed in source.group.id, else the "
            + "consumer's auto.offset.reset (earliest unless source.consumer.auto.offset.reset is set). 'consumer': the "
            + "offset committed in source.group.id first, then Connect's; use it to take over from another tool "
            + "that used that consumer group";

    public static final String SOURCE_OFFSET_COMMIT_CONFIG = "source.offset.commit";
    private static final String SOURCE_OFFSET_COMMIT_DOC = "Commit replication progress (offsets of records the "
            + "target acknowledged) to source.group.id on the source cluster every few seconds, so standard tools "
            + "such as kafka-consumer-groups.sh show the replicator's lag. Connect's own offsets stay authoritative "
            + "unless offset.start=consumer";

    public static final String PROVENANCE_HEADER_ENABLE_CONFIG = "provenance.header.enable";
    /** Header added to every copied record: "&lt;origin cluster id&gt;,&lt;topic&gt;,&lt;partition&gt;,&lt;offset&gt;". */
    public static final String PROVENANCE_HEADER = "__replicator.origin";
    private static final String PROVENANCE_HEADER_ENABLE_DOC = "Add a '" + PROVENANCE_HEADER + "' header with the "
            + "origin cluster ID, topic, partition and offset to every copied record (a record that already has one "
            + "keeps it), and skip records whose origin is the target cluster. This prevents loops when two "
            + "clusters replicate the same topics to each other. Requires target.bootstrap.servers";

    public static final String OFFSET_TRANSLATION_ENABLE_CONFIG = "offset.translation.enable";
    private static final String OFFSET_TRANSLATION_ENABLE_DOC = "Translate the committed offsets of source consumer "
            + "groups to the target topics, so consumers can fail over to the target cluster and continue where they "
            + "were. Offsets are written to the target only for groups with no active members there, and never "
            + "moved backwards. Requires target.bootstrap.servers and preserve.partitions=true";
    public static final String OFFSET_TRANSLATION_GROUPS_CONFIG = "offset.translation.groups";
    private static final String OFFSET_TRANSLATION_GROUPS_DOC = "Regular expressions of the consumer groups to "
            + "translate. Default: all groups";
    public static final String OFFSET_TRANSLATION_GROUPS_EXCLUDE_CONFIG = "offset.translation.groups.exclude";
    private static final String OFFSET_TRANSLATION_GROUPS_EXCLUDE_DOC = "Regular expressions of consumer groups "
            + "not to translate. The replicator's own source.group.id is always excluded";
    public static final String OFFSET_TRANSLATION_INTERVAL_MS_CONFIG = "offset.translation.interval.ms";
    private static final String OFFSET_TRANSLATION_INTERVAL_MS_DOC = "How often consumer group offsets are translated";
    public static final String OFFSET_TRANSLATION_SYNC_INTERVAL_MS_CONFIG = "offset.translation.sync.interval.ms";
    private static final String OFFSET_TRANSLATION_SYNC_INTERVAL_MS_DOC = "How often, at most, each task records "
            + "which target offset a source offset was copied to, per partition. After a failover, consumers re-read "
            + "at most about this much data per partition; smaller values write more syncs";
    public static final String OFFSET_TRANSLATION_SYNCS_TOPIC_CONFIG = "offset.translation.syncs.topic";
    private static final String OFFSET_TRANSLATION_SYNCS_TOPIC_DOC = "Topic on the target cluster where the "
            + "offset mappings are kept. Default: _replicator-offset-syncs.<connector name>";

    public static final String ACL_SYNC_ENABLE_CONFIG = "acl.sync.enable";
    private static final String ACL_SYNC_ENABLE_DOC = "Copy the topic ACLs of replicated topics to their copies on the "
            + "target, every topic.poll.interval.ms. ALLOW WRITE is not copied and ALLOW ALL becomes ALLOW READ, so "
            + "only the replicator writes to the copies. ACLs are added, never removed. Requires "
            + "target.bootstrap.servers, an authorizer on both clusters, and permission to describe and create ACLs";

    public static final String SCHEMA_REGISTRY_SOURCE_URL_CONFIG = "schema.registry.source.url";
    public static final String SCHEMA_REGISTRY_TARGET_URL_CONFIG = "schema.registry.target.url";
    private static final String SCHEMA_REGISTRY_URL_DOC = "Schema Registry URLs of the source and target clusters. "
            + "When both are set, records in Confluent's wire format get their schema registered in the target "
            + "registry and their schema ID rewritten to the target's. Leave them unset when both clusters share a "
            + "registry (or the target's is a synced copy)";
    public static final String SCHEMA_REGISTRY_SOURCE_AUTH_CONFIG = "schema.registry.source.basic.auth.user.info";
    public static final String SCHEMA_REGISTRY_TARGET_AUTH_CONFIG = "schema.registry.target.basic.auth.user.info";
    private static final String SCHEMA_REGISTRY_AUTH_DOC = "user:password for HTTP basic authentication with the registry";
    public static final String SCHEMA_REGISTRY_TRANSLATE_KEYS_CONFIG = "schema.registry.translate.keys";
    private static final String SCHEMA_REGISTRY_TRANSLATE_KEYS_DOC = "Translate schema IDs in record keys too, not only values";

    public static final String HEARTBEATS_ENABLE_CONFIG = "heartbeats.enable";
    private static final String HEARTBEATS_ENABLE_DOC = "Write a heartbeat record to a topic on the source cluster "
            + "every heartbeats.interval.ms and replicate it like any other topic. The task metric "
            + "last-heartbeat-age-ms then shows how long ago the newest heartbeat reached the target, which "
            + "reveals a stalled replication even when the source topics are idle";
    public static final String HEARTBEATS_TOPIC_CONFIG = "heartbeats.topic";
    private static final String HEARTBEATS_TOPIC_DOC = "Source topic for heartbeats (created when missing). "
            + "Default: _replicator-heartbeats.<connector name>; its copy on the target is named by topic.rename.format";
    public static final String HEARTBEATS_INTERVAL_MS_CONFIG = "heartbeats.interval.ms";
    private static final String HEARTBEATS_INTERVAL_MS_DOC = "How often a heartbeat is written";

    /** Prefix for extra source consumer settings, passed through with the prefix removed. */
    public static final String SOURCE_CONSUMER_PREFIX = "source.consumer.";

    /** Prefix for client properties passed to the Admin client used to inspect the target cluster. */
    public static final String TARGET_ADMIN_PREFIX = "target.admin.";

    /** SASL mechanisms for which a JAAS config can be built from source.sasl.username/password. */
    private static final List<String> USERNAME_PASSWORD_MECHANISMS =
            Arrays.asList("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");

    public CustomSourceConnectorConfig(Map<?, ?> originals) {
        super(config(), originals);
        try {
            validateConfiguration();
            log.debug("Configuration validated successfully");
        } catch (ConfigException e) {
            log.error("Configuration validation failed: {}", e.getMessage());
            throw e;
        }
    }
    
    private void validateConfiguration() {
        String bootstrapServers = getSourceBootstrapServers();
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new ConfigException(SOURCE_BOOTSTRAP_SERVERS_CONFIG, bootstrapServers, 
                    "Bootstrap servers cannot be null or empty");
        }
        
        validateTopicSelection();
        validateTopicManagement();
        
        if (getPollTimeoutMs() < 0) {
            throw new ConfigException(POLL_TIMEOUT_MS_CONFIG, getPollTimeoutMs(), 
                    "Poll timeout must be non-negative");
        }
        
        if (getMaxPollRecords() <= 0) {
            throw new ConfigException(MAX_POLL_RECORDS_CONFIG, getMaxPollRecords(), 
                    "Max poll records must be positive");
        }
        
        validateSaslCredentials();
        validateFailover();

        log.debug("Configuration validation: bootstrap.servers={}, topics={}, topics.regex={}",
                bootstrapServers, getTopics(), getString(TOPICS_REGEX_CONFIG));
    }

    private void validateTopicSelection() {
        boolean hasRegex = getTopicsRegex() != null; // also checks the regex compiles
        List<String> topics = getTopics();
        if (topics.isEmpty() && !hasRegex) {
            throw new ConfigException(TOPICS_CONFIG, getList(TOPICS_CONFIG),
                    "No topics selected: set " + SOURCE_TOPIC_CONFIG + ", " + TOPICS_CONFIG + " or " + TOPICS_REGEX_CONFIG);
        }
        getTopicsExclude(); // checks every pattern compiles

        String legacyTarget = getLegacyTargetTopic();
        String format = getTopicRenameFormat();
        if (legacyTarget != null) {
            boolean singleLegacyTopic = !blank(getString(SOURCE_TOPIC_CONFIG))
                    && getList(TOPICS_CONFIG).isEmpty() && !hasRegex;
            if (!singleLegacyTopic) {
                throw new ConfigException(TARGET_TOPIC_CONFIG, legacyTarget, TARGET_TOPIC_CONFIG + " only works with "
                        + SOURCE_TOPIC_CONFIG + " alone; use " + TOPIC_RENAME_FORMAT_CONFIG + " with "
                        + TOPICS_CONFIG + " or " + TOPICS_REGEX_CONFIG);
            }
            if (!TOPIC_PLACEHOLDER.equals(format)) {
                throw new ConfigException(TARGET_TOPIC_CONFIG, legacyTarget,
                        "set either " + TARGET_TOPIC_CONFIG + " or " + TOPIC_RENAME_FORMAT_CONFIG + ", not both");
            }
        }
        if (blank(format)) {
            throw new ConfigException(TOPIC_RENAME_FORMAT_CONFIG, format, "must not be empty");
        }
        if (!format.contains(TOPIC_PLACEHOLDER) && (hasRegex || topics.size() > 1)) {
            throw new ConfigException(TOPIC_RENAME_FORMAT_CONFIG, format, "must contain " + TOPIC_PLACEHOLDER
                    + " when more than one topic can be replicated, otherwise all topics would be written to one target topic");
        }
    }

    private void validateTopicManagement() {
        if (getLong(TOPIC_POLL_INTERVAL_MS_CONFIG) < 1000) {
            throw new ConfigException(TOPIC_POLL_INTERVAL_MS_CONFIG, getLong(TOPIC_POLL_INTERVAL_MS_CONFIG),
                    "must be at least 1000 ms");
        }
        int replicationFactor = getInt(TOPIC_REPLICATION_FACTOR_CONFIG);
        if (replicationFactor == 0 || replicationFactor < -1) {
            throw new ConfigException(TOPIC_REPLICATION_FACTOR_CONFIG, replicationFactor, "must be -1 or at least 1");
        }
        String timestampType = getString(TOPIC_TIMESTAMP_TYPE_CONFIG);
        if (timestampType != null && !"CreateTime".equals(timestampType) && !"LogAppendTime".equals(timestampType)) {
            throw new ConfigException(TOPIC_TIMESTAMP_TYPE_CONFIG, timestampType, "must be CreateTime or LogAppendTime");
        }
        // These are on by default and silently inactive without a target cluster, but asking for them
        // explicitly without one is a mistake worth reporting
        if (getTargetBootstrapServers() == null) {
            for (String key : Arrays.asList(TOPIC_AUTO_CREATE_CONFIG, TOPIC_AUTO_RESIZE_CONFIG, TOPIC_CONFIG_SYNC_CONFIG)) {
                if (originals().containsKey(key) && getBoolean(key)) {
                    throw new ConfigException(key, true, key + "=true requires " + TARGET_BOOTSTRAP_SERVERS_CONFIG);
                }
            }
        }
    }

    private void validateFailover() {
        if (getProvenanceHeaderEnabled() && getTargetBootstrapServers() == null) {
            throw new ConfigException(PROVENANCE_HEADER_ENABLE_CONFIG, true,
                    "requires " + TARGET_BOOTSTRAP_SERVERS_CONFIG + " (records from the target cluster are recognised by its cluster ID)");
        }
        if (blank(getString(SCHEMA_REGISTRY_SOURCE_URL_CONFIG)) != blank(getString(SCHEMA_REGISTRY_TARGET_URL_CONFIG))) {
            throw new ConfigException(SCHEMA_REGISTRY_TARGET_URL_CONFIG, getString(SCHEMA_REGISTRY_TARGET_URL_CONFIG),
                    SCHEMA_REGISTRY_SOURCE_URL_CONFIG + " and " + SCHEMA_REGISTRY_TARGET_URL_CONFIG + " must be set together");
        }
        if (getAclSyncEnabled() && getTargetBootstrapServers() == null) {
            throw new ConfigException(ACL_SYNC_ENABLE_CONFIG, true, "requires " + TARGET_BOOTSTRAP_SERVERS_CONFIG);
        }
        if (getOffsetTranslationEnabled()) {
            if (getTargetBootstrapServers() == null) {
                throw new ConfigException(OFFSET_TRANSLATION_ENABLE_CONFIG, true, "requires " + TARGET_BOOTSTRAP_SERVERS_CONFIG);
            }
            if (!getPreservePartitions()) {
                throw new ConfigException(OFFSET_TRANSLATION_ENABLE_CONFIG, true, "requires " + PRESERVE_PARTITIONS_CONFIG
                        + "=true: a consumer group's offsets can only be translated when each source partition is "
                        + "copied to the same target partition");
            }
            getOffsetTranslationGroups();
            getOffsetTranslationGroupsExclude();
        }
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private void validateSaslCredentials() {
        String username = getString(SOURCE_SASL_USERNAME_CONFIG);
        String password = passwordValue(SOURCE_SASL_PASSWORD_CONFIG);
        boolean hasUsername = username != null && !username.isEmpty();
        boolean hasPassword = password != null && !password.isEmpty();

        if (hasUsername != hasPassword) {
            String missing = hasUsername ? SOURCE_SASL_PASSWORD_CONFIG : SOURCE_SASL_USERNAME_CONFIG;
            throw new ConfigException(missing, null,
                    SOURCE_SASL_USERNAME_CONFIG + " and " + SOURCE_SASL_PASSWORD_CONFIG + " must be set together");
        }

        // An explicit JAAS config wins, so the credentials are only used when it is absent
        if (hasUsername && passwordValue(SOURCE_SASL_JAAS_CONFIG) == null) {
            String mechanism = getSourceSaslMechanism();
            if (mechanism == null || !USERNAME_PASSWORD_MECHANISMS.contains(mechanism.toUpperCase(Locale.ROOT))) {
                throw new ConfigException(SOURCE_SASL_MECHANISM_CONFIG, mechanism,
                        SOURCE_SASL_USERNAME_CONFIG + "/" + SOURCE_SASL_PASSWORD_CONFIG
                                + " require " + SOURCE_SASL_MECHANISM_CONFIG + " to be one of "
                                + USERNAME_PASSWORD_MECHANISMS + ", or set " + SOURCE_SASL_JAAS_CONFIG + " instead");
            }
        }
    }

    private String passwordValue(String key) {
        Password password = getPassword(key);
        return password == null ? null : password.value();
    }

    /** Escapes a value for use inside a double-quoted JAAS option. */
    static String escapeJaasValue(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    public static ConfigDef config() {
        return new ConfigDef()
                .define(SOURCE_BOOTSTRAP_SERVERS_CONFIG,
                        Type.STRING,
                        Importance.HIGH,
                        SOURCE_BOOTSTRAP_SERVERS_DOC)
                .define(SOURCE_TOPIC_CONFIG,
                        Type.STRING,
                        null,
                        Importance.MEDIUM,
                        SOURCE_TOPIC_DOC)
                .define(TARGET_TOPIC_CONFIG,
                        Type.STRING,
                        null,
                        Importance.MEDIUM,
                        TARGET_TOPIC_DOC)
                .define(SOURCE_GROUP_ID_CONFIG,
                        Type.STRING,
                        SOURCE_GROUP_ID_DEFAULT,
                        Importance.MEDIUM,
                        SOURCE_GROUP_ID_DOC)
                .define(POLL_TIMEOUT_MS_CONFIG,
                        Type.INT,
                        POLL_TIMEOUT_MS_DEFAULT,
                        Importance.MEDIUM,
                        POLL_TIMEOUT_MS_DOC)
                .define(MAX_POLL_RECORDS_CONFIG,
                        Type.INT,
                        MAX_POLL_RECORDS_DEFAULT,
                        Importance.MEDIUM,
                        MAX_POLL_RECORDS_DOC)
                .define(SOURCE_SECURITY_PROTOCOL_CONFIG,
                        Type.STRING,
                        SOURCE_SECURITY_PROTOCOL_DEFAULT,
                        Importance.MEDIUM,
                        SOURCE_SECURITY_PROTOCOL_DOC)
                .define(SOURCE_SASL_MECHANISM_CONFIG,
                        Type.STRING,
                        null,
                        Importance.LOW,
                        SOURCE_SASL_MECHANISM_DOC)
                .define(SOURCE_SASL_JAAS_CONFIG,
                        Type.PASSWORD,
                        null,
                        Importance.LOW,
                        SOURCE_SASL_JAAS_CONFIG_DOC)
                .define(SOURCE_SASL_USERNAME_CONFIG,
                        Type.STRING,
                        null,
                        Importance.LOW,
                        SOURCE_SASL_USERNAME_DOC)
                .define(SOURCE_SASL_PASSWORD_CONFIG,
                        Type.PASSWORD,
                        null,
                        Importance.LOW,
                        SOURCE_SASL_PASSWORD_DOC)
                .define(SOURCE_SSL_TRUSTSTORE_LOCATION_CONFIG,
                        Type.STRING,
                        null,
                        Importance.LOW,
                        SOURCE_SSL_TRUSTSTORE_LOCATION_DOC)
                .define(SOURCE_SSL_TRUSTSTORE_PASSWORD_CONFIG,
                        Type.PASSWORD,
                        null,
                        Importance.LOW,
                        SOURCE_SSL_TRUSTSTORE_PASSWORD_DOC)
                .define(SOURCE_SSL_KEYSTORE_LOCATION_CONFIG,
                        Type.STRING,
                        null,
                        Importance.LOW,
                        SOURCE_SSL_KEYSTORE_LOCATION_DOC)
                .define(SOURCE_SSL_KEYSTORE_PASSWORD_CONFIG,
                        Type.PASSWORD,
                        null,
                        Importance.LOW,
                        SOURCE_SSL_KEYSTORE_PASSWORD_DOC)
                .define(SOURCE_SSL_KEY_PASSWORD_CONFIG,
                        Type.PASSWORD,
                        null,
                        Importance.LOW,
                        SOURCE_SSL_KEY_PASSWORD_DOC)
                .define(PRESERVE_PARTITIONS_CONFIG,
                        Type.BOOLEAN,
                        PRESERVE_PARTITIONS_DEFAULT,
                        Importance.LOW,
                        PRESERVE_PARTITIONS_DOC)
                .define(PRESERVE_TIMESTAMPS_CONFIG,
                        Type.BOOLEAN,
                        PRESERVE_TIMESTAMPS_DEFAULT,
                        Importance.LOW,
                        PRESERVE_TIMESTAMPS_DOC)
                .define(TOPICS_CONFIG, Type.LIST, "", Importance.HIGH, TOPICS_DOC)
                .define(TOPICS_REGEX_CONFIG, Type.STRING, null, Importance.HIGH, TOPICS_REGEX_DOC)
                .define(TOPICS_EXCLUDE_CONFIG, Type.LIST, "", Importance.MEDIUM, TOPICS_EXCLUDE_DOC)
                .define(TOPIC_RENAME_FORMAT_CONFIG, Type.STRING, TOPIC_PLACEHOLDER, Importance.MEDIUM, TOPIC_RENAME_FORMAT_DOC)
                .define(TOPIC_POLL_INTERVAL_MS_CONFIG, Type.LONG, TOPIC_POLL_INTERVAL_MS_DEFAULT, Importance.LOW, TOPIC_POLL_INTERVAL_MS_DOC)
                .define(TOPIC_AUTO_CREATE_CONFIG, Type.BOOLEAN, true, Importance.MEDIUM, TOPIC_AUTO_CREATE_DOC)
                .define(TOPIC_AUTO_RESIZE_CONFIG, Type.BOOLEAN, true, Importance.MEDIUM, TOPIC_AUTO_RESIZE_DOC)
                .define(TOPIC_CONFIG_SYNC_CONFIG, Type.BOOLEAN, true, Importance.MEDIUM, TOPIC_CONFIG_SYNC_DOC)
                .define(TOPIC_CONFIG_SYNC_EXCLUDE_CONFIG, Type.LIST, "", Importance.LOW, TOPIC_CONFIG_SYNC_EXCLUDE_DOC)
                .define(TOPIC_REPLICATION_FACTOR_CONFIG, Type.INT, -1, Importance.LOW, TOPIC_REPLICATION_FACTOR_DOC)
                .define(TOPIC_TIMESTAMP_TYPE_CONFIG, Type.STRING, null, Importance.LOW, TOPIC_TIMESTAMP_TYPE_DOC)
                .define(CONVERTER_CHECK_CONFIG, Type.BOOLEAN, true, Importance.LOW, CONVERTER_CHECK_DOC)
                .define(PARTITION_ASSIGNMENT_CONFIG, Type.STRING, null,
                        new ConfigDef.Validator() {
                            @Override
                            public void ensureValid(String name, Object value) {
                                if (value != null && !ASSIGNMENT_GROUP.equals(value) && !ASSIGNMENT_STATIC.equals(value)) {
                                    throw new ConfigException(name, value, "must be 'group' or 'static'");
                                }
                            }

                            @Override
                            public String toString() {
                                return "[group, static]";
                            }
                        },
                        Importance.MEDIUM, PARTITION_ASSIGNMENT_DOC)
                .define(TARGET_BOOTSTRAP_SERVERS_CONFIG,
                        Type.STRING,
                        null,
                        Importance.MEDIUM,
                        TARGET_BOOTSTRAP_SERVERS_DOC)
                .define(OFFSET_START_CONFIG, Type.STRING, OFFSET_START_CONNECT,
                        ConfigDef.ValidString.in(OFFSET_START_CONNECT, OFFSET_START_CONSUMER), Importance.MEDIUM, OFFSET_START_DOC)
                .define(SOURCE_OFFSET_COMMIT_CONFIG, Type.BOOLEAN, true, Importance.LOW, SOURCE_OFFSET_COMMIT_DOC)
                .define(PROVENANCE_HEADER_ENABLE_CONFIG, Type.BOOLEAN, false, Importance.MEDIUM, PROVENANCE_HEADER_ENABLE_DOC)
                .define(OFFSET_TRANSLATION_ENABLE_CONFIG, Type.BOOLEAN, false, Importance.MEDIUM, OFFSET_TRANSLATION_ENABLE_DOC)
                .define(OFFSET_TRANSLATION_GROUPS_CONFIG, Type.LIST, ".*", Importance.MEDIUM, OFFSET_TRANSLATION_GROUPS_DOC)
                .define(OFFSET_TRANSLATION_GROUPS_EXCLUDE_CONFIG, Type.LIST, "console-consumer-.*,connect-.*,__.*",
                        Importance.LOW, OFFSET_TRANSLATION_GROUPS_EXCLUDE_DOC)
                .define(OFFSET_TRANSLATION_INTERVAL_MS_CONFIG, Type.LONG, 60_000L, ConfigDef.Range.atLeast(1000),
                        Importance.LOW, OFFSET_TRANSLATION_INTERVAL_MS_DOC)
                .define(OFFSET_TRANSLATION_SYNC_INTERVAL_MS_CONFIG, Type.LONG, 5_000L, ConfigDef.Range.atLeast(0),
                        Importance.LOW, OFFSET_TRANSLATION_SYNC_INTERVAL_MS_DOC)
                .define(OFFSET_TRANSLATION_SYNCS_TOPIC_CONFIG, Type.STRING, null, Importance.LOW,
                        OFFSET_TRANSLATION_SYNCS_TOPIC_DOC)
                .define(ACL_SYNC_ENABLE_CONFIG, Type.BOOLEAN, false, Importance.MEDIUM, ACL_SYNC_ENABLE_DOC)
                .define(SCHEMA_REGISTRY_SOURCE_URL_CONFIG, Type.STRING, null, Importance.MEDIUM, SCHEMA_REGISTRY_URL_DOC)
                .define(SCHEMA_REGISTRY_TARGET_URL_CONFIG, Type.STRING, null, Importance.MEDIUM, SCHEMA_REGISTRY_URL_DOC)
                .define(SCHEMA_REGISTRY_SOURCE_AUTH_CONFIG, Type.PASSWORD, null, Importance.LOW, SCHEMA_REGISTRY_AUTH_DOC)
                .define(SCHEMA_REGISTRY_TARGET_AUTH_CONFIG, Type.PASSWORD, null, Importance.LOW, SCHEMA_REGISTRY_AUTH_DOC)
                .define(SCHEMA_REGISTRY_TRANSLATE_KEYS_CONFIG, Type.BOOLEAN, true, Importance.LOW, SCHEMA_REGISTRY_TRANSLATE_KEYS_DOC)
                .define(HEARTBEATS_ENABLE_CONFIG, Type.BOOLEAN, false, Importance.MEDIUM, HEARTBEATS_ENABLE_DOC)
                .define(HEARTBEATS_TOPIC_CONFIG, Type.STRING, null, Importance.LOW, HEARTBEATS_TOPIC_DOC)
                .define(HEARTBEATS_INTERVAL_MS_CONFIG, Type.LONG, 1_000L, ConfigDef.Range.atLeast(100),
                        Importance.LOW, HEARTBEATS_INTERVAL_MS_DOC);
    }

    public String getSourceBootstrapServers() {
        try {
            return getString(SOURCE_BOOTSTRAP_SERVERS_CONFIG);
        } catch (Exception e) {
            log.error("Error getting source bootstrap servers: {}", e.getMessage());
            throw new ConfigException("Failed to retrieve source bootstrap servers", e);
        }
    }

    public String getSourceTopic() {
        try {
            return getString(SOURCE_TOPIC_CONFIG);
        } catch (Exception e) {
            log.error("Error getting source topic: {}", e.getMessage());
            throw new ConfigException("Failed to retrieve source topic", e);
        }
    }

    public String getTargetTopic() {
        try {
            String target = getString(TARGET_TOPIC_CONFIG);
            String result = target != null && !target.trim().isEmpty() ? target : getSourceTopic();
            log.trace("Target topic resolved to: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Error getting target topic: {}", e.getMessage());
            throw new ConfigException("Failed to retrieve target topic", e);
        }
    }

    public String getSourceGroupId() {
        return getString(SOURCE_GROUP_ID_CONFIG);
    }

    public int getPollTimeoutMs() {
        return getInt(POLL_TIMEOUT_MS_CONFIG);
    }

    public int getMaxPollRecords() {
        return getInt(MAX_POLL_RECORDS_CONFIG);
    }

    public String getSourceSecurityProtocol() {
        return getString(SOURCE_SECURITY_PROTOCOL_CONFIG);
    }

    public String getSourceSaslMechanism() {
        return getString(SOURCE_SASL_MECHANISM_CONFIG);
    }

    public String getSourceSaslJaasConfig() {
        String jaasConfig = passwordValue(SOURCE_SASL_JAAS_CONFIG);
        if (jaasConfig != null) {
            return jaasConfig;
        }

        String username = getString(SOURCE_SASL_USERNAME_CONFIG);
        String password = passwordValue(SOURCE_SASL_PASSWORD_CONFIG);
        if (username == null || password == null) {
            return null;
        }

        String mechanism = getSourceSaslMechanism().toUpperCase(Locale.ROOT);
        String loginModule = "PLAIN".equals(mechanism)
                ? "org.apache.kafka.common.security.plain.PlainLoginModule"
                : "org.apache.kafka.common.security.scram.ScramLoginModule";
        log.debug("Built JAAS config from username/password for {} mechanism", mechanism);
        return String.format("%s required username=\"%s\" password=\"%s\";",
                loginModule, escapeJaasValue(username), escapeJaasValue(password));
    }

    public String getSourceSslTruststoreLocation() {
        return getString(SOURCE_SSL_TRUSTSTORE_LOCATION_CONFIG);
    }
    
    public String getSourceSslTruststorePassword() {
        return getPassword(SOURCE_SSL_TRUSTSTORE_PASSWORD_CONFIG) != null ?
                getPassword(SOURCE_SSL_TRUSTSTORE_PASSWORD_CONFIG).value() : null;
    }
    
    public String getSourceSslKeystoreLocation() {
        return getString(SOURCE_SSL_KEYSTORE_LOCATION_CONFIG);
    }
    
    public String getSourceSslKeystorePassword() {
        return getPassword(SOURCE_SSL_KEYSTORE_PASSWORD_CONFIG) != null ?
                getPassword(SOURCE_SSL_KEYSTORE_PASSWORD_CONFIG).value() : null;
    }
    
    public String getSourceSslKeyPassword() {
        return getPassword(SOURCE_SSL_KEY_PASSWORD_CONFIG) != null ?
                getPassword(SOURCE_SSL_KEY_PASSWORD_CONFIG).value() : null;
    }

    public boolean getPreservePartitions() {
        return getBoolean(PRESERVE_PARTITIONS_CONFIG);
    }

    public boolean getPreserveTimestamps() {
        return getBoolean(PRESERVE_TIMESTAMPS_CONFIG);
    }

    public String getTargetBootstrapServers() {
        String servers = getString(TARGET_BOOTSTRAP_SERVERS_CONFIG);
        return servers == null || servers.trim().isEmpty() ? null : servers.trim();
    }

    /**
     * Admin client properties for the target cluster, or null when target.bootstrap.servers is not set.
     * Every {@code target.admin.*} property is passed through with the prefix removed.
     */
    public Properties getTargetAdminProperties() {
        String servers = getTargetBootstrapServers();
        if (servers == null) {
            return null;
        }
        Properties props = new Properties();
        props.putAll(originalsWithPrefix(TARGET_ADMIN_PREFIX));
        props.put("bootstrap.servers", servers);
        return props;
    }

    // ------------------------------------------------------------------ topic selection

    /** Literal source topics: source.topic plus topics, in order, without duplicates or blanks. */
    public List<String> getTopics() {
        Set<String> topics = new LinkedHashSet<>();
        String single = getString(SOURCE_TOPIC_CONFIG);
        if (!blank(single)) {
            topics.add(single.trim());
        }
        for (String topic : getList(TOPICS_CONFIG)) {
            if (!blank(topic)) {
                topics.add(topic.trim());
            }
        }
        return new ArrayList<>(topics);
    }

    public Pattern getTopicsRegex() {
        String regex = getString(TOPICS_REGEX_CONFIG);
        if (blank(regex)) {
            return null;
        }
        try {
            return Pattern.compile(regex.trim());
        } catch (PatternSyntaxException e) {
            throw new ConfigException(TOPICS_REGEX_CONFIG, regex, "invalid regular expression: " + e.getDescription());
        }
    }

    public List<Pattern> getTopicsExclude() {
        List<Pattern> patterns = new ArrayList<>();
        for (String regex : getList(TOPICS_EXCLUDE_CONFIG)) {
            if (blank(regex)) {
                continue;
            }
            try {
                patterns.add(Pattern.compile(regex.trim()));
            } catch (PatternSyntaxException e) {
                throw new ConfigException(TOPICS_EXCLUDE_CONFIG, regex, "invalid regular expression: " + e.getDescription());
            }
        }
        return patterns;
    }

    /** target.topic when explicitly set, else null. */
    public String getLegacyTargetTopic() {
        String target = getString(TARGET_TOPIC_CONFIG);
        return blank(target) ? null : target.trim();
    }

    public String getTopicRenameFormat() {
        return getString(TOPIC_RENAME_FORMAT_CONFIG);
    }

    public long getTopicPollIntervalMs() {
        return getLong(TOPIC_POLL_INTERVAL_MS_CONFIG);
    }

    // ------------------------------------------------------------------ target topic management

    /** Whether the connector creates missing target topics (needs a target cluster). */
    public boolean getTopicAutoCreate() {
        return getTargetBootstrapServers() != null && getBoolean(TOPIC_AUTO_CREATE_CONFIG);
    }

    /** Whether the connector expands too-small target topics (needs a target cluster and preserve.partitions). */
    public boolean getTopicAutoResize() {
        return getTargetBootstrapServers() != null && getPreservePartitions() && getBoolean(TOPIC_AUTO_RESIZE_CONFIG);
    }

    /** Whether the connector copies topic configs to target topics (needs a target cluster). */
    public boolean getTopicConfigSync() {
        return getTargetBootstrapServers() != null && getBoolean(TOPIC_CONFIG_SYNC_CONFIG);
    }

    public List<String> getTopicConfigSyncExclude() {
        return getList(TOPIC_CONFIG_SYNC_EXCLUDE_CONFIG);
    }

    public int getTopicReplicationFactor() {
        return getInt(TOPIC_REPLICATION_FACTOR_CONFIG);
    }

    public String getTopicTimestampType() {
        return getString(TOPIC_TIMESTAMP_TYPE_CONFIG);
    }

    /** Extra consumer settings from source.consumer.* (prefix removed). */
    public Map<String, Object> getSourceConsumerOverrides() {
        return originalsWithPrefix(SOURCE_CONSUMER_PREFIX);
    }

    /** Bootstrap servers and security settings shared by every client that talks to the source cluster. */
    public Properties getSourceClientProperties() {
        Properties props = new Properties();
        props.put("bootstrap.servers", getSourceBootstrapServers());
        props.put("security.protocol", getSourceSecurityProtocol());
        putIfNotNull(props, "sasl.mechanism", getSourceSaslMechanism());
        putIfNotNull(props, "sasl.jaas.config", getSourceSaslJaasConfig());
        putIfNotNull(props, "ssl.truststore.location", getSourceSslTruststoreLocation());
        putIfNotNull(props, "ssl.truststore.password", getSourceSslTruststorePassword());
        putIfNotNull(props, "ssl.keystore.location", getSourceSslKeystoreLocation());
        putIfNotNull(props, "ssl.keystore.password", getSourceSslKeystorePassword());
        putIfNotNull(props, "ssl.key.password", getSourceSslKeyPassword());
        return props;
    }

    private static void putIfNotNull(Properties props, String key, String value) {
        if (value != null) {
            props.put(key, value);
        }
    }

    // ------------------------------------------------------------------ failover

    public boolean isOffsetStartConsumer() {
        return OFFSET_START_CONSUMER.equals(getString(OFFSET_START_CONFIG));
    }

    public boolean getSourceOffsetCommit() {
        return getBoolean(SOURCE_OFFSET_COMMIT_CONFIG);
    }

    public boolean getProvenanceHeaderEnabled() {
        return getBoolean(PROVENANCE_HEADER_ENABLE_CONFIG);
    }

    public boolean getOffsetTranslationEnabled() {
        return getBoolean(OFFSET_TRANSLATION_ENABLE_CONFIG);
    }

    public List<Pattern> getOffsetTranslationGroups() {
        return patterns(OFFSET_TRANSLATION_GROUPS_CONFIG);
    }

    public List<Pattern> getOffsetTranslationGroupsExclude() {
        return patterns(OFFSET_TRANSLATION_GROUPS_EXCLUDE_CONFIG);
    }

    public long getOffsetTranslationIntervalMs() {
        return getLong(OFFSET_TRANSLATION_INTERVAL_MS_CONFIG);
    }

    public long getOffsetTranslationSyncIntervalMs() {
        return getLong(OFFSET_TRANSLATION_SYNC_INTERVAL_MS_CONFIG);
    }

    /** The sync topic for a connector: configured, or derived from the connector name. */
    public String getOffsetSyncsTopic(String connectorName) {
        String topic = getString(OFFSET_TRANSLATION_SYNCS_TOPIC_CONFIG);
        return blank(topic) ? "_replicator-offset-syncs." + connectorName : topic.trim();
    }

    /** True when schema IDs are translated between two registries. */
    public boolean getSchemaTranslationEnabled() {
        return !blank(getString(SCHEMA_REGISTRY_SOURCE_URL_CONFIG)) && !blank(getString(SCHEMA_REGISTRY_TARGET_URL_CONFIG));
    }

    public String getSchemaRegistrySourceUrl() {
        return getString(SCHEMA_REGISTRY_SOURCE_URL_CONFIG).trim();
    }

    public String getSchemaRegistryTargetUrl() {
        return getString(SCHEMA_REGISTRY_TARGET_URL_CONFIG).trim();
    }

    public String getSchemaRegistrySourceAuth() {
        return passwordValue(SCHEMA_REGISTRY_SOURCE_AUTH_CONFIG);
    }

    public String getSchemaRegistryTargetAuth() {
        return passwordValue(SCHEMA_REGISTRY_TARGET_AUTH_CONFIG);
    }

    public boolean getSchemaRegistryTranslateKeys() {
        return getBoolean(SCHEMA_REGISTRY_TRANSLATE_KEYS_CONFIG);
    }

    public boolean getAclSyncEnabled() {
        return getBoolean(ACL_SYNC_ENABLE_CONFIG);
    }

    public boolean getHeartbeatsEnabled() {
        return getBoolean(HEARTBEATS_ENABLE_CONFIG);
    }

    public long getHeartbeatsIntervalMs() {
        return getLong(HEARTBEATS_INTERVAL_MS_CONFIG);
    }

    public String getHeartbeatsTopic(String connectorName) {
        String topic = getString(HEARTBEATS_TOPIC_CONFIG);
        return blank(topic) ? "_replicator-heartbeats." + connectorName : topic.trim();
    }

    private List<Pattern> patterns(String key) {
        List<Pattern> patterns = new ArrayList<>();
        for (String regex : getList(key)) {
            if (blank(regex)) {
                continue;
            }
            try {
                patterns.add(Pattern.compile(regex.trim()));
            } catch (PatternSyntaxException e) {
                throw new ConfigException(key, regex, "invalid regular expression: " + e.getDescription());
            }
        }
        return patterns;
    }

    // ------------------------------------------------------------------ assignment and exactly-once

    /** Whether Connect was asked for exactly-once delivery (exactly.once.support=required). */
    public boolean isExactlyOnceRequired() {
        Object value = originals().get(EXACTLY_ONCE_SUPPORT_CONFIG);
        return value != null && "required".equalsIgnoreCase(value.toString().trim());
    }

    /** Fixed partitions per task: explicitly requested, or implied by exactly.once.support=required. */
    public boolean useStaticAssignment() {
        String assignment = getString(PARTITION_ASSIGNMENT_CONFIG);
        if (assignment != null) {
            return ASSIGNMENT_STATIC.equals(assignment);
        }
        return isExactlyOnceRequired();
    }
}
