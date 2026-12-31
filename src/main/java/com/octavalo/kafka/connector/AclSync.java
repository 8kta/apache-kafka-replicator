package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Copies topic ACLs of the replicated topics from the source to the target cluster, renamed like the topics.
 * Like MirrorMaker 2: {@code ALLOW WRITE} is not copied and {@code ALLOW ALL} becomes {@code ALLOW READ}, so only
 * the replicator writes to the copies; other entries (including {@code DENY}) are copied as they are. ACLs are
 * only added, never removed from the target.
 */
final class AclSync {

    private static final Logger log = LoggerFactory.getLogger(AclSync.class);
    private static final long TIMEOUT_MS = 30_000;
    private static final AclBindingFilter TOPIC_ACLS = new AclBindingFilter(
            new ResourcePatternFilter(ResourceType.TOPIC, null, PatternType.ANY),
            org.apache.kafka.common.acl.AccessControlEntryFilter.ANY);

    /** ACL operations on both clusters; an interface so the mapping can be tested without brokers. */
    interface Acls {
        Collection<AclBinding> sourceTopicAcls() throws Exception;

        Collection<AclBinding> targetTopicAcls() throws Exception;

        void createOnTarget(Collection<AclBinding> bindings) throws Exception;
    }

    private final Acls acls;
    private final TopicNamer namer;
    /** The fixed text before ${topic} when that's all the rename adds, so prefixed ACLs can be translated. */
    private final String renamePrefix;
    private boolean disabled;
    private boolean warnedAboutPrefixes;

    AclSync(Acls acls, TopicNamer namer, String renameFormat) {
        this.acls = acls;
        this.namer = namer;
        String placeholder = CustomSourceConnectorConfig.TOPIC_PLACEHOLDER;
        this.renamePrefix = renameFormat.endsWith(placeholder) && renameFormat.indexOf(placeholder) == renameFormat.length() - placeholder.length()
                ? renameFormat.substring(0, renameFormat.length() - placeholder.length())
                : null;
    }

    static AclSync create(Admin source, Admin target, TopicNamer namer, CustomSourceConnectorConfig config) {
        return new AclSync(new AdminAcls(source, target), namer, config.getTopicRenameFormat());
    }

    /** Adds the missing ACLs for {@code topics} to the target; returns what was added. */
    List<AclBinding> sync(Set<String> topics) {
        if (disabled) {
            return new ArrayList<>();
        }
        try {
            Set<AclBinding> wanted = new LinkedHashSet<>();
            for (AclBinding binding : acls.sourceTopicAcls()) {
                AclBinding translated = translate(binding, topics);
                if (translated != null) {
                    wanted.add(translated);
                }
            }
            wanted.removeAll(new HashSet<>(acls.targetTopicAcls()));
            List<AclBinding> added = new ArrayList<>(wanted);
            if (!added.isEmpty()) {
                acls.createOnTarget(added);
                log.info("Added {} ACL(s) to the target cluster: {}", added.size(), added);
            }
            return added;
        } catch (Exception e) {
            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            if (cause instanceof SecurityDisabledException) {
                log.warn("ACL sync turned off: a cluster has no authorizer configured ({})", cause.getMessage());
                disabled = true;
            } else {
                log.warn("ACL sync failed, will retry: {}", cause.getMessage());
            }
            return new ArrayList<>();
        }
    }

    /** The target-side binding for a source binding, or null when it isn't copied. */
    AclBinding translate(AclBinding binding, Set<String> topics) {
        ResourcePattern pattern = binding.pattern();
        if (pattern.resourceType() != ResourceType.TOPIC) {
            return null;
        }
        AccessControlEntry entry = binding.entry();
        AclOperation operation = entry.operation();
        if (entry.permissionType() == AclPermissionType.ALLOW) {
            if (operation == AclOperation.WRITE) {
                return null;
            }
            if (operation == AclOperation.ALL) {
                operation = AclOperation.READ;
            }
        }
        String name;
        if (pattern.patternType() == PatternType.LITERAL) {
            if (ResourcePattern.WILDCARD_RESOURCE.equals(pattern.name())) {
                name = pattern.name();
            } else if (topics.contains(pattern.name())) {
                name = namer.targetTopic(pattern.name());
            } else {
                return null;
            }
        } else if (pattern.patternType() == PatternType.PREFIXED) {
            if (renamePrefix == null) {
                if (!warnedAboutPrefixes) {
                    log.warn("Prefixed topic ACLs are not copied: they can only be translated when topic.rename.format "
                            + "only adds text before ${topic}");
                    warnedAboutPrefixes = true;
                }
                return null;
            }
            boolean coversReplicated = false;
            for (String topic : topics) {
                coversReplicated |= topic.startsWith(pattern.name());
            }
            if (!coversReplicated) {
                return null;
            }
            name = renamePrefix + pattern.name();
        } else {
            return null;
        }
        return new AclBinding(new ResourcePattern(ResourceType.TOPIC, name, pattern.patternType()),
                new AccessControlEntry(entry.principal(), entry.host(), operation, entry.permissionType()));
    }

    /** {@link Acls} backed by Admin clients for both clusters. */
    static final class AdminAcls implements Acls {
        private final Admin source;
        private final Admin target;

        AdminAcls(Admin source, Admin target) {
            this.source = source;
            this.target = target;
        }

        @Override
        public Collection<AclBinding> sourceTopicAcls() throws Exception {
            return source.describeAcls(TOPIC_ACLS).values().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }

        @Override
        public Collection<AclBinding> targetTopicAcls() throws Exception {
            return target.describeAcls(TOPIC_ACLS).values().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }

        @Override
        public void createOnTarget(Collection<AclBinding> bindings) throws Exception {
            target.createAcls(bindings).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
    }
}
