package com.octavalo.kafka.connector.it;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Scenario 21: topic ACLs are copied to the target topics. Both test clusters run Kafka's StandardAuthorizer. */
class AclSyncIT extends ReplicatorItSupport {

    private static AclBinding acl(String topic, PatternType type, String principal, AclOperation op, AclPermissionType permission) {
        return new AclBinding(new ResourcePattern(ResourceType.TOPIC, topic, type),
                new AccessControlEntry(principal, "*", op, permission));
    }

    private static void createAcls(KafkaContainer cluster, AclBinding... bindings) throws Exception {
        try (Admin admin = admin(cluster)) {
            admin.createAcls(Arrays.asList(bindings)).all().get();
        }
    }

    /** Topic ACLs of {@code principal} on the cluster. */
    private static Set<AclBinding> acls(KafkaContainer cluster, String principal) throws Exception {
        try (Admin admin = admin(cluster)) {
            Collection<AclBinding> all = admin.describeAcls(new AclBindingFilter(
                    new ResourcePatternFilter(ResourceType.TOPIC, null, PatternType.ANY),
                    new AccessControlEntryFilter(principal, null, AclOperation.ANY, AclPermissionType.ANY))).values().get();
            return new HashSet<>(all);
        }
    }

    @Test
    @DisplayName("21. Topic ACLs are copied to the renamed target topics, without write access, and new ACLs follow")
    void aclsAreSynced() throws Exception {
        String id = uniqueId();
        String topic = "acl-" + id;
        String prefix = "acl-" + id.substring(0, 4);
        String alice = "User:alice-" + id, eve = "User:eve-" + id, carol = "User:carol-" + id;
        createTopic(SOURCE, topic, 1);
        createAcls(SOURCE,
                acl(topic, PatternType.LITERAL, alice, AclOperation.READ, AclPermissionType.ALLOW),
                acl(topic, PatternType.LITERAL, alice, AclOperation.WRITE, AclPermissionType.ALLOW),
                acl(topic, PatternType.LITERAL, alice, AclOperation.ALL, AclPermissionType.ALLOW),
                acl(topic, PatternType.LITERAL, eve, AclOperation.READ, AclPermissionType.DENY),
                acl(prefix, PatternType.PREFIXED, carol, AclOperation.DESCRIBE, AclPermissionType.ALLOW));

        Map<String, String> settings = new HashMap<>();
        settings.put("topics", topic);
        settings.put("topic.rename.format", "dc1.${topic}");
        settings.put("target.bootstrap.servers", "target:19092");
        settings.put("topic.poll.interval.ms", "3000");
        settings.put("acl.sync.enable", "true");
        String name = createConnectorWith(1, settings);
        waitForRunning(name, 1);

        String target = "dc1." + topic;
        await("ACLs copied", Duration.ofSeconds(60), () -> acls(TARGET, alice).size() == 1 && acls(TARGET, eve).size() == 1
                && acls(TARGET, carol).size() == 1);
        assertEquals(Set.of(acl(target, PatternType.LITERAL, alice, AclOperation.READ, AclPermissionType.ALLOW)),
                acls(TARGET, alice), "WRITE dropped, ALL became READ");
        assertEquals(Set.of(acl(target, PatternType.LITERAL, eve, AclOperation.READ, AclPermissionType.DENY)), acls(TARGET, eve));
        assertEquals(Set.of(acl("dc1." + prefix, PatternType.PREFIXED, carol, AclOperation.DESCRIBE, AclPermissionType.ALLOW)),
                acls(TARGET, carol));

        // An ACL added later shows up within a topic poll interval
        String dave = "User:dave-" + id;
        createAcls(SOURCE, acl(topic, PatternType.LITERAL, dave, AclOperation.DESCRIBE, AclPermissionType.ALLOW));
        await("new ACL copied", Duration.ofSeconds(60), () -> acls(TARGET, dave).size() == 1);
        List<String> principals = acls(TARGET, dave).stream().map(b -> b.pattern().name()).collect(Collectors.toList());
        assertEquals(List.of(target), principals);
    }
}
