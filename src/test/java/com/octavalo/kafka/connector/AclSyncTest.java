package com.octavalo.kafka.connector;

import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class AclSyncTest {

    private static final Set<String> TOPICS = new HashSet<>(Arrays.asList("orders", "payments"));

    private static final class FakeAcls implements AclSync.Acls {
        final List<AclBinding> source = new ArrayList<>();
        final List<AclBinding> target = new ArrayList<>();
        int creates;
        RuntimeException failure;

        @Override
        public Collection<AclBinding> sourceTopicAcls() {
            if (failure != null) {
                throw failure;
            }
            return source;
        }

        @Override
        public Collection<AclBinding> targetTopicAcls() {
            return target;
        }

        @Override
        public void createOnTarget(Collection<AclBinding> bindings) {
            creates++;
            target.addAll(bindings);
        }
    }

    private static AclBinding acl(String topic, PatternType type, String principal, AclOperation op, AclPermissionType permission) {
        return new AclBinding(new ResourcePattern(ResourceType.TOPIC, topic, type),
                new AccessControlEntry(principal, "*", op, permission));
    }

    private static AclBinding allow(String topic, String principal, AclOperation op) {
        return acl(topic, PatternType.LITERAL, principal, op, AclPermissionType.ALLOW);
    }

    private static AclSync sync(FakeAcls acls, String format) {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "s:9092");
        props.put("topics.regex", ".*");
        props.put("topic.rename.format", format);
        return new AclSync(acls, new TopicNamer(new CustomSourceConnectorConfig(props)), format);
    }

    @Test
    @DisplayName("Literal topic ACLs of replicated topics are copied to the renamed topics; WRITE dropped, ALL becomes READ")
    void literalAcls() {
        FakeAcls acls = new FakeAcls();
        acls.source.add(allow("orders", "User:alice", AclOperation.READ));
        acls.source.add(allow("orders", "User:alice", AclOperation.WRITE));
        acls.source.add(allow("payments", "User:bob", AclOperation.ALL));
        acls.source.add(acl("orders", PatternType.LITERAL, "User:eve", AclOperation.READ, AclPermissionType.DENY));
        acls.source.add(allow("audit", "User:alice", AclOperation.READ));   // not replicated
        acls.source.add(allow("*", "User:ops", AclOperation.DESCRIBE));     // wildcard applies to every topic

        List<AclBinding> added = sync(acls, "dc1.${topic}").sync(TOPICS);

        assertEquals(new HashSet<>(Arrays.asList(
                allow("dc1.orders", "User:alice", AclOperation.READ),
                allow("dc1.payments", "User:bob", AclOperation.READ),
                acl("dc1.orders", PatternType.LITERAL, "User:eve", AclOperation.READ, AclPermissionType.DENY),
                allow("*", "User:ops", AclOperation.DESCRIBE))), new HashSet<>(added));
    }

    @Test
    @DisplayName("ACLs already on the target are not created again; nothing new means no call")
    void onlyMissing() {
        FakeAcls acls = new FakeAcls();
        acls.source.add(allow("orders", "User:alice", AclOperation.READ));
        AclSync sync = sync(acls, "${topic}");
        assertEquals(1, sync.sync(TOPICS).size());
        assertTrue(sync.sync(TOPICS).isEmpty());
        assertEquals(1, acls.creates);
        acls.source.add(allow("orders", "User:carol", AclOperation.READ));
        assertEquals(Arrays.asList(allow("orders", "User:carol", AclOperation.READ)), sync.sync(TOPICS));
    }

    @Test
    @DisplayName("Prefixed ACLs are translated when the rename only adds a prefix, and skipped otherwise")
    void prefixedAcls() {
        AclBinding prefixed = acl("ord", PatternType.PREFIXED, "User:alice", AclOperation.READ, AclPermissionType.ALLOW);
        AclBinding unrelated = acl("zzz", PatternType.PREFIXED, "User:alice", AclOperation.READ, AclPermissionType.ALLOW);
        FakeAcls acls = new FakeAcls();
        acls.source.add(prefixed);
        acls.source.add(unrelated);
        assertEquals(Arrays.asList(acl("dc1.ord", PatternType.PREFIXED, "User:alice", AclOperation.READ, AclPermissionType.ALLOW)),
                sync(acls, "dc1.${topic}").sync(TOPICS));

        FakeAcls suffixed = new FakeAcls();
        suffixed.source.add(prefixed);
        assertTrue(sync(suffixed, "${topic}.replica").sync(TOPICS).isEmpty());
    }

    @Test
    @DisplayName("Without an authorizer ACL sync turns itself off; other errors are retried")
    void errors() {
        FakeAcls acls = new FakeAcls();
        acls.failure = new IllegalStateException("timeout");
        AclSync sync = sync(acls, "${topic}");
        assertTrue(sync.sync(TOPICS).isEmpty());
        acls.failure = null;
        acls.source.add(allow("orders", "User:alice", AclOperation.READ));
        assertEquals(1, sync.sync(TOPICS).size(), "retried after a transient error");

        acls.failure = new SecurityDisabledException("No authorizer");
        assertTrue(sync.sync(TOPICS).isEmpty());
        acls.failure = null;
        acls.source.add(allow("orders", "User:dave", AclOperation.READ));
        assertTrue(sync.sync(TOPICS).isEmpty(), "stays off");
    }

    @Test
    @DisplayName("acl.sync.enable needs target.bootstrap.servers")
    void needsTarget() {
        Map<String, String> props = new HashMap<>();
        props.put("source.bootstrap.servers", "s:9092");
        props.put("topics", "orders");
        props.put("acl.sync.enable", "true");
        assertThrows(org.apache.kafka.common.config.ConfigException.class, () -> new CustomSourceConnectorConfig(props));
        props.put("target.bootstrap.servers", "t:9092");
        assertTrue(new CustomSourceConnectorConfig(props).getAclSyncEnabled());
    }
}
