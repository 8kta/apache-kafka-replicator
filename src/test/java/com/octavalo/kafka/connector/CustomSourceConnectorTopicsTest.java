package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.octavalo.kafka.connector.AdminTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** Topic discovery, task assignment and same-cluster protection in the connector. */
class CustomSourceConnectorTopicsTest {

    private MockAdminClient source;
    private MockAdminClient target;
    private ConnectorContext context;
    private CustomSourceConnector connector;
    private Map<String, String> props;
    private final AtomicInteger adminsCreated = new AtomicInteger();

    @BeforeEach
    void setUp() {
        source = cluster("source-cluster", 1);
        target = cluster("target-cluster", 1);
        context = mock(ConnectorContext.class);
        connector = new CustomSourceConnector();
        connector.initialize(context);
        connector.setAdminFactory(byBootstrap(source, target));
        props = new HashMap<>();
        props.put("source.bootstrap.servers", "source:9092");
        props.put("topic.poll.interval.ms", "3600000"); // refreshTopics() is called directly
    }

    @AfterEach
    void tearDown() {
        connector.stop();
    }

    private Function<Properties, Admin> byBootstrap(Admin sourceAdmin, Admin targetAdmin) {
        return p -> {
            adminsCreated.incrementAndGet();
            return "target:9092".equals(p.get("bootstrap.servers")) ? targetAdmin : sourceAdmin;
        };
    }

    private static TreeSet<String> set(String... names) {
        return new TreeSet<>(Arrays.asList(names));
    }

    @Test
    @DisplayName("topics.regex selects matching source topics and every task gets the full list")
    void regexTopicsAreAssignedToTasks() {
        addTopic(source, "orders-eu", 3);
        addTopic(source, "orders-us", 3);
        addTopic(source, "payments", 3);
        props.put("topics.regex", "orders-.*");

        connector.start(props);

        assertEquals(set("orders-eu", "orders-us"), connector.currentTopics());
        List<Map<String, String>> configs = connector.taskConfigs(2);
        assertEquals(2, configs.size());
        for (Map<String, String> config : configs) {
            assertEquals("orders-eu,orders-us", config.get(CustomSourceConnector.TASK_TOPICS_CONFIG));
        }
    }

    @Test
    @DisplayName("A new matching topic is picked up on the next refresh and tasks are reconfigured")
    void newTopicTriggersReconfiguration() {
        addTopic(source, "orders-eu", 1);
        props.put("topics.regex", "orders-.*");
        connector.start(props);

        connector.refreshTopics();
        verify(context, never()).requestTaskReconfiguration();

        addTopic(source, "orders-asia", 1);
        connector.refreshTopics();

        verify(context, times(1)).requestTaskReconfiguration();
        assertEquals("orders-asia,orders-eu",
                connector.taskConfigs(1).get(0).get(CustomSourceConnector.TASK_TOPICS_CONFIG));
    }

    @Test
    @DisplayName("A deleted topic is dropped on the next refresh")
    void deletedTopicTriggersReconfiguration() throws Exception {
        addTopic(source, "orders-eu", 1);
        addTopic(source, "orders-us", 1);
        props.put("topics.regex", "orders-.*");
        connector.start(props);

        source.deleteTopics(java.util.Collections.singleton("orders-us")).all().get();
        connector.refreshTopics();

        verify(context).requestTaskReconfiguration();
        assertEquals(set("orders-eu"), connector.currentTopics());
    }

    @Test
    @DisplayName("No matching topics means no tasks until one appears")
    void noTopicsNoTasks() {
        props.put("topics.regex", "orders-.*");
        connector.start(props);
        assertTrue(connector.taskConfigs(3).isEmpty());

        addTopic(source, "orders-new", 1);
        connector.refreshTopics();
        assertEquals(3, connector.taskConfigs(3).size());
    }

    @Test
    @DisplayName("Refresh errors are logged and retried, not thrown")
    void refreshErrorsAreSwallowed() {
        addTopic(source, "orders-eu", 1);
        props.put("topics.regex", "orders-.*");
        connector.start(props);

        doThrow(new RuntimeException("broker down")).when(source).listTopics();
        assertDoesNotThrow(connector::refreshTopics);
        assertEquals(set("orders-eu"), connector.currentTopics(), "keeps the last known topics");
    }

    @Test
    @DisplayName("Literal topics without a target cluster need no admin client (previous behaviour)")
    void literalTopicsNeedNoAdmin() {
        props.put("source.topic", "orders");
        props.put("target.topic", "orders-copy");
        connector.start(props);
        assertEquals(0, adminsCreated.get());
        assertEquals("orders", connector.taskConfigs(1).get(0).get(CustomSourceConnector.TASK_TOPICS_CONFIG));
    }

    @Test
    @DisplayName("Target topics are created when the connector starts and when new topics appear")
    void targetTopicsManaged() {
        addTopic(source, "orders-eu", 4);
        props.put("topics.regex", "orders-.*");
        props.put("target.bootstrap.servers", "target:9092");
        props.put("topic.rename.format", "${topic}.replica");

        connector.start(props);
        assertEquals(4, partitions(target, "orders-eu.replica"));

        addTopic(source, "orders-us", 2);
        connector.refreshTopics();
        assertEquals(2, partitions(target, "orders-us.replica"));
    }

    @Test
    @DisplayName("Topics whose target name would be illegal are skipped")
    void illegalTargetNamesSkipped() {
        addTopic(source, "orders", 1);
        props.put("topics", "orders");
        props.put("topic.rename.format", "${topic}/copy");
        props.put("topics.regex", "orders");
        connector.start(props);
        assertTrue(connector.currentTopics().isEmpty());
    }

    // ------------------------------------------------------------------ same cluster

    @Test
    @DisplayName("Same cluster without renaming is rejected at start")
    void sameClusterNeedsRename() {
        MockAdminClient shared = cluster("one-cluster", 1);
        connector.setAdminFactory(byBootstrap(shared, shared));
        addTopic(shared, "orders", 1);
        props.put("topics", "orders");
        props.put("target.bootstrap.servers", "target:9092");

        ConnectException e = assertThrows(ConnectException.class, () -> connector.start(props));
        assertTrue(e.getMessage().contains("same Kafka cluster"), e.getMessage());
        assertTrue(e.getMessage().contains("topic.rename.format"), e.getMessage());
    }

    @Test
    @DisplayName("Same cluster with renaming copies topics but never its own output")
    void sameClusterExcludesOwnOutput() {
        MockAdminClient shared = cluster("one-cluster", 1);
        connector.setAdminFactory(byBootstrap(shared, shared));
        addTopic(shared, "orders", 2);
        props.put("topics.regex", "orders.*");
        props.put("target.bootstrap.servers", "target:9092");
        props.put("topic.rename.format", "${topic}.copy");

        connector.start(props);
        assertTrue(exists(shared, "orders.copy"));
        assertEquals(set("orders"), connector.currentTopics());

        connector.refreshTopics();   // orders.copy now exists and matches orders.*
        assertEquals(set("orders"), connector.currentTopics());
        assertFalse(exists(shared, "orders.copy.copy"));
    }

    @Test
    @DisplayName("Different clusters that report the same cluster ID are told apart by their topic IDs")
    void duplicateClusterIdIsNotSameCluster() {
        MockAdminClient first = cluster("copied-id", 1);
        MockAdminClient second = cluster("copied-id", 1);
        connector.setAdminFactory(byBootstrap(first, second));
        addTopic(first, "orders", 2);
        addTopic(second, "unrelated", 1);
        props.put("topics", "orders");
        props.put("target.bootstrap.servers", "target:9092");

        assertDoesNotThrow(() -> connector.start(props), "identity rename is fine between different clusters");
        assertTrue(exists(second, "orders"));
    }

    @Test
    @DisplayName("stop() closes both admin clients")
    void stopClosesAdmins() {
        addTopic(source, "orders", 1);
        props.put("topics", "orders");
        props.put("target.bootstrap.servers", "target:9092");
        connector.start(props);
        connector.stop();
        verify(source).close(any(Duration.class));
        verify(target).close(any(Duration.class));
    }
}
