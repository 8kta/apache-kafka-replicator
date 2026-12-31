package com.octavalo.kafka.connector;

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.octavalo.kafka.connector.AdminTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Phase 3: converter check, exactly-once support and static partition assignment in the connector. */
class CustomSourceConnectorPhase3Test {

    private static final String BYTES = CustomSourceConnectorConfig.BYTE_ARRAY_CONVERTER;

    private CustomSourceConnector connector;
    private ConnectorContext context;
    private MockAdminClient source;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        connector = new CustomSourceConnector();
        context = mock(ConnectorContext.class);
        connector.initialize(context);
        source = cluster("source-cluster", 1);
        connector.setAdminFactory(p -> source);
        props = new HashMap<>();
        props.put("source.bootstrap.servers", "source:9092");
        props.put("topics", "a,b");
        props.put("topic.poll.interval.ms", "3600000");
        props.put("key.converter", BYTES);
        props.put("value.converter", BYTES);
        props.put("header.converter", BYTES);
    }

    @AfterEach
    void tearDown() {
        connector.stop();
    }

    private List<String> errors(String key) {
        Config config = connector.validate(props);
        for (ConfigValue value : config.configValues()) {
            if (value.name().equals(key)) {
                return value.errorMessages();
            }
        }
        throw new AssertionError(key + " not in validation result");
    }

    // ------------------------------------------------------------------ converter check

    @Test
    @DisplayName("ByteArrayConverter for key, value and headers passes validation")
    void byteArrayConvertersPass() {
        assertTrue(errors("converter.check").isEmpty());
    }

    @Test
    @DisplayName("Any other converter is rejected, naming the property and the fix")
    void otherConverterRejected() {
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        List<String> errors = errors("converter.check");
        assertEquals(1, errors.size(), errors.toString());
        assertTrue(errors.get(0).contains("value.converter"), errors.get(0));
        assertTrue(errors.get(0).contains("JsonConverter"), errors.get(0));
        assertTrue(errors.get(0).contains("converter.check=false"), errors.get(0));
    }

    @Test
    @DisplayName("Converters left to the worker default are rejected, because the default can't be seen")
    void missingConvertersRejected() {
        props.remove("key.converter");
        props.remove("header.converter");
        List<String> errors = errors("converter.check");
        assertEquals(2, errors.size(), errors.toString());
        assertTrue(errors.get(0).contains("not set"), errors.get(0));
    }

    @Test
    @DisplayName("converter.check=false turns the check off")
    void converterCheckCanBeDisabled() {
        props.put("converter.check", "false");
        props.put("value.converter", "io.confluent.connect.avro.AvroConverter");
        assertTrue(errors("converter.check").isEmpty());
    }

    // ------------------------------------------------------------------ exactly-once

    @Test
    @DisplayName("Exactly-once is supported with static assignment, explicit or implied by exactly.once.support=required")
    void exactlyOnceSupportedWithStaticAssignment() {
        Map<String, String> required = new HashMap<>(props);
        required.put("exactly.once.support", "required");
        assertEquals(ExactlyOnceSupport.SUPPORTED, connector.exactlyOnceSupport(required));

        Map<String, String> explicit = new HashMap<>(props);
        explicit.put("partition.assignment", "static");
        assertEquals(ExactlyOnceSupport.SUPPORTED, connector.exactlyOnceSupport(explicit));
    }

    @Test
    @DisplayName("Exactly-once is not supported with group assignment or an invalid config")
    void exactlyOnceUnsupportedWithGroupAssignment() {
        assertEquals(ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(props));
        Map<String, String> group = new HashMap<>(props);
        group.put("exactly.once.support", "required");
        group.put("partition.assignment", "group");
        assertEquals(ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(group));
        assertEquals(ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(new HashMap<>()));
    }

    @Test
    @DisplayName("exactly.once.support=required with partition.assignment=group is reported by validation")
    void exactlyOnceWithGroupAssignmentRejected() {
        props.put("exactly.once.support", "required");
        props.put("partition.assignment", "group");
        List<String> errors = errors("partition.assignment");
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("static"), errors.get(0));
    }

    @Test
    @DisplayName("partition.assignment only accepts group or static")
    void invalidAssignmentRejected() {
        props.put("partition.assignment", "random");
        assertThrows(ConfigException.class, () -> new CustomSourceConnectorConfig(props));
    }

    // ------------------------------------------------------------------ static assignment

    @Test
    @DisplayName("Static assignment spreads all partitions round-robin over the tasks")
    void staticAssignmentRoundRobin() {
        addTopic(source, "a", 3);
        addTopic(source, "b", 2);
        props.put("partition.assignment", "static");
        connector.start(props);

        List<Map<String, String>> configs = connector.taskConfigs(2);
        assertEquals(2, configs.size());
        assertEquals("a:0,a:2,b:1", configs.get(0).get(CustomSourceConnector.TASK_PARTITIONS_CONFIG));
        assertEquals("a:1,b:0", configs.get(1).get(CustomSourceConnector.TASK_PARTITIONS_CONFIG));
        assertEquals("a,b", configs.get(0).get(CustomSourceConnector.TASK_TOPICS_CONFIG));
    }

    @Test
    @DisplayName("Static assignment never creates more tasks than partitions")
    void staticAssignmentCapsTasks() {
        addTopic(source, "a", 2);
        props.put("topics", "a");
        props.put("partition.assignment", "static");
        connector.start(props);
        assertEquals(2, connector.taskConfigs(10).size());
    }

    @Test
    @DisplayName("With static assignment, added source partitions reconfigure the tasks")
    void staticAssignmentFollowsPartitionChanges() throws Exception {
        addTopic(source, "a", 2);
        props.put("topics", "a");
        props.put("partition.assignment", "static");
        connector.start(props);

        connector.refreshTopics();
        verify(context, never()).requestTaskReconfiguration();

        source.createPartitions(java.util.Collections.singletonMap("a",
                org.apache.kafka.clients.admin.NewPartitions.increaseTo(4))).all().get();
        connector.refreshTopics();

        verify(context).requestTaskReconfiguration();
        assertEquals("a:0,a:1,a:2,a:3", connector.taskConfigs(1).get(0).get(CustomSourceConnector.TASK_PARTITIONS_CONFIG));
    }

    @Test
    @DisplayName("With group assignment, added partitions need no reconfiguration (the consumer group handles them)")
    void groupAssignmentIgnoresPartitionChanges() throws Exception {
        addTopic(source, "a", 2);
        props.put("topics.regex", "a");
        props.remove("topics");
        connector.start(props);

        source.createPartitions(java.util.Collections.singletonMap("a",
                org.apache.kafka.clients.admin.NewPartitions.increaseTo(4))).all().get();
        connector.refreshTopics();

        verify(context, never()).requestTaskReconfiguration();
        assertNull(connector.taskConfigs(1).get(0).get(CustomSourceConnector.TASK_PARTITIONS_CONFIG));
    }
}
