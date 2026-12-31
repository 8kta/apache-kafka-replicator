package com.octavalo.kafka.connector.tools;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ConnectorSubmitterTest {

    @Test
    @DisplayName("Connector configs are read from .properties and .json files, named after the file unless set")
    void readsDirectory(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("a-orders.properties"),
                "connector.class=com.octavalo.kafka.connector.CustomSourceConnector\ntopics=orders\npassword=${env:SECRET}\n");
        Files.writeString(dir.resolve("b-flat.json"), "{\"connector.class\":\"X\",\"tasks.max\":3}");
        Files.writeString(dir.resolve("c-wrapped.json"), "{\"name\":\"payments-dr\",\"config\":{\"connector.class\":\"X\"}}");
        Files.writeString(dir.resolve("notes.txt"), "ignored");

        List<ConnectorSubmitter.Connector> connectors = ConnectorSubmitter.readDirectory(dir);
        assertEquals(3, connectors.size());
        assertEquals("a-orders", connectors.get(0).name);
        assertEquals("orders", connectors.get(0).config.get("topics"));
        assertEquals("${env:SECRET}", connectors.get(0).config.get("password"), "placeholders are left to Connect");
        assertEquals("a-orders", connectors.get(0).config.get("name"));
        assertEquals("b-flat", connectors.get(1).name);
        assertEquals("3", connectors.get(1).config.get("tasks.max"), "JSON numbers become strings");
        assertEquals("payments-dr", connectors.get(2).name);
        assertEquals("X", connectors.get(2).config.get("connector.class"));
    }

    @Test
    @DisplayName("A missing or empty directory means no connectors")
    void missingDirectory(@TempDir Path dir) throws Exception {
        assertTrue(ConnectorSubmitter.readDirectory(dir.resolve("nope")).isEmpty());
        assertTrue(ConnectorSubmitter.readDirectory(dir).isEmpty());
    }
}
