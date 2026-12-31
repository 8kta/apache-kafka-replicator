package com.octavalo.kafka.connector.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** Minimal client for the Kafka Connect REST API used by the end-to-end tests. */
final class ConnectRestClient {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final String baseUrl;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

    ConnectRestClient(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    JsonNode connectorPlugins() {
        return send("GET", "/connector-plugins", null, 200);
    }

    void createConnector(String name, Map<String, String> config) {
        Map<String, Object> body = Map.of("name", name, "config", config);
        send("POST", "/connectors", body, 201);
    }

    /** Creates a connector expecting Connect to reject it; returns the error body. */
    JsonNode createConnectorExpectingRejection(String name, Map<String, String> config) {
        return send("POST", "/connectors", Map.of("name", name, "config", config), 400);
    }

    java.util.List<String> connectorNames() {
        java.util.List<String> names = new java.util.ArrayList<>();
        send("GET", "/connectors", null, 200).forEach(n -> names.add(n.asText()));
        return names;
    }

    void deleteConnector(String name) {
        send("DELETE", "/connectors/" + name, null, 204, 404);
    }

    void restartConnectorAndTasks(String name) {
        send("POST", "/connectors/" + name + "/restart?includeTasks=true", null, 202, 204);
    }

    /** Returns null while the connector is not known yet. */
    JsonNode status(String name) {
        return send("GET", "/connectors/" + name + "/status", null, 200, 404);
    }

    private JsonNode send(String method, String path, Object body, int... okStatuses) {
        try {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(30))
                    .header("Accept", "application/json");
            if (body != null) {
                request.header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
            } else {
                request.method(method, HttpRequest.BodyPublishers.noBody());
            }
            HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            for (int ok : okStatuses) {
                if (response.statusCode() == ok) {
                    if (response.statusCode() == 404 || response.body() == null || response.body().isEmpty()) {
                        return null;
                    }
                    return JSON.readTree(response.body());
                }
            }
            throw new IllegalStateException(method + " " + path + " -> HTTP " + response.statusCode() + ": " + response.body());
        } catch (IOException e) {
            throw new IllegalStateException(method + " " + path + " failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
