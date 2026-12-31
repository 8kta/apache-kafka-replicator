package com.octavalo.kafka.connector.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.Reader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Dedicated mode of the Docker image: creates or updates the connectors described by the files in a directory
 * through the Connect REST API, once the worker is up.
 *
 * <ul>
 *   <li>{@code name.properties}: connector settings; the connector is named after the file unless it sets {@code name}</li>
 *   <li>{@code name.json}: either the settings as a JSON object, or {@code {"name": ..., "config": {...}}}</li>
 * </ul>
 * Exits with status 1 when a connector is rejected, so the container stops instead of running half configured.
 */
public final class ConnectorSubmitter {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration WAIT_FOR_WORKER = Duration.ofMinutes(5);

    private final String baseUrl;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    ConnectorSubmitter(String baseUrl) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: ConnectorSubmitter <connect-rest-url> <connectors-directory>");
            System.exit(2);
        }
        ConnectorSubmitter submitter = new ConnectorSubmitter(args[0]);
        List<Connector> connectors = readDirectory(Paths.get(args[1]));
        if (connectors.isEmpty()) {
            return;
        }
        try {
            submitter.waitForWorker();
            for (Connector connector : connectors) {
                submitter.submit(connector);
            }
        } catch (Exception e) {
            System.err.println("[replicator] " + e.getMessage());
            System.exit(1);
        }
    }

    /** A connector to create: its name and settings. */
    static final class Connector {
        final String name;
        final Map<String, String> config;
        final String file;

        Connector(String name, Map<String, String> config, String file) {
            this.name = name;
            this.config = config;
            this.file = file;
        }
    }

    /** Reads every .properties and .json file in the directory, in name order. */
    static List<Connector> readDirectory(Path dir) throws IOException {
        List<Connector> result = new ArrayList<>();
        if (!Files.isDirectory(dir)) {
            return result;
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir)) {
            stream.forEach(files::add);
        }
        Collections.sort(files);
        for (Path file : files) {
            String fileName = file.getFileName().toString();
            if (fileName.endsWith(".properties")) {
                result.add(readProperties(file, fileName.substring(0, fileName.length() - ".properties".length())));
            } else if (fileName.endsWith(".json")) {
                result.add(readJson(file, fileName.substring(0, fileName.length() - ".json".length())));
            }
        }
        return result;
    }

    static Connector readProperties(Path file, String defaultName) throws IOException {
        Properties props = new Properties();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            props.load(reader);
        }
        Map<String, String> config = new LinkedHashMap<>();
        for (String key : props.stringPropertyNames()) {
            config.put(key, props.getProperty(key).trim());
        }
        return named(config, defaultName, file);
    }

    static Connector readJson(Path file, String defaultName) throws IOException {
        JsonNode root = JSON.readTree(file.toFile());
        JsonNode settings = root.has("config") && root.get("config").isObject() ? root.get("config") : root;
        Map<String, String> config = new LinkedHashMap<>();
        for (Iterator<Map.Entry<String, JsonNode>> it = settings.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> field = it.next();
            config.put(field.getKey(), field.getValue().isTextual() ? field.getValue().asText() : field.getValue().toString());
        }
        if (root.has("config") && root.hasNonNull("name") && !config.containsKey("name")) {
            config.put("name", root.get("name").asText());
        }
        return named(config, defaultName, file);
    }

    private static Connector named(Map<String, String> config, String defaultName, Path file) {
        String name = config.getOrDefault("name", defaultName);
        config.put("name", name);
        return new Connector(name, config, file.getFileName().toString());
    }

    void waitForWorker() throws Exception {
        long deadline = System.currentTimeMillis() + WAIT_FOR_WORKER.toMillis();
        while (true) {
            try {
                HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/connectors"))
                        .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) {
                    return;
                }
            } catch (IOException e) {
                // not listening yet
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("The Connect worker did not answer on " + baseUrl + " within " + WAIT_FOR_WORKER);
            }
            Thread.sleep(1000);
        }
    }

    /** Creates or updates one connector; retries while the Connect cluster is rebalancing. */
    void submit(Connector connector) throws Exception {
        ObjectNode body = JSON.valueToTree(connector.config);
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/connectors/" + connector.name + "/config"))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))).build();
        long deadline = System.currentTimeMillis() + WAIT_FOR_WORKER.toMillis();
        while (true) {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (status == 200 || status == 201) {
                System.out.printf("[replicator] connector '%s' %s from %s%n", connector.name,
                        status == 201 ? "created" : "updated", connector.file);
                return;
            }
            // 409: rebalance in progress; 5xx: the worker is still joining the group
            boolean retry = status == 409 || status >= 500;
            if (!retry || System.currentTimeMillis() > deadline) {
                throw new IllegalStateException(String.format("Connector '%s' from %s was rejected (HTTP %d): %s",
                        connector.name, connector.file, status, response.body()));
            }
            Thread.sleep(2000);
        }
    }
}
