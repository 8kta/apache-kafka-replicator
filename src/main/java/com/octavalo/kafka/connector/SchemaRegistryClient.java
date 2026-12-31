package com.octavalo.kafka.connector;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** The few Confluent Schema Registry REST calls the schema translation needs. */
interface SchemaRegistryClient {

    /** A schema as the registry stores it. */
    final class Schema {
        final String schema;
        final String type;
        final List<Reference> references;

        Schema(String schema, String type, List<Reference> references) {
            this.schema = schema;
            this.type = type == null ? "AVRO" : type;
            this.references = references;
        }
    }

    final class Reference {
        final String name;
        final String subject;
        final int version;

        Reference(String name, String subject, int version) {
            this.name = name;
            this.subject = subject;
            this.version = version;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Reference)) {
                return false;
            }
            Reference r = (Reference) o;
            return version == r.version && name.equals(r.name) && subject.equals(r.subject);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, subject, version);
        }
    }

    /** Thrown for a 404: the schema or subject does not exist. */
    final class NotFoundException extends IOException {
        NotFoundException(String message) {
            super(message);
        }
    }

    /** Thrown when the registry refuses a request (e.g. an incompatible schema); retrying won't help. */
    final class RejectedException extends IOException {
        RejectedException(String message) {
            super(message);
        }
    }

    /** The schema with this ID, or NotFoundException. */
    Schema schemaById(int id) throws IOException;

    /** Subjects (with versions) the schema with this ID is registered under. */
    List<Reference> subjectsOf(int id) throws IOException;

    Schema schemaVersion(String subject, int version) throws IOException;

    /** Registers the schema under the subject (a no-op if already there); returns its ID. */
    int register(String subject, Schema schema) throws IOException;

    /** The version the schema has under the subject. */
    int versionOf(String subject, Schema schema) throws IOException;

    /** Client using java.net.http. */
    final class Http implements SchemaRegistryClient {
        private static final ObjectMapper JSON = new ObjectMapper();
        private static final String CONTENT_TYPE = "application/vnd.schemaregistry.v1+json";

        private final String baseUrl;
        private final String authorization;
        private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

        Http(String baseUrl, String basicAuthUserInfo) {
            this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
            this.authorization = basicAuthUserInfo == null || basicAuthUserInfo.isEmpty() ? null
                    : "Basic " + Base64.getEncoder().encodeToString(basicAuthUserInfo.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public Schema schemaById(int id) throws IOException {
            return parseSchema(get("/schemas/ids/" + id));
        }

        @Override
        public List<Reference> subjectsOf(int id) throws IOException {
            List<Reference> result = new ArrayList<>();
            for (JsonNode node : get("/schemas/ids/" + id + "/versions")) {
                result.add(new Reference("", node.path("subject").asText(), node.path("version").asInt()));
            }
            return result;
        }

        @Override
        public Schema schemaVersion(String subject, int version) throws IOException {
            return parseSchema(get("/subjects/" + encode(subject) + "/versions/" + version));
        }

        @Override
        public int register(String subject, Schema schema) throws IOException {
            return post("/subjects/" + encode(subject) + "/versions", body(schema)).path("id").asInt();
        }

        @Override
        public int versionOf(String subject, Schema schema) throws IOException {
            return post("/subjects/" + encode(subject), body(schema)).path("version").asInt();
        }

        private static String encode(String subject) {
            return URLEncoder.encode(subject, StandardCharsets.UTF_8).replace("+", "%20");
        }

        private static Schema parseSchema(JsonNode node) {
            List<Reference> references = new ArrayList<>();
            for (JsonNode ref : node.path("references")) {
                references.add(new Reference(ref.path("name").asText(), ref.path("subject").asText(), ref.path("version").asInt()));
            }
            return new Schema(node.path("schema").asText(), node.hasNonNull("schemaType") ? node.get("schemaType").asText() : null,
                    references);
        }

        private static String body(Schema schema) throws IOException {
            ObjectNode body = JSON.createObjectNode();
            body.put("schema", schema.schema);
            if (!"AVRO".equals(schema.type)) {
                body.put("schemaType", schema.type);
            }
            if (!schema.references.isEmpty()) {
                ArrayNode refs = body.putArray("references");
                for (Reference ref : schema.references) {
                    refs.addObject().put("name", ref.name).put("subject", ref.subject).put("version", ref.version);
                }
            }
            return JSON.writeValueAsString(body);
        }

        private JsonNode get(String path) throws IOException {
            return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET(), path);
        }

        private JsonNode post(String path, String body) throws IOException {
            return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).header("Content-Type", CONTENT_TYPE)
                    .POST(HttpRequest.BodyPublishers.ofString(body)), path);
        }

        private JsonNode send(HttpRequest.Builder builder, String path) throws IOException {
            builder.timeout(Duration.ofSeconds(30)).header("Accept", CONTENT_TYPE);
            if (authorization != null) {
                builder.header("Authorization", authorization);
            }
            HttpResponse<String> response;
            try {
                response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", e);
            }
            int status = response.statusCode();
            if (status == 404) {
                throw new NotFoundException(baseUrl + path + " not found: " + response.body());
            }
            if (status == 401 || status == 403 || status == 409 || status == 422) {
                throw new RejectedException(baseUrl + path + " -> HTTP " + status + ": " + response.body());
            }
            if (status / 100 != 2) {
                throw new IOException(baseUrl + path + " -> HTTP " + status + ": " + response.body());
            }
            return JSON.readTree(response.body());
        }
    }
}
