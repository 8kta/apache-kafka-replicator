package com.octavalo.kafka.connector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** In-memory Schema Registry: global IDs per distinct schema, versions per subject. */
final class FakeSchemaRegistry implements SchemaRegistryClient {

    private final Map<Integer, Schema> byId = new HashMap<>();
    private final Map<String, List<Integer>> subjects = new HashMap<>();
    private int nextId;
    int calls;
    IOException failure;

    FakeSchemaRegistry(int firstId) {
        this.nextId = firstId;
    }

    private void maybeFail() throws IOException {
        calls++;
        if (failure != null) {
            throw failure;
        }
    }

    private static String identity(Schema s) {
        return s.type + "|" + s.schema + "|" + s.references.size() + s.references.stream()
                .map(r -> r.name + "@" + r.subject + "@" + r.version).reduce("", String::concat);
    }

    private Integer find(Schema schema) {
        for (Map.Entry<Integer, Schema> e : byId.entrySet()) {
            if (identity(e.getValue()).equals(identity(schema))) {
                return e.getKey();
            }
        }
        return null;
    }

    @Override
    public Schema schemaById(int id) throws IOException {
        maybeFail();
        Schema s = byId.get(id);
        if (s == null) {
            throw new NotFoundException("id " + id);
        }
        return s;
    }

    @Override
    public List<Reference> subjectsOf(int id) throws IOException {
        maybeFail();
        List<Reference> result = new ArrayList<>();
        subjects.forEach((subject, ids) -> {
            for (int v = 0; v < ids.size(); v++) {
                if (ids.get(v) == id) {
                    result.add(new Reference("", subject, v + 1));
                }
            }
        });
        return result;
    }

    @Override
    public Schema schemaVersion(String subject, int version) throws IOException {
        maybeFail();
        List<Integer> ids = subjects.get(subject);
        if (ids == null || version > ids.size()) {
            throw new NotFoundException(subject + "/" + version);
        }
        return byId.get(ids.get(version - 1));
    }

    @Override
    public int register(String subject, Schema schema) throws IOException {
        maybeFail();
        Integer id = find(schema);
        if (id == null) {
            id = nextId++;
            byId.put(id, schema);
        }
        List<Integer> versions = subjects.computeIfAbsent(subject, s -> new ArrayList<>());
        if (!versions.contains(id)) {
            versions.add(id);
        }
        return id;
    }

    @Override
    public int versionOf(String subject, Schema schema) throws IOException {
        maybeFail();
        Integer id = find(schema);
        List<Integer> versions = subjects.get(subject);
        if (id == null || versions == null || !versions.contains(id)) {
            throw new NotFoundException(subject);
        }
        return versions.indexOf(id) + 1;
    }

    List<String> subjects() {
        return new ArrayList<>(subjects.keySet());
    }
}
