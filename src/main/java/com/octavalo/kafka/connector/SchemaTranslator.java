package com.octavalo.kafka.connector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Rewrites the schema ID in records serialized in Confluent's wire format (magic byte 0, then a 4-byte schema ID,
 * then the payload) from the source Schema Registry's ID to the target registry's, registering the schema there
 * first. Records not in that format are copied unchanged.
 *
 * The schema is registered in the target under the subject it has in the source, with subjects named after the
 * topic ({@code <topic>-key}, {@code <topic>-value}) renamed like the topic. Referenced schemas are registered
 * first, under their own subjects.
 */
final class SchemaTranslator {

    private static final Logger log = LoggerFactory.getLogger(SchemaTranslator.class);
    private static final byte MAGIC = 0;

    private final SchemaRegistryClient source;
    private final SchemaRegistryClient target;
    private final TopicNamer namer;
    /** (source ID, target subject) -> target ID. */
    private final Map<String, Integer> ids = new ConcurrentHashMap<>();
    /** Source IDs that don't exist: the bytes only looked like the wire format. */
    private final Set<Integer> unknown = ConcurrentHashMap.newKeySet();

    SchemaTranslator(SchemaRegistryClient source, SchemaRegistryClient target, TopicNamer namer) {
        this.source = source;
        this.target = target;
        this.namer = namer;
    }

    /**
     * Returns {@code data} with its schema ID translated, or unchanged when it isn't in the wire format.
     * Throws IOException when a registry can't be reached (retriable) or
     * {@link SchemaRegistryClient.RejectedException} when the target refuses the schema.
     */
    byte[] translate(String sourceTopic, boolean isKey, byte[] data) throws IOException {
        if (data == null || data.length < 5 || data[0] != MAGIC) {
            return data;
        }
        int sourceId = ByteBuffer.wrap(data, 1, 4).getInt();
        if (unknown.contains(sourceId)) {
            return data;
        }
        String suffix = isKey ? "-key" : "-value";
        Integer targetId;
        try {
            targetId = targetId(sourceId, sourceTopic + suffix, namer.targetTopic(sourceTopic) + suffix);
        } catch (SchemaRegistryClient.NotFoundException e) {
            log.warn("Schema ID {} in a {} of '{}' is not in the source Schema Registry; copying such records "
                    + "unchanged", sourceId, isKey ? "key" : "value", sourceTopic);
            unknown.add(sourceId);
            return data;
        }
        if (targetId == sourceId) {
            return data;
        }
        byte[] copy = data.clone();
        ByteBuffer.wrap(copy, 1, 4).putInt(targetId);
        return copy;
    }

    private int targetId(int sourceId, String topicSubject, String targetTopicSubject) throws IOException {
        String cacheKey = sourceId + "\u0000" + targetTopicSubject;
        Integer cached = ids.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        SchemaRegistryClient.Schema schema = source.schemaById(sourceId);
        String subject = targetTopicSubject;
        List<SchemaRegistryClient.Reference> subjects = source.subjectsOf(sourceId);
        boolean topicNamed = subjects.isEmpty();
        for (SchemaRegistryClient.Reference s : subjects) {
            topicNamed |= s.subject.equals(topicSubject);
        }
        if (!topicNamed) {
            // Registered under another naming strategy (e.g. the record name): keep that subject
            subject = subjects.get(0).subject;
        }
        int id = target.register(subject, withTargetReferences(schema));
        ids.put(cacheKey, id);
        log.info("Schema {} of the source registry is {} in the target registry (subject '{}')", sourceId, id, subject);
        return id;
    }

    /** Registers referenced schemas in the target and points the references at the target versions. */
    private SchemaRegistryClient.Schema withTargetReferences(SchemaRegistryClient.Schema schema) throws IOException {
        if (schema.references.isEmpty()) {
            return schema;
        }
        List<SchemaRegistryClient.Reference> translated = new ArrayList<>();
        for (SchemaRegistryClient.Reference ref : schema.references) {
            SchemaRegistryClient.Schema referenced = withTargetReferences(source.schemaVersion(ref.subject, ref.version));
            target.register(ref.subject, referenced);
            translated.add(new SchemaRegistryClient.Reference(ref.name, ref.subject, target.versionOf(ref.subject, referenced)));
        }
        return new SchemaRegistryClient.Schema(schema.schema, schema.type, translated);
    }
}
