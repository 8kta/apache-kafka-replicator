package com.octavalo.kafka.connector;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageReader;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Simulates the Kafka Connect offset store: for every source partition only the
 * offset of the last committed record is kept. Integral numbers are normalized
 * to Long, just like the JSON round trip in the real offset backing store.
 */
final class InMemoryOffsetStore implements OffsetStorageReader {

    private final Map<Map<String, Object>, Map<String, Object>> stored = new HashMap<>();

    void commit(List<SourceRecord> records) {
        if (records == null) {
            return;
        }
        for (SourceRecord record : records) {
            stored.put(normalize(record.sourcePartition()), normalize(record.sourceOffset()));
        }
    }

    void put(Map<String, ?> sourcePartition, Map<String, ?> sourceOffset) {
        stored.put(normalize(sourcePartition), normalize(sourceOffset));
    }

    int size() {
        return stored.size();
    }

    @Override
    public <T> Map<String, Object> offset(Map<String, T> partition) {
        Map<String, Object> value = stored.get(normalize(partition));
        return value == null ? null : new HashMap<>(value);
    }

    @Override
    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
        Map<Map<String, T>, Map<String, Object>> result = new HashMap<>();
        for (Map<String, T> partition : partitions) {
            Map<String, Object> value = offset(partition);
            if (value != null) {
                result.put(partition, value);
            }
        }
        return result;
    }

    private static Map<String, Object> normalize(Map<String, ?> map) {
        Map<String, Object> normalized = new HashMap<>();
        if (map == null) {
            return normalized;
        }
        for (Map.Entry<String, ?> entry : map.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
                value = ((Number) value).longValue();
            }
            normalized.put(entry.getKey(), value);
        }
        return normalized;
    }
}
