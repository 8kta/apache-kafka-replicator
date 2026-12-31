package com.octavalo.kafka.connector;

import org.apache.kafka.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Map;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Offset syncs: records saying "source offset S of a source partition was copied to target offset T of the same
 * partition number in its target topic". Tasks write them to the syncs topic on the target cluster; the
 * connector's {@link OffsetTranslator} reads them into a {@link Store} to translate consumer group offsets.
 *
 * Encoding: key {@code <partition>:<source topic>}, value {@code <source offset>,<target offset>}.
 */
final class OffsetSyncs {

    private OffsetSyncs() {
    }

    static byte[] key(TopicPartition source) {
        return (source.partition() + ":" + source.topic()).getBytes(StandardCharsets.UTF_8);
    }

    static byte[] value(long sourceOffset, long targetOffset) {
        return (sourceOffset + "," + targetOffset).getBytes(StandardCharsets.UTF_8);
    }

    /** Parses one sync record, or returns null when it is malformed. */
    static Sync decode(byte[] key, byte[] value) {
        if (key == null || value == null) {
            return null;
        }
        try {
            String k = new String(key, StandardCharsets.UTF_8);
            String v = new String(value, StandardCharsets.UTF_8);
            int colon = k.indexOf(':');
            int comma = v.indexOf(',');
            if (colon <= 0 || comma <= 0) {
                return null;
            }
            return new Sync(new TopicPartition(k.substring(colon + 1), Integer.parseInt(k.substring(0, colon))),
                    Long.parseLong(v.substring(0, comma)), Long.parseLong(v.substring(comma + 1)));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static final class Sync {
        final TopicPartition source;
        final long sourceOffset;
        final long targetOffset;

        Sync(TopicPartition source, long sourceOffset, long targetOffset) {
            this.source = source;
            this.sourceOffset = sourceOffset;
            this.targetOffset = targetOffset;
        }
    }

    /**
     * Decides in the task when to write a sync: for the first record of a partition, then at most every
     * {@code intervalMs}. Called from the producer's callback thread.
     */
    static final class Emitter {
        private final long intervalMs;
        private final Map<TopicPartition, Long> lastEmitted = new ConcurrentHashMap<>();

        Emitter(long intervalMs) {
            this.intervalMs = intervalMs;
        }

        boolean shouldEmit(TopicPartition source, long nowMs) {
            Long last = lastEmitted.get(source);
            if (last != null && nowMs - last < intervalMs) {
                return false;
            }
            lastEmitted.put(source, nowMs);
            return true;
        }

        void forget(Iterable<TopicPartition> partitions) {
            for (TopicPartition tp : partitions) {
                lastEmitted.remove(tp);
            }
        }
    }

    /**
     * Known syncs per source partition, in source-offset order. Translation never skips records: a committed
     * offset C, with the closest sync (S, T) where S &lt;= C, becomes T when C == S, otherwise T + 1 (the copy of
     * the record right after S; the records between S and C are read again). So after a failover a consumer
     * re-reads at most the records written in one sync interval.
     */
    static final class Store {
        /** Entries kept per partition before older ones are thinned out. */
        static final int MAX_SYNCS_PER_PARTITION = 1024;

        private final Map<TopicPartition, TreeMap<Long, Long>> syncs = new ConcurrentHashMap<>();

        void add(Sync sync) {
            TreeMap<Long, Long> partition = syncs.computeIfAbsent(sync.source, tp -> new TreeMap<>());
            synchronized (partition) {
                // A newer sync for an offset at or before known ones means the records were copied again (e.g.
                // after a restart): the later syncs describe the earlier copies, so the new one replaces them
                partition.tailMap(sync.sourceOffset, true).clear();
                partition.put(sync.sourceOffset, sync.targetOffset);
                if (partition.size() > MAX_SYNCS_PER_PARTITION) {
                    thin(partition);
                }
            }
        }

        /** Removes every other entry of the older half. Coarser history only means more re-reading. */
        private static void thin(TreeMap<Long, Long> partition) {
            int half = partition.size() / 2;
            Iterator<Long> it = partition.keySet().iterator();
            for (int i = 0; i < half && it.hasNext(); i++) {
                it.next();
                if (i % 2 == 1) {
                    it.remove();
                }
            }
        }

        /** The target offset to resume from, or empty when no sync is old enough to translate safely. */
        OptionalLong translate(TopicPartition source, long committedOffset) {
            TreeMap<Long, Long> partition = syncs.get(source);
            if (partition == null) {
                return OptionalLong.empty();
            }
            synchronized (partition) {
                Map.Entry<Long, Long> floor = partition.floorEntry(committedOffset);
                if (floor == null) {
                    return OptionalLong.empty();
                }
                return OptionalLong.of(committedOffset == floor.getKey() ? floor.getValue() : floor.getValue() + 1);
            }
        }

        int size(TopicPartition source) {
            TreeMap<Long, Long> partition = syncs.get(source);
            return partition == null ? 0 : partition.size();
        }
    }
}
