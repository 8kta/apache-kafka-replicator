package com.octavalo.kafka.connector;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.*;

class OffsetSyncsTest {

    private static final TopicPartition TP = new TopicPartition("orders.v2", 3);

    private static OffsetSyncs.Sync sync(long source, long target) {
        return new OffsetSyncs.Sync(TP, source, target);
    }

    @Test
    @DisplayName("Syncs round-trip through their record encoding; malformed records are ignored")
    void encoding() {
        OffsetSyncs.Sync decoded = OffsetSyncs.decode(OffsetSyncs.key(TP), OffsetSyncs.value(42, 57));
        assertEquals(TP, decoded.source);
        assertEquals(42, decoded.sourceOffset);
        assertEquals(57, decoded.targetOffset);
        assertNull(OffsetSyncs.decode(null, OffsetSyncs.value(1, 1)));
        assertNull(OffsetSyncs.decode("nonsense".getBytes(StandardCharsets.UTF_8), OffsetSyncs.value(1, 1)));
        assertNull(OffsetSyncs.decode(OffsetSyncs.key(TP), "1;2".getBytes(StandardCharsets.UTF_8)));
        assertNull(OffsetSyncs.decode("x:t".getBytes(StandardCharsets.UTF_8), OffsetSyncs.value(1, 1)));
    }

    @Test
    @DisplayName("A committed offset equal to a sync translates exactly; past it, to the record after the sync")
    void translation() {
        OffsetSyncs.Store store = new OffsetSyncs.Store();
        assertFalse(store.translate(TP, 10).isPresent(), "nothing known yet");

        store.add(sync(100, 1000));
        store.add(sync(200, 1105));
        assertEquals(OptionalLong.of(1000), store.translate(TP, 100));
        assertEquals(OptionalLong.of(1001), store.translate(TP, 150), "re-reads 101..149 rather than risk skipping");
        assertEquals(OptionalLong.of(1105), store.translate(TP, 200));
        assertEquals(OptionalLong.of(1106), store.translate(TP, 5000), "beyond the last sync");
        assertFalse(store.translate(TP, 99).isPresent(), "older than every sync: can't be translated safely");
        assertFalse(store.translate(new TopicPartition("other", 3), 150).isPresent());
    }

    @Test
    @DisplayName("After records were copied again (restart), the new sync replaces the syncs of the old copies")
    void recopiedRecords() {
        OffsetSyncs.Store store = new OffsetSyncs.Store();
        store.add(sync(100, 100));
        store.add(sync(200, 200));
        store.add(sync(300, 300));
        // restart: offset 150 onwards copied again, landing after the old copies
        store.add(sync(150, 351));
        assertEquals(OptionalLong.of(351), store.translate(TP, 150));
        assertEquals(OptionalLong.of(352), store.translate(TP, 250), "the old mapping 200->200 is gone");
        assertEquals(OptionalLong.of(101), store.translate(TP, 120), "earlier syncs still valid");
        assertEquals(2, store.size(TP));
    }

    @Test
    @DisplayName("History is thinned to a bounded size and translations stay on the safe side")
    void thinning() {
        OffsetSyncs.Store store = new OffsetSyncs.Store();
        for (int i = 0; i < 5000; i++) {
            store.add(sync(i * 10L, i * 10L + 7));
        }
        assertTrue(store.size(TP) <= OffsetSyncs.Store.MAX_SYNCS_PER_PARTITION, "size " + store.size(TP));
        for (long committed = 0; committed < 50_000; committed += 997) {
            long translated = store.translate(TP, committed).getAsLong();
            long exact = committed + 7;
            assertTrue(translated <= exact, committed + " -> " + translated + " would skip records");
        }
        assertEquals(OptionalLong.of(49_997), store.translate(TP, 49_990), "recent syncs are kept exactly");
    }

    @Test
    @DisplayName("The emitter writes the first sync of a partition, then at most one per interval")
    void emitter() {
        OffsetSyncs.Emitter emitter = new OffsetSyncs.Emitter(1000);
        assertTrue(emitter.shouldEmit(TP, 0));
        assertFalse(emitter.shouldEmit(TP, 999));
        assertTrue(emitter.shouldEmit(TP, 1000));
        assertTrue(emitter.shouldEmit(new TopicPartition("other", 0), 1001));
        emitter.forget(Collections.singleton(TP));
        assertTrue(emitter.shouldEmit(TP, 1001), "a partition assigned again starts with a sync");
    }
}
