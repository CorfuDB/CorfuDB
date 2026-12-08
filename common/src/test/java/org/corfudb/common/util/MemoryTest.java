package org.corfudb.common.util;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link Memory}.
 */
public class MemoryTest {

    @Test
    void testMetadataSizeNullAndEmpty() {
        assertThat(Memory.metadataSize(null)).isZero();
        int emptySize = Memory.metadataSize(Collections.emptyMap());
        assertThat(emptySize).isPositive();
    }

    @Test
    void testMetadataSizeScalarOnly() {
        Map<String, Object> scalars = new HashMap<>();
        scalars.put("GLOBAL_ADDRESS", 100L);
        scalars.put("EPOCH", 1L);
        scalars.put("CLIENT_ID", UUID.randomUUID());
        scalars.put("THREAD_ID", 7L);

        int emptySize = Memory.metadataSize(Collections.emptyMap());
        int scalarSize = Memory.metadataSize(scalars);
        assertThat(scalarSize).isGreaterThan(emptySize);
    }

    @Test
    void testMetadataSizeBackpointerScaling() {
        int prevSize = Memory.metadataSize(Collections.emptyMap());
        int prevDelta = 0;

        for (int n : new int[]{1, 2, 4, 8}) {
            Map<UUID, Long> backpointers = new HashMap<>();
            for (int i = 0; i < n; i++) {
                backpointers.put(UUID.randomUUID(), (long) i);
            }
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("GLOBAL_ADDRESS", 100L);
            metadata.put("EPOCH", 1L);
            metadata.put("CLIENT_ID", UUID.randomUUID());
            metadata.put("THREAD_ID", 7L);
            metadata.put("BACKPOINTER_MAP", backpointers);

            int size = Memory.metadataSize(metadata);
            assertThat(size).isGreaterThan(prevSize);
            if (n > 1) {
                int delta = size - prevSize;
                assertThat(delta).isGreaterThan(0);
                if (prevDelta > 0) {
                    // Doubling N (1->2, 2->4, 4->8) doubles the entry contribution.
                    assertThat(delta).isGreaterThanOrEqualTo(prevDelta);
                }
                prevDelta = delta;
            }
            prevSize = size;
        }
    }
}
