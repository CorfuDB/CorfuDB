package org.corfudb.common.util;

import java.util.Map;
import java.util.UUID;

/**
 * Dependency-free structural memory size estimators.
 */
public final class Memory {

    /**
     * Empirical approximation (bytes) of an {@link java.util.EnumMap} shell and its
     * internal backing array sized for {@code LogUnitMetadataType} (~11 constants) on a
     * 64-bit HotSpot JVM with compressed oops.
     */
    private static final int ENUM_MAP_BASE_BYTES = 128;

    /**
     * Empirical approximation (bytes) of a nested {@code BACKPOINTER_MAP}
     * ({@code HashMap<UUID, Long>}) shell and initial bucket array.
     */
    private static final int BACKPOINTER_MAP_BASE_BYTES = 112;

    /**
     * Empirical approximation (bytes) per entry in {@code BACKPOINTER_MAP}:
     * {@code HashMap.Node} (32 B) + {@code UUID} key (32 B) + boxed {@code Long} value (24 B).
     */
    private static final int BYTES_PER_BACKPOINTER_ENTRY = 88;

    /**
     * Empirical approximation (bytes) for a boxed {@link Long} metadata value.
     */
    private static final int LONG_VALUE_BYTES = 24;

    /**
     * Empirical approximation (bytes) for a {@link UUID} metadata value.
     */
    private static final int UUID_VALUE_BYTES = 32;

    /**
     * Empirical approximation (bytes) for other scalar metadata values (shared enum
     * constants or small boxed primitives).
     */
    private static final int SCALAR_VALUE_BYTES = 16;

    private Memory() {
    }

    /**
     * Estimates the in-heap memory footprint, in bytes, of a log-entry metadata map.
     *
     * <p>The result is a structural O(1) approximation (O(entries) in the top-level map,
     * O(1) in any nested backpointer map via {@link Map#size()}) intended for cache weighers
     * and observability metrics, calibrated to 64-bit HotSpot compressed-oops layouts.
     *
     * @param metadataMap the metadata map to estimate; may be {@code null} or empty
     * @return estimated heap footprint in bytes, or {@code 0} if {@code metadataMap} is
     *     {@code null}
     */
    public static int metadataSize(Map<?, ?> metadataMap) {
        if (metadataMap == null) {
            return 0;
        }
        long total = ENUM_MAP_BASE_BYTES;
        for (Object value : metadataMap.values()) {
            total += valueSize(value);
        }
        return total > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) total;
    }

    private static long valueSize(Object value) {
        if (value == null) {
            return 0L;
        }
        if (value instanceof Map) {
            return BACKPOINTER_MAP_BASE_BYTES
                    + (long) ((Map<?, ?>) value).size() * BYTES_PER_BACKPOINTER_ENTRY;
        }
        if (value instanceof Long) {
            return LONG_VALUE_BYTES;
        }
        if (value instanceof UUID) {
            return UUID_VALUE_BYTES;
        }
        return SCALAR_VALUE_BYTES;
    }
}
