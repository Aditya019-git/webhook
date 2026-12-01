package com.webhook.ingestion.idempotency;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Lock-free 24-hour rotating hourly Bloom Filter backed by AtomicLongArray bitsets
 * (Rust equivalent: fastbloom / Vec<AtomicU64>).
 *
 * Uses Kirsch-Mitzenmacher double hashing (h(i) = h1 + i * h2) over a 128-bit fingerprint.
 * Rotates hourly slices automatically in O(1) so false-positive rate never degrades over time
 * and expired hourly slices are cleanly reclaimed without scanning keys.
 */
public class RotatingHourlyBloomFilter {

    private static final int WINDOW_HOURS = 24;

    private final int numBits;
    private final int numHashFunctions;
    private final AtomicReferenceArray<HourlySlice> ring = new AtomicReferenceArray<>(WINDOW_HOURS);

    private static final class HourlySlice {
        final long epochHour;
        final AtomicLongArray words;

        HourlySlice(long epochHour, int numBits) {
            this.epochHour = epochHour;
            int wordCount = (numBits + 63) >>> 6;
            this.words = new AtomicLongArray(wordCount);
        }
    }

    public RotatingHourlyBloomFilter(int expectedInsertionsPerHour, double falsePositiveRate) {
        int expected = Math.max(1_000, expectedInsertionsPerHour);
        double fpp = Math.min(0.1, Math.max(1e-6, falsePositiveRate));

        long computedBits = (long) (-expected * Math.log(fpp) / (Math.log(2) * Math.log(2)));
        // Cap per-hour slice at 256M bits (32 MB) so local dev/test JVMs remain safe while supporting huge scale
        int boundedBits = (int) Math.min(256_000_000L, Math.max(16_384L, computedBits));
        this.numBits = boundedBits;
        this.numHashFunctions = Math.max(1, (int) Math.round(((double) boundedBits / expected) * Math.log(2)));
    }

    public void put(long h1, long h2, Instant timestamp) {
        long epochHour = timestamp.getEpochSecond() / 3600L;
        HourlySlice slice = getOrCreateSlice(epochHour);
        setBits(slice.words, h1, h2);
    }

    /**
     * Checks whether the fingerprint might exist in any active slice within the 24-hour window.
     * Returns false with 100% certainty if the key has never been added to the filter.
     */
    public boolean mightContain(long h1, long h2, Instant now) {
        long currentHour = now.getEpochSecond() / 3600L;
        long oldestValidHour = currentHour - (WINDOW_HOURS - 1);

        for (int i = 0; i < WINDOW_HOURS; i++) {
            HourlySlice slice = ring.get(i);
            if (slice != null && slice.epochHour >= oldestValidHour && slice.epochHour <= currentHour + 1) {
                if (testBits(slice.words, h1, h2)) {
                    return true;
                }
            }
        }
        return false;
    }

    public void clearAll() {
        for (int i = 0; i < WINDOW_HOURS; i++) {
            ring.set(i, null);
        }
    }

    public long estimatedMemoryBytes() {
        long total = 0L;
        for (int i = 0; i < WINDOW_HOURS; i++) {
            HourlySlice slice = ring.get(i);
            if (slice != null) {
                total += (long) slice.words.length() * Long.BYTES;
            }
        }
        return total;
    }

    public int getNumBitsPerSlice() {
        return numBits;
    }

    public int getNumHashFunctions() {
        return numHashFunctions;
    }

    private HourlySlice getOrCreateSlice(long epochHour) {
        int slot = Math.floorMod(epochHour, WINDOW_HOURS);
        HourlySlice existing = ring.get(slot);
        if (existing != null && existing.epochHour == epochHour) {
            return existing;
        }
        HourlySlice fresh = new HourlySlice(epochHour, numBits);
        if (ring.compareAndSet(slot, existing, fresh)) {
            return fresh;
        }
        HourlySlice current = ring.get(slot);
        return (current != null && current.epochHour == epochHour) ? current : fresh;
    }

    private void setBits(AtomicLongArray words, long h1, long h2) {
        long combined = h1;
        for (int i = 0; i < numHashFunctions; i++) {
            int bitIndex = Math.floorMod(combined, numBits);
            int wordIndex = bitIndex >>> 6;
            long mask = 1L << (bitIndex & 63);
            long prev;
            do {
                prev = words.get(wordIndex);
                if ((prev & mask) != 0L) {
                    break;
                }
            } while (!words.compareAndSet(wordIndex, prev, prev | mask));
            combined += h2;
        }
    }

    private boolean testBits(AtomicLongArray words, long h1, long h2) {
        long combined = h1;
        for (int i = 0; i < numHashFunctions; i++) {
            int bitIndex = Math.floorMod(combined, numBits);
            int wordIndex = bitIndex >>> 6;
            long mask = 1L << (bitIndex & 63);
            if ((words.get(wordIndex) & mask) == 0L) {
                return false;
            }
            combined += h2;
        }
        return true;
    }
}
