package com.webhook.ingestion.idempotency;

import java.util.function.BiConsumer;

/**
 * Pluggable L2 Persistent / Distributed Idempotency Store abstraction.
 *
 * Implementations:
 *  - {@link RocksDbIdempotencyStore}: Single-node embedded off-heap LSM-tree (Rust equiv: rocksdb / fjall)
 *  - {@link RedisIdempotencyStore}: Multi-node distributed Redis Cluster store (Rust equiv: fred / redis-rs)
 *  - {@link InMemoryIdempotencyStore}: Lightweight fallback for local unit tests
 */
public interface IdempotencyStore {

    String storeName();

    /**
     * Returns true when this store is shared across multiple stateless nodes (e.g., Redis),
     * meaning a single node's local L0 Bloom Filter cannot safely skip L2 lookups.
     */
    boolean isDistributed();

    /**
     * Atomically checks if the fingerprint exists and is unexpired; if absent or expired, inserts it.
     *
     * @param fingerprint16 16-byte SHA-256 key fingerprint
     * @param nowEpochMs    current UTC epoch milliseconds
     * @param expiresAtMs   UTC epoch milliseconds when the key expires
     * @return true if newly inserted (not a duplicate), false if an active unexpired entry already existed
     */
    boolean putIfAbsent(byte[] fingerprint16, long nowEpochMs, long expiresAtMs);

    /**
     * Fast direct write used when L0 Bloom Filter already proved the key does not exist locally.
     */
    void putDirect(byte[] fingerprint16, long expiresAtMs);

    /**
     * Deletes a key on downstream backpressure rollback (e.g., 503 queue full).
     */
    void delete(byte[] fingerprint16);

    /**
     * Purges expired entries older than nowEpochMs (no-op for stores with native TTL like Redis).
     */
    long purgeExpired(long nowEpochMs);

    /**
     * Scans all currently unexpired keys to warm up the L0 Rotating Bloom Filter on node startup.
     *
     * @param nowEpochMs current UTC epoch milliseconds
     * @param consumer   callback receiving (16-byte fingerprint, createdAtEpochMs)
     * @return number of unexpired keys rehydrated
     */
    default long forEachUnexpired(long nowEpochMs, long ttlMillis, BiConsumer<byte[], Long> consumer) {
        return 0L;
    }

    long estimatedKeyCount();

    boolean isHealthy();
}
