package com.webhook.ingestion.idempotency;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

/**
 * Lightweight in-memory fallback L2 store (activated only when webhook.idempotency.store-type=memory).
 */
@Component
@ConditionalOnProperty(name = "webhook.idempotency.store-type", havingValue = "memory")
public class InMemoryIdempotencyStore implements IdempotencyStore {

    private static final HexFormat HEX = HexFormat.of();
    private final ConcurrentHashMap<String, Long> store = new ConcurrentHashMap<>();

    @Override
    public String storeName() {
        return "memory";
    }

    @Override
    public boolean isDistributed() {
        return false;
    }

    @Override
    public boolean putIfAbsent(byte[] fingerprint16, long nowEpochMs, long expiresAtMs) {
        String hex = HEX.formatHex(fingerprint16);
        AtomicBoolean inserted = new AtomicBoolean(false);
        store.compute(hex, (k, existingExpiry) -> {
            if (existingExpiry != null && existingExpiry > nowEpochMs) {
                return existingExpiry;
            }
            inserted.set(true);
            return expiresAtMs;
        });
        return inserted.get();
    }

    @Override
    public void putDirect(byte[] fingerprint16, long expiresAtMs) {
        store.put(HEX.formatHex(fingerprint16), expiresAtMs);
    }

    @Override
    public void delete(byte[] fingerprint16) {
        store.remove(HEX.formatHex(fingerprint16));
    }

    @Override
    public long purgeExpired(long nowEpochMs) {
        long before = store.size();
        store.entrySet().removeIf(e -> e.getValue() <= nowEpochMs);
        return Math.max(0L, before - store.size());
    }

    @Override
    public long forEachUnexpired(long nowEpochMs, long ttlMillis, BiConsumer<byte[], Long> consumer) {
        long count = 0L;
        for (Map.Entry<String, Long> entry : store.entrySet()) {
            if (entry.getValue() > nowEpochMs) {
                consumer.accept(HEX.parseHex(entry.getKey()), Math.max(0L, entry.getValue() - ttlMillis));
                count++;
            }
        }
        return count;
    }

    @Override
    public long estimatedKeyCount() {
        return store.size();
    }

    @Override
    public boolean isHealthy() {
        return true;
    }

    public void clearAll() {
        store.clear();
    }
}
