package com.webhook.ingestion.idempotency;

import com.webhook.ingestion.config.WebhookProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.CompressionType;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Single-node embedded off-heap LSM-tree L2 Idempotency Store powered by RocksDB JNI
 * (Rust equivalent: rocksdb / fjall / redb).
 *
 * Key Layout  : 16-byte SHA-256 fingerprint
 * Value Layout: 8-byte big-endian UTC expiry epoch millis
 *
 * Runs completely off the JVM heap (zero GC pressure at 250M+ keys/day) and survives process restarts.
 */
@Component
@ConditionalOnProperty(name = "webhook.idempotency.store-type", havingValue = "rocksdb", matchIfMissing = true)
public class RocksDbIdempotencyStore implements IdempotencyStore {

    private static final Logger log = LoggerFactory.getLogger(RocksDbIdempotencyStore.class);
    private static final int PURGE_BATCH_SIZE = 10_000;

    static {
        RocksDB.loadLibrary();
    }

    private final WebhookProperties properties;
    private final AtomicBoolean open = new AtomicBoolean(false);
    private final AtomicLong trackedKeyCount = new AtomicLong(0);

    private Options options;
    private WriteOptions writeOptions;
    private LRUCache blockCache;
    private BloomFilter sstBloomFilter;
    private RocksDB db;
    private Path dbPath;

    public RocksDbIdempotencyStore(WebhookProperties properties) {
        this.properties = properties;
    }

    @PostConstruct
    public void init() throws IOException, RocksDBException {
        WebhookProperties.RocksDb cfg = properties.getIdempotency().getRocksdb();
        this.dbPath = Paths.get(cfg.getDir()).toAbsolutePath().normalize();
        Files.createDirectories(dbPath);

        this.blockCache = new LRUCache((long) cfg.getBlockCacheSizeMb() * 1024L * 1024L);
        this.sstBloomFilter = new BloomFilter(10, false);

        BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                .setBlockCache(blockCache)
                .setFilterPolicy(sstBloomFilter)
                .setCacheIndexAndFilterBlocks(true);

        this.options = new Options()
                .setCreateIfMissing(true)
                .setWriteBufferSize((long) cfg.getWriteBufferSizeMb() * 1024L * 1024L)
                .setMaxWriteBufferNumber(cfg.getMaxWriteBufferNumber())
                .setTableFormatConfig(tableConfig)
                .setCompressionType(CompressionType.NO_COMPRESSION) // 24-byte kv pairs are random hashes
                .setMaxBackgroundJobs(4);

        // Async WAL for RocksDB idempotency writes (rebuilt/protected by ingestion WAL if needed)
        this.writeOptions = new WriteOptions().setSync(false);

        this.db = RocksDB.open(options, dbPath.toString());
        this.open.set(true);
        log.info("Opened RocksDB off-heap L2 Idempotency Store at {}", dbPath);
    }

    @Override
    public String storeName() {
        return "rocksdb";
    }

    @Override
    public boolean isDistributed() {
        return false;
    }

    @Override
    public boolean putIfAbsent(byte[] fingerprint16, long nowEpochMs, long expiresAtMs) {
        ensureOpen();
        try {
            byte[] existing = db.get(fingerprint16);
            if (existing != null && existing.length == Long.BYTES) {
                long existingExpiry = bytesToLong(existing);
                if (existingExpiry > nowEpochMs) {
                    return false; // Active duplicate
                }
            }
            db.put(writeOptions, fingerprint16, longToBytes(expiresAtMs));
            if (existing == null) {
                trackedKeyCount.incrementAndGet();
            }
            return true;
        } catch (RocksDBException ex) {
            throw new IllegalStateException("RocksDB putIfAbsent failed", ex);
        }
    }

    @Override
    public void putDirect(byte[] fingerprint16, long expiresAtMs) {
        ensureOpen();
        try {
            db.put(writeOptions, fingerprint16, longToBytes(expiresAtMs));
            trackedKeyCount.incrementAndGet();
        } catch (RocksDBException ex) {
            throw new IllegalStateException("RocksDB putDirect failed", ex);
        }
    }

    @Override
    public void delete(byte[] fingerprint16) {
        if (!open.get()) {
            return;
        }
        try {
            db.delete(writeOptions, fingerprint16);
            trackedKeyCount.updateAndGet(c -> Math.max(0L, c - 1));
        } catch (RocksDBException ex) {
            log.warn("Failed to delete key from RocksDB during rollback: {}", ex.getMessage());
        }
    }

    @Override
    public long purgeExpired(long nowEpochMs) {
        if (!open.get()) {
            return 0L;
        }
        long totalDeleted = 0L;
        try (RocksIterator iterator = db.newIterator();
             WriteBatch batch = new WriteBatch()) {
            int pendingInBatch = 0;
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                byte[] val = iterator.value();
                if (val != null && val.length == Long.BYTES && bytesToLong(val) <= nowEpochMs) {
                    batch.delete(iterator.key());
                    pendingInBatch++;
                    totalDeleted++;
                    if (pendingInBatch >= PURGE_BATCH_SIZE) {
                        db.write(writeOptions, batch);
                        batch.clear();
                        pendingInBatch = 0;
                    }
                }
            }
            if (pendingInBatch > 0) {
                db.write(writeOptions, batch);
            }
        } catch (RocksDBException ex) {
            log.error("Error purging expired idempotency keys from RocksDB", ex);
        }

        if (totalDeleted > 0) {
            final long deleted = totalDeleted;
            trackedKeyCount.updateAndGet(c -> Math.max(0L, c - deleted));
            log.info("Purged {} expired idempotency keys from RocksDB", totalDeleted);
        }
        return totalDeleted;
    }

    @Override
    public long forEachUnexpired(long nowEpochMs, long ttlMillis, BiConsumer<byte[], Long> consumer) {
        if (!open.get()) {
            return 0L;
        }
        long count = 0L;
        try (RocksIterator iterator = db.newIterator()) {
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                byte[] key = iterator.key();
                byte[] val = iterator.value();
                if (key != null && key.length == 16 && val != null && val.length == Long.BYTES) {
                    long expiresAt = bytesToLong(val);
                    if (expiresAt > nowEpochMs) {
                        long createdAt = Math.max(0L, expiresAt - ttlMillis);
                        consumer.accept(key, createdAt);
                        count++;
                    }
                }
            }
        }
        trackedKeyCount.set(count);
        return count;
    }

    @Override
    public long estimatedKeyCount() {
        if (!open.get()) {
            return 0L;
        }
        return trackedKeyCount.get();
    }

    @Override
    public boolean isHealthy() {
        return open.get() && db != null;
    }

    /**
     * Deletes all keys (used by integration tests to cleanly isolate test runs).
     */
    public void clearAllForTesting() {
        if (!open.get()) {
            return;
        }
        try (RocksIterator iterator = db.newIterator();
             WriteBatch batch = new WriteBatch()) {
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                batch.delete(iterator.key());
            }
            db.write(writeOptions, batch);
            trackedKeyCount.set(0L);
        } catch (RocksDBException ex) {
            throw new IllegalStateException("Failed to clear RocksDB", ex);
        }
    }

    @PreDestroy
    public void close() {
        if (open.compareAndSet(true, false)) {
            if (db != null) {
                db.close();
            }
            if (writeOptions != null) {
                writeOptions.close();
            }
            if (options != null) {
                options.close();
            }
            if (sstBloomFilter != null) {
                sstBloomFilter.close();
            }
            if (blockCache != null) {
                blockCache.close();
            }
            log.info("Closed RocksDB L2 Idempotency Store cleanly");
        }
    }

    private void ensureOpen() {
        if (!open.get() || db == null) {
            throw new IllegalStateException("RocksDB idempotency store is not open");
        }
    }

    private static byte[] longToBytes(long value) {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    private static long bytesToLong(byte[] bytes) {
        return ByteBuffer.wrap(bytes).getLong();
    }
}
