package com.webhook.ingestion.storage;

import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.QueueCapacityExceededException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * True On-Disk Write-Ahead Log (WAL) with Group Commit (`RPO = 0`)
 * (Rust equivalent: tokio::sync::mpsc + std::fs::File::write_vectored + sync_data + tokio::sync::oneshot).
 *
 * Binary Record Framing:
 *   [4B Magic 0x57414C31][4B keyLen][4B payloadLen][8B receivedAtEpochMs][4B CRC32][keyBytes][payloadBytes]
 *
 * Durability Modes:
 *  - SYNC_GROUP_COMMIT (default): Virtual threads await a CompletableFuture barrier completed ONLY AFTER
 *    the WAL thread writes the entire 5ms/500-event batch sequentially and executes FileChannel.force(false) (fdatasync).
 *  - ASYNC_BUFFERED: Returns immediately once enqueued into the bounded ArrayBlockingQueue.
 *
 * Crash Recovery:
 *  On startup, replays all CRC32-verified records from any uncheckpointed WAL files into ShardedSegmentWriter,
 *  cleanly stopping at any half-written torn tail bytes left by a sudden SIGKILL / power loss.
 */
@Component
public class GroupCommitDiskWal {

    private static final Logger log = LoggerFactory.getLogger(GroupCommitDiskWal.class);
    static final int RECORD_MAGIC = 0x57414C31; // "WAL1"
    static final int RECORD_HEADER_BYTES = 24;  // 4 magic + 4 keyLen + 4 payloadLen + 8 ts + 4 crc32

    private static final class WalEntry {
        final WebhookEvent event;
        final CompletableFuture<Void> durabilityBarrier;

        WalEntry(WebhookEvent event, boolean sync) {
            this.event = event;
            this.durabilityBarrier = sync ? new CompletableFuture<>() : null;
        }
    }

    private final WebhookProperties properties;
    private final ShardedSegmentWriter segmentWriter;
    private final Clock clock;

    private final ArrayBlockingQueue<WalEntry> queue;
    private final ExecutorService walExecutor;
    private final ReentrantLock walLock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean accepting = new AtomicBoolean(false);
    private final AtomicBoolean parked = new AtomicBoolean(false);
    private final AtomicLong walSequence = new AtomicLong(0);
    private volatile Thread walThread;

    private Path activeWalPath;
    private FileChannel activeWalChannel;
    private long activeWalBytes;

    private final Counter walRecordsCounter;
    private final Counter walGroupCommitsCounter;
    private final Counter walRecoveredRecordsCounter;
    private final Timer walFsyncTimer;

    public GroupCommitDiskWal(
            WebhookProperties properties,
            ShardedSegmentWriter segmentWriter,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.segmentWriter = segmentWriter;
        this.clock = clock;

        int cap = Math.max(1, properties.getWal().getQueueCapacity());
        this.queue = new ArrayBlockingQueue<>(cap);
        this.walExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "webhook-group-commit-wal");
            t.setDaemon(false);
            return t;
        });

        this.walRecordsCounter = Counter.builder("webhook.wal.records.appended")
                .description("Total webhook records durably appended to the disk WAL")
                .register(meterRegistry);
        this.walGroupCommitsCounter = Counter.builder("webhook.wal.group_commits")
                .description("Total batched group-commit flushes executed on the disk WAL")
                .register(meterRegistry);
        this.walRecoveredRecordsCounter = Counter.builder("webhook.wal.records.recovered")
                .description("Total records recovered from uncheckpointed WAL files on startup")
                .register(meterRegistry);
        this.walFsyncTimer = Timer.builder("webhook.wal.fsync.duration")
                .description("Duration of each batched WAL FileChannel.force(false) group commit")
                .register(meterRegistry);

        Gauge.builder("webhook.queue.size", queue, ArrayBlockingQueue::size)
                .description("Current events waiting in the bounded WAL ingestion queue")
                .register(meterRegistry);
        Gauge.builder("webhook.queue.remaining.capacity", queue, ArrayBlockingQueue::remainingCapacity)
                .description("Remaining capacity in the bounded WAL ingestion queue")
                .register(meterRegistry);
    }

    @PostConstruct
    public void start() {
        try {
            Path walDir = getWalDirPath();
            Files.createDirectories(walDir);
            replayUncheckpointedWalFiles(walDir);
        } catch (IOException ex) {
            log.error("Failed to initialize or replay WAL directory", ex);
        }

        accepting.set(true);
        running.set(true);
        walExecutor.submit(this::walLoop);
        log.info("Started GroupCommitDiskWal (mode={}, queueCapacity={}, groupCommitBatch={}, groupCommitIntervalMs={}ms, walDir={})",
                properties.getWal().getDurabilityMode(),
                properties.getWal().getQueueCapacity(),
                properties.getWal().getGroupCommitBatchSize(),
                properties.getWal().getGroupCommitIntervalMs(),
                getWalDirPath());
    }

    /**
     * Appends a validated, non-duplicate event to the WAL.
     *
     * @return true if accepted (and durably synced in SYNC_GROUP_COMMIT mode), false if bounded queue is full (503).
     */
    public boolean append(WebhookEvent event) {
        if (!accepting.get()) {
            return false;
        }
        boolean sync = properties.getWal().getDurabilityMode() == WebhookProperties.Wal.DurabilityMode.SYNC_GROUP_COMMIT;
        WalEntry entry = new WalEntry(event, sync);

        if (!queue.offer(entry)) {
            return false;
        }
        if (parked.compareAndSet(true, false)) {
            LockSupport.unpark(walThread);
        }

        if (sync) {
            long timeoutMs = properties.getWal().getSyncTimeoutMs();
            try {
                entry.durabilityBarrier.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new QueueCapacityExceededException("Interrupted waiting for WAL group-commit sync",
                        properties.getWal().getRetryAfterSeconds());
            } catch (TimeoutException | ExecutionException ex) {
                throw new QueueCapacityExceededException("WAL group-commit sync failed or timed out: " + ex.getMessage(),
                        properties.getWal().getRetryAfterSeconds());
            }
        }
        return true;
    }

    /**
     * Replays all intact CRC32-verified records from uncheckpointed WAL files into ShardedSegmentWriter.
     * Stops cleanly at any torn/corrupt record at the end of a file.
     */
    public long replayUncheckpointedWalFiles(Path walDir) throws IOException {
        if (!Files.exists(walDir)) {
            return 0L;
        }
        List<Path> walFiles;
        try (Stream<Path> walk = Files.list(walDir)) {
            walFiles = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".wal"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        }

        long totalRecovered = 0L;
        for (Path walFile : walFiles) {
            List<WebhookEvent> recoveredEvents = readIntactWalRecords(walFile);
            if (!recoveredEvents.isEmpty()) {
                segmentWriter.submitBatchBlocking(recoveredEvents);
                totalRecovered += recoveredEvents.size();
            }
            Files.deleteIfExists(walFile);
        }

        if (totalRecovered > 0) {
            segmentWriter.drainAndRotateAllNow();
            walRecoveredRecordsCounter.increment(totalRecovered);
            log.info("WAL Crash Recovery replayed {} intact records from {} WAL files into finalized segments",
                    totalRecovered, walFiles.size());
        }
        return totalRecovered;
    }

    public static List<WebhookEvent> readIntactWalRecords(Path walFile) throws IOException {
        List<WebhookEvent> recovered = new ArrayList<>();
        byte[] allBytes = Files.readAllBytes(walFile);
        ByteBuffer buf = ByteBuffer.wrap(allBytes);

        while (buf.remaining() >= RECORD_HEADER_BYTES) {
            int magic = buf.getInt();
            if (magic != RECORD_MAGIC) {
                break; // Torn/corrupt header
            }
            int keyLen = buf.getInt();
            int payloadLen = buf.getInt();
            long receivedAtMs = buf.getLong();
            int expectedCrc = buf.getInt();

            if (keyLen <= 0 || keyLen > 4096 || payloadLen <= 0 || payloadLen > 64 * 1024 * 1024) {
                break; // Corrupt lengths
            }
            if (buf.remaining() < keyLen + payloadLen) {
                break; // Torn trailing record from SIGKILL
            }

            byte[] keyBytes = new byte[keyLen];
            byte[] payloadBytes = new byte[payloadLen];
            buf.get(keyBytes);
            buf.get(payloadBytes);

            int actualCrc = computeRecordCrc(keyBytes, payloadBytes, receivedAtMs);
            if (actualCrc != expectedCrc) {
                break; // Checksum mismatch at torn tail
            }

            recovered.add(new WebhookEvent(
                    new String(keyBytes, StandardCharsets.UTF_8),
                    payloadBytes,
                    Instant.ofEpochMilli(receivedAtMs)
            ));
        }
        return recovered;
    }

    private void walLoop() {
        this.walThread = Thread.currentThread();
        int maxBatch = Math.max(1, properties.getWal().getGroupCommitBatchSize());
        long intervalMs = Math.max(1L, properties.getWal().getGroupCommitIntervalMs());
        long parkNanos = TimeUnit.MILLISECONDS.toNanos(intervalMs);
        List<WalEntry> batch = new ArrayList<>(maxBatch);

        while (running.get() || !queue.isEmpty()) {
            try {
                batch.clear();
                queue.drainTo(batch, maxBatch);
                if (!batch.isEmpty()) {
                    // Brief micro-coalescing window under light concurrency to batch nearby virtual threads
                    if (batch.size() < maxBatch && intervalMs > 1 && queue.isEmpty()) {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(Math.min(2L, intervalMs)));
                        queue.drainTo(batch, maxBatch - batch.size());
                    }
                    commitBatch(batch);
                } else if (running.get()) {
                    parked.set(true);
                    if (queue.isEmpty() && running.get()) {
                        LockSupport.parkNanos(parkNanos);
                    }
                    parked.set(false);
                }
            } catch (Exception ex) {
                log.error("Error in GroupCommitDiskWal writer loop", ex);
                for (WalEntry entry : batch) {
                    if (entry.durabilityBarrier != null) {
                        entry.durabilityBarrier.completeExceptionally(ex);
                    }
                }
            }
        }
    }

    private void commitBatch(List<WalEntry> batch) throws IOException {
        boolean anySyncRequired = false;
        int totalBufferSize = 0;
        byte[][] encodedKeys = new byte[batch.size()][];

        for (int i = 0; i < batch.size(); i++) {
            WalEntry entry = batch.get(i);
            if (entry.durabilityBarrier != null) {
                anySyncRequired = true;
            }
            byte[] keyBytes = entry.event.idempotencyKey().getBytes(StandardCharsets.UTF_8);
            encodedKeys[i] = keyBytes;
            totalBufferSize += RECORD_HEADER_BYTES + keyBytes.length + entry.event.payloadBytes().length;
        }

        ByteBuffer buffer = ByteBuffer.allocate(totalBufferSize);
        List<WebhookEvent> eventsToForward = new ArrayList<>(batch.size());

        for (int i = 0; i < batch.size(); i++) {
            WebhookEvent ev = batch.get(i).event;
            byte[] keyBytes = encodedKeys[i];
            byte[] payloadBytes = ev.payloadBytes();
            long tsMs = ev.receivedAt().toEpochMilli();
            int crc = computeRecordCrc(keyBytes, payloadBytes, tsMs);

            buffer.putInt(RECORD_MAGIC);
            buffer.putInt(keyBytes.length);
            buffer.putInt(payloadBytes.length);
            buffer.putLong(tsMs);
            buffer.putInt(crc);
            buffer.put(keyBytes);
            buffer.put(payloadBytes);

            eventsToForward.add(ev);
        }
        buffer.flip();

        walLock.lock();
        try {
            ensureWalFileOpenLocked();
            while (buffer.hasRemaining()) {
                activeWalBytes += activeWalChannel.write(buffer);
            }

            if (anySyncRequired) {
                long startNanos = System.nanoTime();
                activeWalChannel.force(false); // fdatasync: guarantees RPO = 0 across the entire batch!
                walFsyncTimer.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            }

            if (activeWalBytes >= properties.getWal().getMaxWalFileSizeBytes()) {
                rotateWalFileLocked(false);
            }
        } finally {
            walLock.unlock();
        }

        // Release all waiting Java 21 Virtual Threads immediately after fdatasync succeeds
        for (WalEntry entry : batch) {
            if (entry.durabilityBarrier != null) {
                entry.durabilityBarrier.complete(null);
            }
        }

        // Fan out durably committed events asynchronously to sharded Zstd/GZIP segment writers
        segmentWriter.submitBatchBlocking(eventsToForward);

        walRecordsCounter.increment(batch.size());
        walGroupCommitsCounter.increment();
    }

    private void ensureWalFileOpenLocked() throws IOException {
        if (activeWalChannel != null && activeWalChannel.isOpen()) {
            return;
        }
        Path walDir = getWalDirPath();
        Files.createDirectories(walDir);
        long seq = walSequence.incrementAndGet();
        String name = String.format("wal-%d-%06d.wal", clock.millis(), seq);
        this.activeWalPath = walDir.resolve(name);
        this.activeWalChannel = FileChannel.open(
                activeWalPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND
        );
        this.activeWalBytes = 0L;
    }

    private void rotateWalFileLocked(boolean deleteClosedWal) throws IOException {
        if (activeWalChannel != null) {
            Path closedPath = activeWalPath;
            try {
                activeWalChannel.force(true);
                activeWalChannel.close();
            } finally {
                activeWalChannel = null;
                activeWalPath = null;
                activeWalBytes = 0L;
            }
            if (deleteClosedWal && closedPath != null) {
                Files.deleteIfExists(closedPath);
            }
        }
    }

    /**
     * Drains WAL queue, flushes & rotates all compressed segments, and checkpoints (cleans) committed WAL files.
     */
    public void checkpointAndRotateSegmentsNow() throws IOException {
        walLock.lock();
        try {
            int maxBatch = Math.max(1, properties.getWal().getGroupCommitBatchSize());
            List<WalEntry> remaining = new ArrayList<>(maxBatch);
            while (!queue.isEmpty()) {
                remaining.clear();
                queue.drainTo(remaining, maxBatch);
                if (!remaining.isEmpty()) {
                    commitBatch(remaining);
                }
            }
            segmentWriter.drainAndRotateAllNow();
            rotateWalFileLocked(true);
            cleanupAllCheckpointedWalFilesLocked();
        } finally {
            walLock.unlock();
        }
    }

    private void cleanupAllCheckpointedWalFilesLocked() throws IOException {
        Path walDir = getWalDirPath();
        if (!Files.exists(walDir)) {
            return;
        }
        try (Stream<Path> files = Files.list(walDir)) {
            List<Path> toDelete = files
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".wal"))
                    .toList();
            for (Path p : toDelete) {
                Files.deleteIfExists(p);
            }
        }
    }

    @PreDestroy
    public void shutdownGracefully() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Initiating graceful shutdown of GroupCommitDiskWal ({} queued entries)...", queue.size());
        accepting.set(false);
        LockSupport.unpark(walThread);

        walExecutor.shutdown();
        try {
            if (!walExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                walExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            walExecutor.shutdownNow();
        }

        try {
            checkpointAndRotateSegmentsNow();
            log.info("Graceful shutdown of GroupCommitDiskWal complete. Zero acknowledged events lost.");
        } catch (IOException ex) {
            log.error("Error checkpointing WAL during graceful shutdown", ex);
        }
    }

    public static int computeRecordCrc(byte[] keyBytes, byte[] payloadBytes, long timestampMs) {
        CRC32 crc32 = new CRC32();
        crc32.update(keyBytes);
        crc32.update(payloadBytes);
        for (int i = 56; i >= 0; i -= 8) {
            crc32.update((int) ((timestampMs >>> i) & 0xFF));
        }
        return (int) crc32.getValue();
    }

    public Path getWalDirPath() {
        return Paths.get(properties.getWal().getDir()).toAbsolutePath().normalize();
    }

    public int getQueueSize() {
        return queue.size();
    }

    public int getRemainingCapacity() {
        return queue.remainingCapacity();
    }

    public int getQueueCapacity() {
        return properties.getWal().getQueueCapacity();
    }

    public boolean isRunning() {
        return running.get() && accepting.get();
    }

    /**
     * Test helper to inspect or pause acceptance cleanly.
     */
    void enableAcceptingForUnitTest() {
        this.accepting.set(true);
    }
}
