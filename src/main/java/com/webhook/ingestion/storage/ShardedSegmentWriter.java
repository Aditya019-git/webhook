package com.webhook.ingestion.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.ZstdOutputStream;
import com.webhook.ingestion.config.WebhookProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Parallel Sharded Compressed Segment Storage Writer
 * (Rust equivalent: rayon / dedicated OS threads + zstd or flate2 zlib-ng + std::fs::rename).
 *
 * Architecture:
 *  - Shards events across N parallel writer threads (default 4) so multi-core compression scales linearly
 *    far past 60 MB/s peak ingress.
 *  - Supports Zstandard (.ndjson.zst via zstd-jni, ~400 MB/s/core) and GZIP (.ndjson.gz via Deflater.BEST_SPEED).
 *  - Writes sequentially into ./data/webhooks/yyyy/MM/dd/HH/segment-<ts>-<nodeId>-s<shard>-<seq>.ndjson.<ext>.tmp.
 *  - Rotates atomically (Files.move ATOMIC_MOVE) at 64 MB or 60 seconds, emits a companion .meta.json micro-index
 *    with SHA-256 checksum and min/max timestamps, and notifies S3 Object Storage Tiering asynchronously.
 *  - On startup, safely salvages any orphaned .tmp files line-by-line up to the last valid record.
 */
@Component
public class ShardedSegmentWriter {

    private static final Logger log = LoggerFactory.getLogger(ShardedSegmentWriter.class);
    private static final DateTimeFormatter HOURLY_PARTITION_FMT =
            DateTimeFormatter.ofPattern("yyyy/MM/dd/HH").withZone(ZoneOffset.UTC);
    private static final HexFormat HEX = HexFormat.of();
    private static final byte NEWLINE = '\n';

    private final WebhookProperties properties;
    private final Clock clock;
    private final ObjectMapper objectMapper;
    private final SegmentTieringListener tieringListener;

    private final int shardCount;
    private final List<ShardWorker> shards;
    private final ExecutorService shardExecutor;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong globalSequence = new AtomicLong(0);

    private final Counter eventsWrittenCounter;
    private final Counter uncompressedBytesCounter;
    private final Counter compressedBytesCounter;
    private final Counter batchesFlushedCounter;
    private final Counter segmentsRotatedCounter;

    public ShardedSegmentWriter(
            WebhookProperties properties,
            Clock clock,
            ObjectMapper objectMapper,
            ObjectProvider<SegmentTieringListener> tieringListenerProvider,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.clock = clock;
        this.objectMapper = objectMapper;
        this.tieringListener = tieringListenerProvider.getIfAvailable();

        this.shardCount = Math.max(1, properties.getStorage().getWriterShards());
        this.shards = new ArrayList<>(shardCount);
        int shardQueueCap = Math.max(100, properties.getStorage().getShardQueueCapacity());
        for (int i = 0; i < shardCount; i++) {
            shards.add(new ShardWorker(i, shardQueueCap));
        }

        AtomicLong threadId = new AtomicLong(0);
        this.shardExecutor = Executors.newFixedThreadPool(shardCount, r -> {
            Thread t = new Thread(r, "webhook-segment-shard-" + threadId.getAndIncrement());
            t.setDaemon(false);
            return t;
        });

        this.eventsWrittenCounter = Counter.builder("webhook.storage.events.written")
                .description("Total webhook events written to compressed disk segments")
                .register(meterRegistry);
        this.uncompressedBytesCounter = Counter.builder("webhook.storage.bytes.uncompressed")
                .description("Total uncompressed NDJSON bytes written before compression")
                .register(meterRegistry);
        this.compressedBytesCounter = Counter.builder("webhook.storage.bytes.compressed")
                .description("Total compressed segment bytes finalized on disk")
                .register(meterRegistry);
        this.batchesFlushedCounter = Counter.builder("webhook.storage.batches.flushed")
                .description("Total batches drained and flushed across all writer shards")
                .register(meterRegistry);
        this.segmentsRotatedCounter = Counter.builder("webhook.storage.segments.rotated")
                .description("Total segments rotated and paired with .meta.json micro-indexes")
                .register(meterRegistry);

        Gauge.builder("webhook.storage.shard_queue.total_size", this, ShardedSegmentWriter::getTotalPendingEvents)
                .description("Total events buffered across all segment writer shard queues")
                .register(meterRegistry);
    }

    @PostConstruct
    public void start() {
        try {
            Path baseDir = getBaseDirPath();
            Files.createDirectories(baseDir);
            salvageOrphanedTmpFiles(baseDir);
        } catch (IOException ex) {
            log.warn("Failed to initialize/salvage storage base directory: {}", ex.getMessage());
        }

        running.set(true);
        for (ShardWorker shard : shards) {
            shardExecutor.submit(shard::runLoop);
        }
        log.info("Started ShardedSegmentWriter with shards={}, codec={}, maxSegmentBytes={}, maxSegmentAgeSec={}s, baseDir={}",
                shardCount,
                properties.getStorage().getCompression(),
                properties.getStorage().getMaxSegmentSizeBytes(),
                properties.getStorage().getMaxSegmentAgeSeconds(),
                getBaseDirPath());
    }

    public boolean submitEvent(WebhookEvent event) {
        if (!running.get()) {
            return false;
        }
        int shardIdx = Math.floorMod(event.idempotencyKey().hashCode(), shardCount);
        return shards.get(shardIdx).offer(event);
    }

    public void submitBatchBlocking(List<WebhookEvent> events) {
        for (WebhookEvent event : events) {
            int shardIdx = Math.floorMod(event.idempotencyKey().hashCode(), shardCount);
            shards.get(shardIdx).putBlocking(event);
        }
    }

    public void drainAndFlushAllNow() throws IOException {
        for (ShardWorker shard : shards) {
            shard.drainAndFlushNow();
        }
    }

    public void drainAndRotateAllNow() throws IOException {
        for (ShardWorker shard : shards) {
            shard.drainAndRotateNow();
        }
    }

    @PreDestroy
    public void shutdownGracefully() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Initiating graceful shutdown of ShardedSegmentWriter ({} pending across {} shards)...",
                getTotalPendingEvents(), shardCount);

        for (ShardWorker shard : shards) {
            shard.unpark();
        }

        shardExecutor.shutdown();
        try {
            if (!shardExecutor.awaitTermination(15, TimeUnit.SECONDS)) {
                shardExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            shardExecutor.shutdownNow();
        }

        for (ShardWorker shard : shards) {
            try {
                shard.drainAndRotateNow();
            } catch (IOException ex) {
                log.error("Failed to drain/rotate shard {} during graceful shutdown", shard.shardId, ex);
            }
        }
        log.info("Graceful shutdown of ShardedSegmentWriter complete. All segments finalized.");
    }

    public Path getBaseDirPath() {
        return Paths.get(properties.getStorage().getBaseDir()).toAbsolutePath().normalize();
    }

    public int getTotalPendingEvents() {
        int sum = 0;
        for (ShardWorker shard : shards) {
            sum += shard.queue.size();
        }
        return sum;
    }

    public boolean isRunning() {
        return running.get();
    }

    public int getShardCount() {
        return shardCount;
    }

    public String getSegmentFileExtension() {
        return properties.getStorage().getCompression() == WebhookProperties.Storage.CompressionCodec.ZSTD
                ? ".ndjson.zst"
                : ".ndjson.gz";
    }

    /**
     * Crash-safe startup recovery for orphaned .ndjson.zst.tmp or .ndjson.gz.tmp files left behind by SIGKILL.
     * Streams intact newline-terminated JSON records up to the last valid line and writes a clean finalized segment
     * with a valid compression footer and .meta.json manifest instead of blindly renaming a truncated file.
     */
    private void salvageOrphanedTmpFiles(Path baseDir) throws IOException {
        if (!Files.exists(baseDir)) {
            return;
        }
        try (var stream = Files.walk(baseDir)) {
            List<Path> tmpFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString();
                        return n.endsWith(".ndjson.zst.tmp") || n.endsWith(".ndjson.gz.tmp");
                    })
                    .toList();

            for (Path tmpFile : tmpFiles) {
                salvageSingleTmpFile(tmpFile);
            }
        }
    }

    private void salvageSingleTmpFile(Path tmpFile) throws IOException {
        String tmpName = tmpFile.getFileName().toString();
        boolean isZstd = tmpName.endsWith(".ndjson.zst.tmp");
        String finalName = tmpName.substring(0, tmpName.length() - 4);
        Path recoveredTmp = tmpFile.resolveSibling(finalName + ".recovering");
        Path finalPath = tmpFile.resolveSibling(finalName);

        long recoveredLines = 0L;
        long uncompressedBytes = 0L;

        try (InputStream rawIn = Files.newInputStream(tmpFile);
             InputStream decompressedIn = isZstd ? openZstdInput(rawIn) : new GZIPInputStream(rawIn);
             FileOutputStream fos = new FileOutputStream(recoveredTmp.toFile());
             CountingOutputStream countingOut = new CountingOutputStream(fos);
             BufferedOutputStream bos = new BufferedOutputStream(countingOut, 65_536);
             OutputStream compOut = isZstd ? openZstdOutput(bos) : openGzipOutput(bos)) {

            // Read directly from decompressed stream into a line buffer so a torn tail within the first 8KB
            // does not discard already-decompressed complete JSON lines (unlike BufferedReader's greedy 8KB fill).
            java.io.ByteArrayOutputStream lineBuf = new java.io.ByteArrayOutputStream(4096);
            while (true) {
                int b;
                try {
                    b = decompressedIn.read();
                } catch (IOException tornTailEx) {
                    log.warn("Stopped reading orphaned segment {} at torn tail after {} valid records: {}",
                            tmpName, recoveredLines, tornTailEx.getMessage());
                    break;
                }
                if (b == -1) {
                    if (lineBuf.size() > 0) {
                        byte[] lineBytes = lineBuf.toByteArray();
                        compOut.write(lineBytes);
                        compOut.write(NEWLINE);
                        uncompressedBytes += lineBytes.length + 1;
                        recoveredLines++;
                    }
                    break;
                }
                if (b == '\n') {
                    if (lineBuf.size() > 0) {
                        byte[] lineBytes = lineBuf.toByteArray();
                        compOut.write(lineBytes);
                        compOut.write(NEWLINE);
                        uncompressedBytes += lineBytes.length + 1;
                        recoveredLines++;
                        lineBuf.reset();
                    }
                } else if (b != '\r') {
                    lineBuf.write(b);
                }
            }
            compOut.flush();
        } catch (IOException ex) {
            log.warn("Could not open orphaned segment {} for decompression ({}); discarding empty/corrupt file",
                    tmpName, ex.getMessage());
        }

        if (recoveredLines > 0 && Files.exists(recoveredTmp)) {
            atomicRename(recoveredTmp, finalPath);
            long compressedSize = Files.size(finalPath);
            String sha256 = computeSha256Hex(finalPath);
            String partition = relativizePartition(finalPath.getParent());
            Instant now = Instant.now(clock);

            SegmentManifest manifest = new SegmentManifest(
                    finalName,
                    partition,
                    properties.getNodeId(),
                    -1,
                    isZstd ? "ZSTD" : "GZIP",
                    recoveredLines,
                    uncompressedBytes,
                    compressedSize,
                    compressedSize > 0 ? round2((double) uncompressedBytes / compressedSize) : 1.0,
                    now,
                    now,
                    sha256,
                    now
            );
            Path metaPath = writeManifestAtomically(finalPath, manifest);
            if (tieringListener != null) {
                tieringListener.onSegmentFinalized(finalPath, metaPath, partition);
            }
            log.info("Salvaged {} intact records from orphaned {} -> {}", recoveredLines, tmpName, finalName);
        } else {
            Files.deleteIfExists(recoveredTmp);
        }
        Files.deleteIfExists(tmpFile);
    }

    private OutputStream openZstdOutput(OutputStream out) throws IOException {
        ZstdOutputStream zos = new ZstdOutputStream(out, properties.getStorage().getZstdLevel());
        zos.setChecksum(true);
        // Close Zstd frame on each batch flush so every flushed batch is independently recoverable after SIGKILL
        zos.setCloseFrameOnFlush(true);
        return zos;
    }

    private OutputStream openGzipOutput(OutputStream out) throws IOException {
        int bufSize = Math.max(4096, properties.getStorage().getIoBufferSizeBytes());
        return new GZIPOutputStream(out, bufSize, true) {{
            def.setLevel(Deflater.BEST_SPEED);
        }};
    }

    private InputStream openZstdInput(InputStream in) throws IOException {
        ZstdInputStream zis = new ZstdInputStream(in);
        zis.setContinuous(true);
        return zis;
    }

    private Path writeManifestAtomically(Path segmentFile, SegmentManifest manifest) throws IOException {
        String segName = segmentFile.getFileName().toString();
        String baseName = segName.replace(".ndjson.zst", "").replace(".ndjson.gz", "");
        Path metaTmp = segmentFile.resolveSibling(baseName + ".meta.json.tmp");
        Path metaFinal = segmentFile.resolveSibling(baseName + ".meta.json");

        byte[] jsonBytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
        Files.write(metaTmp, jsonBytes);
        atomicRename(metaTmp, metaFinal);
        return metaFinal;
    }

    private void atomicRename(Path sourceTmp, Path targetFinal) throws IOException {
        if (!Files.exists(sourceTmp)) {
            return;
        }
        try {
            Files.move(sourceTmp, targetFinal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(sourceTmp, targetFinal, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private String relativizePartition(Path partitionDir) {
        try {
            return getBaseDirPath().relativize(partitionDir).toString().replace('\\', '/');
        } catch (Exception ex) {
            return HOURLY_PARTITION_FMT.format(Instant.now(clock));
        }
    }

    private static String computeSha256Hex(Path file) throws IOException {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(file);
                 DigestInputStream dis = new DigestInputStream(in, md)) {
                byte[] buf = new byte[65_536];
                while (dis.read(buf) != -1) {
                    // stream digest
                }
            }
            return HEX.formatHex(md.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    /**
     * Independent single-threaded shard worker owning its active .tmp file and compression stream.
     */
    private final class ShardWorker {
        final int shardId;
        final ArrayBlockingQueue<WebhookEvent> queue;
        final ReentrantLock lock = new ReentrantLock();
        final AtomicBoolean parked = new AtomicBoolean(false);
        volatile Thread workerThread;

        private Path activeTmpPath;
        private String activePartitionKey;
        private Instant activeSegmentOpenedAt;
        private Instant minIngestedAt;
        private Instant maxIngestedAt;
        private CountingOutputStream activeCountingStream;
        private OutputStream activeCompressedStream;
        private WebhookProperties.Storage.CompressionCodec activeCodec;
        private long activeEventCount;
        private long activeUncompressedBytes;

        ShardWorker(int shardId, int queueCapacity) {
            this.shardId = shardId;
            this.queue = new ArrayBlockingQueue<>(queueCapacity);
        }

        boolean offer(WebhookEvent event) {
            boolean offered = queue.offer(event);
            if (offered && parked.compareAndSet(true, false)) {
                LockSupport.unpark(workerThread);
            }
            return offered;
        }

        void putBlocking(WebhookEvent event) {
            try {
                queue.put(event);
                if (parked.compareAndSet(true, false)) {
                    LockSupport.unpark(workerThread);
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while submitting batch to segment shard " + shardId, ie);
            }
        }

        void unpark() {
            LockSupport.unpark(workerThread);
        }

        void runLoop() {
            this.workerThread = Thread.currentThread();
            int batchSize = Math.max(1, properties.getStorage().getBatchSize());
            long flushIntervalMs = Math.max(1L, properties.getStorage().getFlushIntervalMs());
            long parkNanos = TimeUnit.MILLISECONDS.toNanos(flushIntervalMs);
            List<WebhookEvent> batch = new ArrayList<>(batchSize);

            while (running.get() || !queue.isEmpty()) {
                try {
                    boolean wrote = false;
                    lock.lock();
                    try {
                        batch.clear();
                        queue.drainTo(batch, batchSize);
                        if (!batch.isEmpty()) {
                            writeBatchLocked(batch);
                            wrote = true;
                        }
                        rotateIfThresholdsExceededLocked();
                    } finally {
                        lock.unlock();
                    }

                    if (!wrote && running.get() && queue.isEmpty()) {
                        parked.set(true);
                        if (queue.isEmpty() && running.get()) {
                            LockSupport.parkNanos(parkNanos);
                        }
                        parked.set(false);
                    }
                } catch (Exception ex) {
                    log.error("Error in segment writer shard {}", shardId, ex);
                }
            }
        }

        void drainAndFlushNow() throws IOException {
            lock.lock();
            try {
                int batchSize = Math.max(1, properties.getStorage().getBatchSize());
                List<WebhookEvent> batch = new ArrayList<>(batchSize);
                while (!queue.isEmpty()) {
                    batch.clear();
                    queue.drainTo(batch, batchSize);
                    if (!batch.isEmpty()) {
                        writeBatchLocked(batch);
                        rotateIfThresholdsExceededLocked();
                    }
                }
                rotateIfThresholdsExceededLocked();
            } finally {
                lock.unlock();
            }
        }

        void drainAndRotateNow() throws IOException {
            lock.lock();
            try {
                int batchSize = Math.max(1, properties.getStorage().getBatchSize());
                List<WebhookEvent> batch = new ArrayList<>(batchSize);
                while (!queue.isEmpty()) {
                    batch.clear();
                    queue.drainTo(batch, batchSize);
                    if (!batch.isEmpty()) {
                        writeBatchLocked(batch);
                    }
                }
                closeAndRotateActiveSegmentLocked();
            } finally {
                lock.unlock();
            }
        }

        private void writeBatchLocked(List<WebhookEvent> batch) throws IOException {
            if (batch.isEmpty()) {
                return;
            }
            Instant now = Instant.now(clock);
            String targetPartition = HOURLY_PARTITION_FMT.format(now);

            if (activeCompressedStream != null) {
                if (!targetPartition.equals(activePartitionKey) || isSegmentExpiredOrOversized(now)) {
                    closeAndRotateActiveSegmentLocked();
                }
            }

            if (activeCompressedStream == null) {
                openNewSegmentLocked(now, targetPartition);
            }

            long batchUncompressed = 0L;
            for (WebhookEvent event : batch) {
                byte[] payload = event.payloadBytes();
                activeCompressedStream.write(payload);
                activeCompressedStream.write(NEWLINE);
                batchUncompressed += payload.length + 1;
                activeEventCount++;
                activeUncompressedBytes += payload.length + 1;

                Instant ts = event.receivedAt();
                if (minIngestedAt == null || ts.isBefore(minIngestedAt)) {
                    minIngestedAt = ts;
                }
                if (maxIngestedAt == null || ts.isAfter(maxIngestedAt)) {
                    maxIngestedAt = ts;
                }
            }

            activeCompressedStream.flush();
            eventsWrittenCounter.increment(batch.size());
            uncompressedBytesCounter.increment(batchUncompressed);
            batchesFlushedCounter.increment();
        }

        private void rotateIfThresholdsExceededLocked() throws IOException {
            if (activeCompressedStream != null && isSegmentExpiredOrOversized(Instant.now(clock))) {
                closeAndRotateActiveSegmentLocked();
            }
        }

        private boolean isSegmentExpiredOrOversized(Instant now) {
            if (activeCompressedStream == null || activeCountingStream == null || activeSegmentOpenedAt == null) {
                return false;
            }
            long maxBytes = properties.getStorage().getMaxSegmentSizeBytes();
            long maxAgeMs = TimeUnit.SECONDS.toMillis(properties.getStorage().getMaxSegmentAgeSeconds());
            return activeCountingStream.getBytesWritten() >= maxBytes
                    || (now.toEpochMilli() - activeSegmentOpenedAt.toEpochMilli()) >= maxAgeMs;
        }

        private void openNewSegmentLocked(Instant now, String partitionKey) throws IOException {
            Path partitionDir = getBaseDirPath().resolve(partitionKey.replace('/', java.io.File.separatorChar));
            Files.createDirectories(partitionDir);

            WebhookProperties.Storage.CompressionCodec codec = properties.getStorage().getCompression();
            String ext = codec == WebhookProperties.Storage.CompressionCodec.ZSTD ? ".ndjson.zst.tmp" : ".ndjson.gz.tmp";
            long seq = globalSequence.incrementAndGet();
            String tmpName = String.format("segment-%d-%s-s%d-%06d%s",
                    now.toEpochMilli(), properties.getNodeId(), shardId, seq, ext);

            this.activeTmpPath = partitionDir.resolve(tmpName);
            this.activePartitionKey = partitionKey;
            this.activeSegmentOpenedAt = now;
            this.activeCodec = codec;
            this.activeEventCount = 0L;
            this.activeUncompressedBytes = 0L;
            this.minIngestedAt = null;
            this.maxIngestedAt = null;

            int bufSize = Math.max(4096, properties.getStorage().getIoBufferSizeBytes());
            FileOutputStream fos = new FileOutputStream(activeTmpPath.toFile(), false);
            this.activeCountingStream = new CountingOutputStream(fos);
            BufferedOutputStream bos = new BufferedOutputStream(activeCountingStream, bufSize);
            this.activeCompressedStream = codec == WebhookProperties.Storage.CompressionCodec.ZSTD
                    ? openZstdOutput(bos)
                    : openGzipOutput(bos);
        }

        private void closeAndRotateActiveSegmentLocked() throws IOException {
            if (activeCompressedStream == null || activeTmpPath == null) {
                return;
            }

            Path tmpPathToRotate = this.activeTmpPath;
            String partition = this.activePartitionKey;
            WebhookProperties.Storage.CompressionCodec codec = this.activeCodec;
            long eventCount = this.activeEventCount;
            long uncompressedBytes = this.activeUncompressedBytes;
            Instant minTs = this.minIngestedAt != null ? this.minIngestedAt : Instant.now(clock);
            Instant maxTs = this.maxIngestedAt != null ? this.maxIngestedAt : minTs;
            long finalCompressedBytes;

            try {
                if (activeCompressedStream instanceof GZIPOutputStream gzos) {
                    gzos.finish();
                }
                activeCompressedStream.flush();
                activeCompressedStream.close();
                finalCompressedBytes = Files.exists(tmpPathToRotate) ? Files.size(tmpPathToRotate) : activeCountingStream.getBytesWritten();
            } finally {
                this.activeCompressedStream = null;
                this.activeCountingStream = null;
                this.activeTmpPath = null;
                this.activePartitionKey = null;
                this.activeSegmentOpenedAt = null;
                this.activeCodec = null;
                this.activeEventCount = 0L;
                this.activeUncompressedBytes = 0L;
                this.minIngestedAt = null;
                this.maxIngestedAt = null;
            }

            String tmpName = tmpPathToRotate.getFileName().toString();
            String finalName = tmpName.substring(0, tmpName.length() - 4);
            Path finalPath = tmpPathToRotate.resolveSibling(finalName);

            atomicRename(tmpPathToRotate, finalPath);

            String sha256 = computeSha256Hex(finalPath);
            double ratio = finalCompressedBytes > 0 ? round2((double) uncompressedBytes / finalCompressedBytes) : 1.0;

            SegmentManifest manifest = new SegmentManifest(
                    finalName,
                    partition,
                    properties.getNodeId(),
                    shardId,
                    codec.name(),
                    eventCount,
                    uncompressedBytes,
                    finalCompressedBytes,
                    ratio,
                    minTs,
                    maxTs,
                    sha256,
                    Instant.now(clock)
            );
            Path metaPath = writeManifestAtomically(finalPath, manifest);

            compressedBytesCounter.increment(finalCompressedBytes);
            segmentsRotatedCounter.increment();

            if (tieringListener != null) {
                tieringListener.onSegmentFinalized(finalPath, metaPath, partition);
            }
        }
    }
}
