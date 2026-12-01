package com.webhook.ingestion.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.ZstdOutputStream;
import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.QueueCapacityExceededException;
import com.webhook.ingestion.idempotency.InMemoryIdempotencyStore;
import com.webhook.ingestion.idempotency.KeyFingerprinter;
import com.webhook.ingestion.idempotency.RocksDbIdempotencyStore;
import com.webhook.ingestion.scheduler.SegmentRetentionScheduler;
import com.webhook.ingestion.service.HmacVerificationService;
import com.webhook.ingestion.service.IdempotencyService;
import com.webhook.ingestion.service.WebhookIngestionService;
import com.webhook.ingestion.service.WebhookPayloadParser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StorageWalAndIdempotencyResilienceTest {

    @TempDir
    Path tempDir;

    private static ObjectMapper createObjectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }

    private static ObjectProvider<SegmentTieringListener> emptyListenerProvider() {
        return new ObjectProvider<>() {
            @Override
            public SegmentTieringListener getObject(Object... args) { return null; }
            @Override
            public SegmentTieringListener getIfAvailable() { return null; }
            @Override
            public SegmentTieringListener getIfUnique() { return null; }
            @Override
            public SegmentTieringListener getObject() { return null; }
        };
    }

    @Test
    void rocksDbStoreAndL0BloomFilterShouldSurviveRestartAndPurgeExpiredKeys() throws Exception {
        Path rocksDir = tempDir.resolve("rocksdb-restart-test");
        MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));

        WebhookProperties props = new WebhookProperties();
        props.getIdempotency().getRocksdb().setDir(rocksDir.toString());
        props.getIdempotency().setL2RetentionHours(24L);

        // Session 1: Acquire key in fresh RocksDB + L0 Bloom + L1 Caffeine
        RocksDbIdempotencyStore store1 = new RocksDbIdempotencyStore(props);
        store1.init();
        Cache<String, Instant> cache1 = Caffeine.newBuilder().maximumSize(10_000).build();
        IdempotencyService service1 = new IdempotencyService(cache1, store1, props, clock, new SimpleMeterRegistry());
        service1.warmUpBloomFilterFromL2();

        assertThat(service1.tryAcquire("persist-key-1")).isEqualTo(IdempotencyService.AcquireOutcome.ACQUIRED_NEW);
        assertThat(service1.tryAcquire("persist-key-1")).isEqualTo(IdempotencyService.AcquireOutcome.DUPLICATE_L1);
        store1.close(); // Simulate full JVM shutdown/restart

        // Session 2: Reopen RocksDB with brand-new empty L1 cache & L0 Bloom -> warmUp rehydrates L0 from disk!
        RocksDbIdempotencyStore store2 = new RocksDbIdempotencyStore(props);
        store2.init();
        try {
            Cache<String, Instant> cache2 = Caffeine.newBuilder().maximumSize(10_000).build();
            IdempotencyService service2 = new IdempotencyService(cache2, store2, props, clock, new SimpleMeterRegistry());
            service2.warmUpBloomFilterFromL2();

            // Must still detect duplicate from persistent RocksDB (L2) even after restart!
            assertThat(service2.tryAcquire("persist-key-1")).isEqualTo(IdempotencyService.AcquireOutcome.DUPLICATE_L2);

            // Advance clock past 24h TTL -> purgeExpired removes key and allows fresh acquisition
            clock.advance(Duration.ofHours(25));
            long purged = service2.purgeExpiredKeys();
            assertThat(purged).isEqualTo(1L);

            service2.invalidateL1Cache();
            assertThat(service2.tryAcquire("persist-key-1")).isEqualTo(IdempotencyService.AcquireOutcome.ACQUIRED_NEW);
        } finally {
            store2.close();
        }
    }

    @Test
    void groupCommitWalShouldRecoverIntactRecordsAndStopCleanlyAtTornTailAfterCrash() throws Exception {
        Path walDir = tempDir.resolve("wal-crash-test");
        Path segDir = tempDir.resolve("seg-crash-test");
        Files.createDirectories(walDir);

        Instant now = Instant.parse("2026-12-01T11:00:00Z");
        Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);

        // Manually construct a WAL file containing 2 valid CRC32 records followed by half-written torn tail bytes
        Path orphanWal = walDir.resolve("wal-1000-000001.wal");
        byte[] r1 = encodeWalRecord("wal-evt-1", "{\"event_id\":\"wal-evt-1\",\"ok\":true}", now.toEpochMilli());
        byte[] r2 = encodeWalRecord("wal-evt-2", "{\"event_id\":\"wal-evt-2\",\"ok\":true}", now.toEpochMilli() + 10);
        byte[] tornTail = new byte[]{0x57, 0x41, 0x4C, 0x31, 0x00, 0x00, 0x00, 0x20, 0x11, 0x22}; // Truncated record!

        ByteBuffer combined = ByteBuffer.allocate(r1.length + r2.length + tornTail.length);
        combined.put(r1).put(r2).put(tornTail);
        Files.write(orphanWal, combined.array());

        WebhookProperties props = new WebhookProperties();
        props.getWal().setDir(walDir.toString());
        props.getStorage().setBaseDir(segDir.toString());
        props.getStorage().setWriterShards(2);
        props.getStorage().setCompression(WebhookProperties.Storage.CompressionCodec.ZSTD);

        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        ShardedSegmentWriter segWriter = new ShardedSegmentWriter(props, fixedClock, createObjectMapper(), emptyListenerProvider(), metrics);
        segWriter.start();
        GroupCommitDiskWal wal = new GroupCommitDiskWal(props, segWriter, fixedClock, metrics);

        try {
            wal.start(); // Triggers replayUncheckpointedWalFiles on startup!
            List<String> recoveredLines = readAllDecompressed(segDir);
            assertThat(recoveredLines).containsExactlyInAnyOrder(
                    "{\"event_id\":\"wal-evt-1\",\"ok\":true}",
                    "{\"event_id\":\"wal-evt-2\",\"ok\":true}"
            );
            assertThat(orphanWal).doesNotExist();
        } finally {
            wal.shutdownGracefully();
            segWriter.shutdownGracefully();
        }
    }

    @Test
    void shardedSegmentWriterShouldRotateBySizeAnd60SecondAgeForBothZstdAndGzip() throws Exception {
        // 1. Test ZSTD automatic size-based rotation + .meta.json manifest
        Path zstdDir = tempDir.resolve("zstd-size-rot");
        Instant fixedTime = Instant.parse("2026-12-01T12:00:00Z");
        WebhookProperties zstdProps = new WebhookProperties();
        zstdProps.getStorage().setBaseDir(zstdDir.toString());
        zstdProps.getStorage().setCompression(WebhookProperties.Storage.CompressionCodec.ZSTD);
        zstdProps.getStorage().setWriterShards(2);
        zstdProps.getStorage().setBatchSize(10);
        zstdProps.getStorage().setFlushIntervalMs(15);
        zstdProps.getStorage().setMaxSegmentSizeBytes(512L);
        zstdProps.getStorage().setMaxSegmentAgeSeconds(3600L);

        ShardedSegmentWriter zstdWriter = new ShardedSegmentWriter(
                zstdProps, Clock.fixed(fixedTime, ZoneOffset.UTC), createObjectMapper(), emptyListenerProvider(), new SimpleMeterRegistry()
        );
        zstdWriter.start();
        for (int i = 0; i < 80; i++) {
            String json = "{\"event_id\":\"z-" + i + "\",\"blob\":\"" + "Z".repeat(150) + "-" + i + "\"}";
            assertThat(zstdWriter.submitEvent(new WebhookEvent("z-" + i, json.getBytes(StandardCharsets.UTF_8), fixedTime))).isTrue();
        }
        long waitDeadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < waitDeadline && zstdWriter.getTotalPendingEvents() > 0) {
            Thread.sleep(15);
        }
        zstdWriter.shutdownGracefully();

        List<Path> zstSegments = listBySuffix(zstdDir, ".ndjson.zst");
        List<Path> zstManifests = listBySuffix(zstdDir, ".meta.json");
        assertThat(zstSegments.size()).isGreaterThanOrEqualTo(2);
        assertThat(zstManifests).hasSameSizeAs(zstSegments);
        assertThat(listBySuffix(zstdDir, ".tmp")).isEmpty();
        assertThat(readAllDecompressed(zstdDir)).hasSize(80);

        // 2. Test GZIP automatic 60-second time-based rotation + hourly partition yyyy/MM/dd/HH
        Path gzipDir = tempDir.resolve("gzip-time-rot");
        MutableClock mutableClock = new MutableClock(Instant.parse("2026-12-01T14:00:00Z"));
        WebhookProperties gzipProps = new WebhookProperties();
        gzipProps.getStorage().setBaseDir(gzipDir.toString());
        gzipProps.getStorage().setCompression(WebhookProperties.Storage.CompressionCodec.GZIP);
        gzipProps.getStorage().setWriterShards(1);
        gzipProps.getStorage().setBatchSize(50);
        gzipProps.getStorage().setFlushIntervalMs(20);
        gzipProps.getStorage().setMaxSegmentSizeBytes(64 * 1024 * 1024L);
        gzipProps.getStorage().setMaxSegmentAgeSeconds(60L);

        ShardedSegmentWriter gzipWriter = new ShardedSegmentWriter(
                gzipProps, mutableClock, createObjectMapper(), emptyListenerProvider(), new SimpleMeterRegistry()
        );
        gzipWriter.start();
        try {
            String json = "{\"event_id\":\"gz-time-1\",\"msg\":\"rotate-after-60s\"}";
            assertThat(gzipWriter.submitEvent(new WebhookEvent("gz-time-1", json.getBytes(StandardCharsets.UTF_8), mutableClock.instant()))).isTrue();
            Thread.sleep(80);

            Path expectedPartition = gzipDir.resolve("2026").resolve("12").resolve("01").resolve("14");
            assertThat(listBySuffix(expectedPartition, ".ndjson.gz.tmp")).hasSize(1);
            assertThat(listBySuffix(expectedPartition, ".ndjson.gz")).isEmpty();

            mutableClock.advance(Duration.ofSeconds(61));
            long rotDeadline = System.currentTimeMillis() + 2000;
            while (System.currentTimeMillis() < rotDeadline && listBySuffix(expectedPartition, ".ndjson.gz").isEmpty()) {
                Thread.sleep(25);
            }

            assertThat(listBySuffix(expectedPartition, ".ndjson.gz.tmp")).isEmpty();
            assertThat(listBySuffix(expectedPartition, ".ndjson.gz")).hasSize(1);
            assertThat(listBySuffix(expectedPartition, ".meta.json")).hasSize(1);
            assertThat(readAllDecompressed(expectedPartition)).containsExactly(json);
        } finally {
            gzipWriter.shutdownGracefully();
        }
    }

    @Test
    void shardedSegmentWriterShouldSalvageIntactLinesFromOrphanedTmpSegmentOnStartup() throws Exception {
        Path salvageDir = tempDir.resolve("salvage-test");
        Path partDir = salvageDir.resolve("2026/12/01/15");
        Files.createDirectories(partDir);

        // Write 2 valid Zstd-flushed lines into an orphan .ndjson.zst.tmp file, then append garbage torn bytes
        Path orphanTmp = partDir.resolve("segment-1796137200000-node-01-s0-000001.ndjson.zst.tmp");
        try (var rawOut = Files.newOutputStream(orphanTmp);
             ZstdOutputStream zos = new ZstdOutputStream(rawOut, 3)) {
            zos.setCloseFrameOnFlush(true);
            zos.write("{\"event_id\":\"salvage-1\"}\n{\"event_id\":\"salvage-2\"}\n".getBytes(StandardCharsets.UTF_8));
            zos.flush();
            // Append corrupt torn bytes after valid Zstd frame to simulate SIGKILL
            rawOut.write(new byte[]{0x01, 0x02, 0x03, 0x7F, 0x55});
        }

        WebhookProperties props = new WebhookProperties();
        props.getStorage().setBaseDir(salvageDir.toString());
        props.getStorage().setWriterShards(1);
        props.getStorage().setCompression(WebhookProperties.Storage.CompressionCodec.ZSTD);

        ShardedSegmentWriter writer = new ShardedSegmentWriter(
                props, Clock.systemUTC(), createObjectMapper(), emptyListenerProvider(), new SimpleMeterRegistry()
        );
        writer.start();
        try {
            assertThat(orphanTmp).doesNotExist();
            assertThat(listBySuffix(partDir, ".ndjson.zst")).hasSize(1);
            assertThat(listBySuffix(partDir, ".meta.json")).hasSize(1);
            assertThat(readAllDecompressed(partDir)).containsExactly(
                    "{\"event_id\":\"salvage-1\"}",
                    "{\"event_id\":\"salvage-2\"}"
            );
        } finally {
            writer.shutdownGracefully();
        }
    }

    @Test
    void shouldReturn503RetryAfterAndRollbackIdempotencyKeyWhenWalQueueIsFull() throws Exception {
        Clock clock = Clock.systemUTC();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();

        WebhookProperties props = new WebhookProperties();
        props.getWal().setDir(tempDir.resolve("bp-wal").toString());
        props.getWal().setDurabilityMode(WebhookProperties.Wal.DurabilityMode.ASYNC_BUFFERED);
        props.getWal().setQueueCapacity(2);
        props.getWal().setRetryAfterSeconds(7);
        props.getStorage().setBaseDir(tempDir.resolve("bp-seg").toString());
        props.getStorage().setWriterShards(1);

        ShardedSegmentWriter segWriter = new ShardedSegmentWriter(props, clock, createObjectMapper(), emptyListenerProvider(), metrics);
        GroupCommitDiskWal wal = new GroupCommitDiskWal(props, segWriter, clock, metrics);
        // Enable accepting without launching background WAL consumer thread so capacity=2 fills deterministically
        wal.enableAcceptingForUnitTest();

        InMemoryIdempotencyStore l2Store = new InMemoryIdempotencyStore();
        Cache<String, Instant> l1Cache = Caffeine.newBuilder().maximumSize(1000).build();
        IdempotencyService idemService = new IdempotencyService(l1Cache, l2Store, props, clock, metrics);
        DiskSpaceGuard diskGuard = new DiskSpaceGuard(props, metrics);
        diskGuard.setSnapshotSupplier(() -> new DiskSpaceGuard.DiskSpaceSnapshot(1000L, 800L, 0.80, System.currentTimeMillis()));

        WebhookIngestionService ingestionService = new WebhookIngestionService(
                diskGuard, new HmacVerificationService(props), new WebhookPayloadParser(props),
                idemService, wal, props, clock, metrics
        );

        ingestionService.ingest("{\"event_id\":\"bp-1\"}".getBytes(StandardCharsets.UTF_8), "bp-1", null);
        ingestionService.ingest("{\"event_id\":\"bp-2\"}".getBytes(StandardCharsets.UTF_8), "bp-2", null);

        byte[] thirdPayload = "{\"event_id\":\"bp-3\"}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> ingestionService.ingest(thirdPayload, "bp-3", null))
                .isInstanceOf(QueueCapacityExceededException.class)
                .satisfies(ex -> assertThat(((QueueCapacityExceededException) ex).getRetryAfterSeconds()).isEqualTo(7));

        // Verify bp-3 was rolled back from L2 so retrying after draining queue succeeds as ACCEPTED
        assertThat(l2Store.estimatedKeyCount()).isEqualTo(2L);
        wal.checkpointAndRotateSegmentsNow();

        WebhookIngestionService.IngestionResult retry = ingestionService.ingest(thirdPayload, "bp-3", null);
        assertThat(retry.status()).isEqualTo("ACCEPTED");
        assertThat(retry.duplicate()).isFalse();
    }

    @Test
    void awsSigV4SignerAndSegmentRetentionSchedulerShouldWorkProperly() throws Exception {
        // 1. Verify AWS SigV4 Header Signing
        URI s3Uri = URI.create("https://s3.us-east-1.amazonaws.com/my-bucket/webhooks/2026/12/01/09/segment-1.ndjson.zst");
        String payloadSha = AwsSigV4Signer.sha256Hex("sample-compressed-payload".getBytes(StandardCharsets.UTF_8));
        Instant fixedNow = Instant.parse("2026-12-01T09:00:00Z");

        Map<String, String> headers = AwsSigV4Signer.signPutHeaders(
                s3Uri, "us-east-1", "AKIAEXAMPLE", "SECRETEXAMPLE", payloadSha, fixedNow
        );

        assertThat(headers.get("x-amz-date")).isEqualTo("20261201T090000Z");
        assertThat(headers.get("x-amz-content-sha256")).isEqualTo(payloadSha);
        assertThat(headers.get("Authorization"))
                .startsWith("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261201/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=");

        // 2. Verify Path-Style and Virtual-Hosted-Style URI construction
        WebhookProperties.ObjectStorage s3Cfg = new WebhookProperties.ObjectStorage();
        s3Cfg.setEndpoint("https://s3.us-east-1.amazonaws.com");
        s3Cfg.setBucket("datalake-prod");
        s3Cfg.setPathStyleAccess(true);
        assertThat(S3ObjectStorageTieringService.buildTargetUri(s3Cfg, "webhooks/2026/12/01/09/seg.ndjson.zst").toString())
                .isEqualTo("https://s3.us-east-1.amazonaws.com/datalake-prod/webhooks/2026/12/01/09/seg.ndjson.zst");

        s3Cfg.setPathStyleAccess(false);
        assertThat(S3ObjectStorageTieringService.buildTargetUri(s3Cfg, "webhooks/2026/12/01/09/seg.ndjson.zst").toString())
                .isEqualTo("https://datalake-prod.s3.us-east-1.amazonaws.com/webhooks/2026/12/01/09/seg.ndjson.zst");

        // 3. Verify Retention Cleaner deletes expired segment AND companion .meta.json manifest
        Path retDir = tempDir.resolve("retention-test");
        Path oldDir = retDir.resolve("2026/11/10/08");
        Path newDir = retDir.resolve("2026/12/01/08");
        Files.createDirectories(oldDir);
        Files.createDirectories(newDir);

        Path oldSeg = oldDir.resolve("segment-100.ndjson.zst");
        Path oldMeta = oldDir.resolve("segment-100.meta.json");
        Path newSeg = newDir.resolve("segment-200.ndjson.zst");
        Path newMeta = newDir.resolve("segment-200.meta.json");
        Files.writeString(oldSeg, "old");
        Files.writeString(oldMeta, "{}");
        Files.writeString(newSeg, "new");
        Files.writeString(newMeta, "{}");

        Files.setLastModifiedTime(oldSeg, FileTime.from(fixedNow.minus(Duration.ofDays(10))));
        Files.setLastModifiedTime(newSeg, FileTime.from(fixedNow.minus(Duration.ofHours(1))));

        WebhookProperties retProps = new WebhookProperties();
        retProps.getStorage().setBaseDir(retDir.toString());
        retProps.getStorage().setRetentionDays(7);

        SegmentRetentionScheduler scheduler = new SegmentRetentionScheduler(
                retProps, Clock.fixed(fixedNow, ZoneOffset.UTC), new SimpleMeterRegistry()
        );
        assertThat(scheduler.cleanupExpiredSegments()).isEqualTo(1);
        assertThat(oldSeg).doesNotExist();
        assertThat(oldMeta).doesNotExist();
        assertThat(newSeg).exists();
        assertThat(newMeta).exists();
    }

    private static byte[] encodeWalRecord(String key, String jsonPayload, long tsMs) {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] payloadBytes = jsonPayload.getBytes(StandardCharsets.UTF_8);
        int crc = GroupCommitDiskWal.computeRecordCrc(keyBytes, payloadBytes, tsMs);
        ByteBuffer buf = ByteBuffer.allocate(GroupCommitDiskWal.RECORD_HEADER_BYTES + keyBytes.length + payloadBytes.length);
        buf.putInt(GroupCommitDiskWal.RECORD_MAGIC);
        buf.putInt(keyBytes.length);
        buf.putInt(payloadBytes.length);
        buf.putLong(tsMs);
        buf.putInt(crc);
        buf.put(keyBytes);
        buf.put(payloadBytes);
        return buf.array();
    }

    private static List<Path> listBySuffix(Path root, String suffix) throws IOException {
        if (!Files.exists(root)) {
            return List.of();
        }
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(suffix))
                    .sorted()
                    .toList();
        }
    }

    private static List<String> readAllDecompressed(Path root) throws IOException {
        List<String> lines = new ArrayList<>();
        if (!Files.exists(root)) {
            return lines;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            List<Path> segs = walk.filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString();
                        return n.endsWith(".ndjson.zst") || n.endsWith(".ndjson.gz");
                    })
                    .sorted()
                    .toList();
            for (Path seg : segs) {
                boolean isZstd = seg.getFileName().toString().endsWith(".ndjson.zst");
                try (InputStream raw = Files.newInputStream(seg);
                     InputStream decomp = isZstd ? openContinuousZstd(raw) : new GZIPInputStream(raw);
                     BufferedReader br = new BufferedReader(new InputStreamReader(decomp, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (!line.isBlank()) {
                            lines.add(line);
                        }
                    }
                }
            }
        }
        return lines;
    }

    private static InputStream openContinuousZstd(InputStream raw) throws IOException {
        ZstdInputStream zis = new ZstdInputStream(raw);
        zis.setContinuous(true);
        return zis;
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advance(Duration d) {
            current.updateAndGet(i -> i.plus(d));
        }

        @Override
        public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override
        public Clock withZone(ZoneId zone) { return this; }

        @Override
        public Instant instant() { return current.get(); }
    }
}
