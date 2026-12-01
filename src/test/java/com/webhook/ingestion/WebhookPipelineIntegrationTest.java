package com.webhook.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.ZstdInputStream;
import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.idempotency.RocksDbIdempotencyStore;
import com.webhook.ingestion.service.HmacVerificationService;
import com.webhook.ingestion.service.IdempotencyService;
import com.webhook.ingestion.service.WebhookIngestionService;
import com.webhook.ingestion.storage.DiskSpaceGuard;
import com.webhook.ingestion.storage.GroupCommitDiskWal;
import com.webhook.ingestion.storage.SegmentManifest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureObservability
class WebhookPipelineIntegrationTest {

    private static Path tempRootDir;
    private static Path tempStorageDir;
    private static Path tempWalDir;
    private static Path tempRocksDbDir;
    private static Path tempS3MirrorDir;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) throws IOException {
        tempRootDir = Files.createTempDirectory("webhook-v2-it-");
        tempStorageDir = tempRootDir.resolve("segments");
        tempWalDir = tempRootDir.resolve("wal");
        tempRocksDbDir = tempRootDir.resolve("rocksdb");
        tempS3MirrorDir = tempRootDir.resolve("s3-mirror");

        registry.add("webhook.storage.base-dir", () -> tempStorageDir.toString());
        registry.add("webhook.wal.dir", () -> tempWalDir.toString());
        registry.add("webhook.idempotency.store-type", () -> "rocksdb");
        registry.add("webhook.idempotency.rocksdb.dir", () -> tempRocksDbDir.toString());
        registry.add("webhook.storage.compression", () -> "zstd");
        registry.add("webhook.storage.writer-shards", () -> "4");
        registry.add("webhook.storage.flush-interval-ms", () -> "20");
        registry.add("webhook.storage.disk-check-cache-ms", () -> "0");
        registry.add("webhook.storage.object-storage.enabled", () -> "true");
        registry.add("webhook.storage.object-storage.mode", () -> "local-mirror");
        registry.add("webhook.storage.object-storage.local-mirror-dir", () -> tempS3MirrorDir.toString());
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private GroupCommitDiskWal diskWal;

    @Autowired
    private IdempotencyService idempotencyService;

    @Autowired
    private RocksDbIdempotencyStore rocksDbStore;

    @Autowired
    private HmacVerificationService hmacVerificationService;

    @Autowired
    private DiskSpaceGuard diskSpaceGuard;

    @Autowired
    private WebhookProperties properties;

    @Autowired
    private WebhookIngestionService ingestionService;

    @BeforeEach
    void setUp() throws IOException {
        diskSpaceGuard.setSnapshotSupplier(() ->
                new DiskSpaceGuard.DiskSpaceSnapshot(1_000_000_000_000L, 500_000_000_000L, 0.50, System.currentTimeMillis())
        );
        properties.getSecurity().getHmac().setEnabled(false);
        properties.setMaxPayloadSizeBytes(5L * 1024 * 1024);
        diskWal.checkpointAndRotateSegmentsNow();
        cleanDirectory(tempStorageDir);
        cleanDirectory(tempS3MirrorDir);
        rocksDbStore.clearAllForTesting();
        idempotencyService.invalidateL1Cache();
        idempotencyService.clearL0BloomFilterForTesting();
    }

    @AfterEach
    void tearDown() {
        diskSpaceGuard.resetSnapshotSupplier();
        properties.getSecurity().getHmac().setEnabled(false);
        properties.setMaxPayloadSizeBytes(5L * 1024 * 1024);
    }

    @Test
    void concurrentDuplicateRequestsWithSameIdempotencyKeyWriteExactlyOnceAndEmitManifest() throws Exception {
        int concurrency = 100;
        String sharedKey = "idem-concurrent-" + UUID.randomUUID();
        String jsonPayload = "{\"event_id\":\"" + sharedKey + "\",\"event_type\":\"auth.login\",\"severity\":\"HIGH\"}";

        CountDownLatch readyLatch = new CountDownLatch(concurrency);
        CountDownLatch startGun = new CountDownLatch(1);
        List<Future<WebhookIngestionService.IngestionResult>> futures = new ArrayList<>(concurrency);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                Callable<WebhookIngestionService.IngestionResult> task = () -> {
                    readyLatch.countDown();
                    startGun.await(10, TimeUnit.SECONDS);

                    MvcResult mvcResult = mockMvc.perform(post("/api/v1/webhooks")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .header("X-Idempotency-Key", sharedKey)
                                    .content(jsonPayload))
                            .andExpect(status().isOk())
                            .andReturn();

                    return objectMapper.readValue(
                            mvcResult.getResponse().getContentAsByteArray(),
                            WebhookIngestionService.IngestionResult.class
                    );
                };
                futures.add(executor.submit(task));
            }

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
            startGun.countDown();

            int acceptedCount = 0;
            int duplicateCount = 0;
            for (Future<WebhookIngestionService.IngestionResult> future : futures) {
                WebhookIngestionService.IngestionResult body = future.get(20, TimeUnit.SECONDS);
                assertThat(body.idempotencyKey()).isEqualTo(sharedKey);
                if (body.duplicate()) {
                    duplicateCount++;
                    assertThat(body.status()).isEqualTo("DUPLICATE");
                } else {
                    acceptedCount++;
                    assertThat(body.status()).isEqualTo("ACCEPTED");
                    assertThat(body.durabilityMode()).isEqualTo("SYNC_GROUP_COMMIT");
                }
            }

            assertThat(acceptedCount).isEqualTo(1);
            assertThat(duplicateCount).isEqualTo(concurrency - 1);
        }

        // Checkpoint WAL and finalize sharded .ndjson.zst segment + .meta.json manifest
        diskWal.checkpointAndRotateSegmentsNow();

        List<String> writtenLines = readAllDecompressedLines(tempStorageDir);
        assertThat(writtenLines)
                .as("100 concurrent duplicate requests must write strictly ONCE to disk")
                .containsExactly(jsonPayload);

        // Verify companion .meta.json micro-index manifest was emitted with SHA-256 checksum
        List<Path> manifests = findFilesBySuffix(tempStorageDir, ".meta.json");
        assertThat(manifests).hasSize(1);
        SegmentManifest manifest = objectMapper.readValue(manifests.getFirst().toFile(), SegmentManifest.class);
        assertThat(manifest.compression()).isEqualTo("ZSTD");
        assertThat(manifest.eventCount()).isEqualTo(1);
        assertThat(manifest.sha256()).hasSize(64);

        // Verify S3 local-mirror tiering received both the segment and manifest asynchronously
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline && findFilesBySuffix(tempS3MirrorDir, ".ndjson.zst").isEmpty()) {
            Thread.sleep(25);
        }
        assertThat(findFilesBySuffix(tempS3MirrorDir, ".ndjson.zst")).hasSize(1);
        assertThat(findFilesBySuffix(tempS3MirrorDir, ".meta.json")).hasSize(1);

        // Evict L1 Caffeine cache and verify L2 RocksDB catches the duplicate cleanly
        idempotencyService.invalidateL1Cache();

        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Idempotency-Key", sharedKey)
                        .content(jsonPayload))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Webhook-Duplicate", "true"))
                .andExpect(jsonPath("$.duplicate").value(true))
                .andExpect(jsonPath("$.deduplicationLayer").value("L2"));

        diskWal.checkpointAndRotateSegmentsNow();
        assertThat(readAllDecompressedLines(tempStorageDir)).hasSize(1);
    }

    @Test
    void shouldFallbackToEventIdAndEnforce400And413Guardrails() throws Exception {
        String eventId = "evt-stream-fallback-" + UUID.randomUUID();
        String multiLineJson = "{\n  \"nested\": {\"k\": \"v\"},\n  \"event_id\": \"" + eventId + "\",\n  \"source\": \"okta\"\n}";

        // 1. Streaming parser extracts event_id without building DOM and compacts multi-line JSON to single-line NDJSON
        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(multiLineJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.idempotencyKey").value(eventId))
                .andExpect(jsonPath("$.duplicate").value(false));

        diskWal.checkpointAndRotateSegmentsNow();
        List<String> lines = readAllDecompressedLines(tempStorageDir);
        assertThat(lines).hasSize(1);
        assertThat(lines.getFirst()).doesNotContain("\n").contains("\"event_id\":\"" + eventId + "\"");

        // 2. Missing both header and event_id -> 400 Bad Request
        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"source\":\"okta\"}"))
                .andExpect(status().isBadRequest());

        // 3. Malformed JSON -> 400 Bad Request
        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Idempotency-Key", "bad-json-1")
                        .content("{\"broken\": "))
                .andExpect(status().isBadRequest());

        // 4. Payload exceeding max-payload-size-bytes -> 413 Payload Too Large
        properties.setMaxPayloadSizeBytes(128L);
        String oversized = "{\"event_id\":\"big-1\",\"data\":\"" + "X".repeat(256) + "\"}";
        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(oversized))
                .andExpect(status().isPayloadTooLarge())
                .andExpect(jsonPath("$.status").value(413));
    }

    @Test
    void shouldVerifyConstantTimeHmacSha256WhenEnabled() throws Exception {
        properties.getSecurity().getHmac().setEnabled(true);
        properties.getSecurity().getHmac().setSecret("enterprise-hmac-key");

        String payload = "{\"event_id\":\"evt-hmac-v2\",\"type\":\"firewall.block\"}";
        String validSig = hmacVerificationService.computeSignatureHeader(payload.getBytes(StandardCharsets.UTF_8));

        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Hub-Signature-256", "sha256=deadbeef")
                        .content(payload))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Hub-Signature-256", validSig)
                        .content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACCEPTED"));
    }

    @Test
    void shouldRejectWith507OnLowDiskSpaceAndReportHealthDownAndExposePrometheusMetrics() throws Exception {
        // Simulate 4% free disk space (< 10% guardrail)
        diskSpaceGuard.setSnapshotSupplier(() ->
                new DiskSpaceGuard.DiskSpaceSnapshot(1_000_000_000_000L, 40_000_000_000L, 0.04, System.currentTimeMillis())
        );

        mockMvc.perform(post("/api/v1/webhooks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Idempotency-Key", "low-disk-v2")
                        .content("{\"event_id\":\"low-disk-v2\"}"))
                .andExpect(status().is(HttpStatus.INSUFFICIENT_STORAGE.value()))
                .andExpect(jsonPath("$.status").value(507));

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.components.webhookPipeline.details.diskSpaceHealthy").value(false))
                .andExpect(jsonPath("$.components.webhookPipeline.details.l2StoreType").value("rocksdb"));

        // Restore disk space -> Health UP and request succeeds
        diskSpaceGuard.setSnapshotSupplier(() ->
                new DiskSpaceGuard.DiskSpaceSnapshot(1_000_000_000_000L, 600_000_000_000L, 0.60, System.currentTimeMillis())
        );

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components.webhookPipeline.details.compressionCodec").value("ZSTD"));

        // Verify /actuator/prometheus endpoint exposes Micrometer metrics
        MvcResult prom = mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andReturn();
        String scrape = prom.getResponse().getContentAsString();
        assertThat(scrape).contains("webhook_requests_received_total");
        assertThat(scrape).contains("webhook_storage_disk_free_ratio");
    }

    @Test
    void highThroughputVirtualThreadGroupCommitBenchmark() throws Exception {
        int totalUnique = 2_000;
        String padding = "S".repeat(3800); // ~4 KB per event

        long startNanos = System.nanoTime();
        List<Future<?>> futures = new ArrayList<>(totalUnique);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalUnique; i++) {
                final String key = "bench-v2-" + i;
                final byte[] payload = ("{\"event_id\":\"" + key + "\",\"type\":\"sec.telemetry\",\"data\":\"" + padding + "\"}")
                        .getBytes(StandardCharsets.UTF_8);

                futures.add(executor.submit(() -> {
                    WebhookIngestionService.IngestionResult r1 = ingestionService.ingest(payload, key, null);
                    assertThat(r1.status()).isEqualTo("ACCEPTED");
                    WebhookIngestionService.IngestionResult r2 = ingestionService.ingest(payload, key, null);
                    assertThat(r2.duplicate()).isTrue();
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }

        long walSyncedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        diskWal.checkpointAndRotateSegmentsNow();
        long totalMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));

        int totalRequests = totalUnique * 2;
        double totalRawMb = (totalRequests * 3860.0) / (1024.0 * 1024.0);
        System.out.printf(
                "%n[V2 BENCHMARK: RocksDB + L0 Bloom + SYNC_GROUP_COMMIT WAL + 4-Shard Zstd] " +
                "Processed %,d requests (%,d unique + %,d duplicates, %.2f MB raw) in %d ms (wal-synced=%d ms) -> %,.0f req/s | %.2f MB/s%n%n",
                totalRequests, totalUnique, totalUnique, totalRawMb, totalMs, walSyncedMs,
                (totalRequests * 1000.0) / totalMs, (totalRawMb * 1000.0) / totalMs
        );

        assertThat(readAllDecompressedLines(tempStorageDir)).hasSize(totalUnique);
    }

    static List<String> readAllDecompressedLines(Path rootDir) throws IOException {
        List<String> lines = new ArrayList<>();
        if (!Files.exists(rootDir)) {
            return lines;
        }
        try (Stream<Path> walk = Files.walk(rootDir)) {
            List<Path> segFiles = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString();
                        return n.endsWith(".ndjson.zst") || n.endsWith(".ndjson.gz");
                    })
                    .sorted()
                    .toList();

            for (Path seg : segFiles) {
                boolean isZstd = seg.getFileName().toString().endsWith(".ndjson.zst");
                try (InputStream raw = Files.newInputStream(seg);
                     InputStream decomp = isZstd ? openContinuousZstd(raw) : new GZIPInputStream(raw);
                     BufferedReader reader = new BufferedReader(new InputStreamReader(decomp, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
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

    private static List<Path> findFilesBySuffix(Path rootDir, String suffix) throws IOException {
        if (!Files.exists(rootDir)) {
            return List.of();
        }
        try (Stream<Path> walk = Files.walk(rootDir)) {
            return walk.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(suffix))
                    .sorted()
                    .toList();
        }
    }

    private static void cleanDirectory(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            List<Path> paths = walk.filter(p -> !p.equals(dir)).sorted(Comparator.reverseOrder()).toList();
            for (Path p : paths) {
                Files.deleteIfExists(p);
            }
        }
    }
}
