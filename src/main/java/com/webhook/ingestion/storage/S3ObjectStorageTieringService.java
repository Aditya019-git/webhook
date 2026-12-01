package com.webhook.ingestion.storage;

import com.webhook.ingestion.config.WebhookProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Asynchronous S3-Compatible Object Storage Tiering Service
 * (Rust equivalent: apache/object_store or aws-sdk-s3).
 *
 * Uploads finalized 64 MB compressed segments (.ndjson.zst / .ndjson.gz) and their companion
 * micro-index manifests (.meta.json) to AWS S3, MinIO, Cloudflare R2, or a local mirror bucket
 * without blocking webhook ingestion.
 */
@Service
public class S3ObjectStorageTieringService implements SegmentTieringListener {

    private static final Logger log = LoggerFactory.getLogger(S3ObjectStorageTieringService.class);

    private final WebhookProperties properties;
    private final Clock clock;
    private final HttpClient httpClient;
    private final ExecutorService uploadExecutor;
    private final AtomicInteger pendingUploads = new AtomicInteger(0);

    private final Counter uploadedObjectsCounter;
    private final Counter failedUploadsCounter;

    public S3ObjectStorageTieringService(
            WebhookProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.clock = clock;

        int threads = Math.max(1, properties.getStorage().getObjectStorage().getUploadThreads());
        AtomicLong idx = new AtomicLong(0);
        this.uploadExecutor = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "webhook-s3-tiering-" + idx.getAndIncrement());
            t.setDaemon(false);
            return t;
        });

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        this.uploadedObjectsCounter = Counter.builder("webhook.s3.objects.uploaded")
                .description("Total segments and manifests uploaded to object storage")
                .register(meterRegistry);
        this.failedUploadsCounter = Counter.builder("webhook.s3.uploads.failed")
                .description("Total object storage upload failures after exhausting retries")
                .register(meterRegistry);

        Gauge.builder("webhook.s3.uploads.pending", pendingUploads, AtomicInteger::get)
                .description("Current number of finalized segments queued for object storage upload")
                .register(meterRegistry);
    }

    @Override
    public void onSegmentFinalized(Path segmentFile, Path manifestFile, String partitionPath) {
        WebhookProperties.ObjectStorage cfg = properties.getStorage().getObjectStorage();
        if (!cfg.isEnabled()) {
            return;
        }
        pendingUploads.incrementAndGet();
        uploadExecutor.submit(() -> {
            try {
                uploadPairWithRetry(segmentFile, manifestFile, partitionPath, cfg);
            } finally {
                pendingUploads.decrementAndGet();
            }
        });
    }

    /**
     * Synchronous upload entry point (also used by tests to deterministically verify S3 SigV4 / local-mirror uploads).
     */
    public boolean uploadPairWithRetry(
            Path segmentFile,
            Path manifestFile,
            String partitionPath,
            WebhookProperties.ObjectStorage cfg) {

        int maxRetries = Math.max(1, cfg.getMaxRetries());
        long backoffMs = Math.max(10L, cfg.getInitialBackoffMs());

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                if ("local-mirror".equalsIgnoreCase(cfg.getMode())) {
                    mirrorLocally(segmentFile, manifestFile, partitionPath, cfg);
                } else {
                    uploadToS3ViaSigV4(segmentFile, partitionPath, "application/octet-stream", cfg);
                    if (manifestFile != null && Files.exists(manifestFile)) {
                        uploadToS3ViaSigV4(manifestFile, partitionPath, "application/json", cfg);
                    }
                }
                uploadedObjectsCounter.increment(manifestFile != null ? 2 : 1);

                if (cfg.isDeleteLocalAfterUpload()) {
                    Files.deleteIfExists(segmentFile);
                    if (manifestFile != null) {
                        Files.deleteIfExists(manifestFile);
                    }
                }
                return true;
            } catch (Exception ex) {
                log.warn("Object storage upload attempt {}/{} failed for {}: {}",
                        attempt, maxRetries, segmentFile.getFileName(), ex.getMessage());
                if (attempt == maxRetries) {
                    failedUploadsCounter.increment();
                    return false;
                }
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                backoffMs = Math.min(30_000L, backoffMs * 2);
            }
        }
        return false;
    }

    private void mirrorLocally(
            Path segmentFile,
            Path manifestFile,
            String partitionPath,
            WebhookProperties.ObjectStorage cfg) throws IOException {

        Path mirrorBase = Paths.get(cfg.getLocalMirrorDir()).toAbsolutePath().normalize()
                .resolve(cfg.getBucket())
                .resolve(sanitizePrefix(cfg.getPrefix()))
                .resolve(partitionPath.replace('/', java.io.File.separatorChar));
        Files.createDirectories(mirrorBase);

        Files.copy(segmentFile, mirrorBase.resolve(segmentFile.getFileName()), StandardCopyOption.REPLACE_EXISTING);
        if (manifestFile != null && Files.exists(manifestFile)) {
            Files.copy(manifestFile, mirrorBase.resolve(manifestFile.getFileName()), StandardCopyOption.REPLACE_EXISTING);
        }
        log.debug("Mirrored {} and manifest to local object-storage mirror {}", segmentFile.getFileName(), mirrorBase);
    }

    private void uploadToS3ViaSigV4(
            Path file,
            String partitionPath,
            String contentType,
            WebhookProperties.ObjectStorage cfg) throws IOException, InterruptedException {

        byte[] fileBytes = Files.readAllBytes(file);
        String sha256Hex = AwsSigV4Signer.sha256Hex(fileBytes);
        String objectKey = buildObjectKey(cfg.getPrefix(), partitionPath, file.getFileName().toString());
        URI targetUri = buildTargetUri(cfg, objectKey);

        Map<String, String> signedHeaders = AwsSigV4Signer.signPutHeaders(
                targetUri,
                cfg.getRegion(),
                cfg.getAccessKey(),
                cfg.getSecretKey(),
                sha256Hex,
                Instant.now(clock)
        );

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(targetUri)
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", contentType)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(fileBytes));

        for (Map.Entry<String, String> header : signedHeaders.entrySet()) {
            reqBuilder.header(header.getKey(), header.getValue());
        }

        HttpResponse<String> response = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("S3 PUT " + targetUri + " returned HTTP " + response.statusCode() + ": " + response.body());
        }
        log.debug("Uploaded {} -> {} (HTTP {})", file.getFileName(), targetUri, response.statusCode());
    }

    public static URI buildTargetUri(WebhookProperties.ObjectStorage cfg, String objectKey) {
        String endpoint = cfg.getEndpoint().replaceAll("/+$", "");
        String cleanKey = objectKey.replaceAll("^/+", "");
        if (cfg.isPathStyleAccess()) {
            return URI.create(endpoint + "/" + cfg.getBucket() + "/" + cleanKey);
        }
        URI base = URI.create(endpoint);
        String host = cfg.getBucket() + "." + base.getHost();
        String portPart = base.getPort() > 0 ? ":" + base.getPort() : "";
        return URI.create(base.getScheme() + "://" + host + portPart + "/" + cleanKey);
    }

    public static String buildObjectKey(String prefix, String partitionPath, String fileName) {
        String cleanPrefix = sanitizePrefix(prefix);
        String cleanPartition = partitionPath.replace('\\', '/').replaceAll("^/+|/+$", "");
        if (cleanPrefix.isEmpty()) {
            return cleanPartition + "/" + fileName;
        }
        return cleanPrefix + "/" + cleanPartition + "/" + fileName;
    }

    private static String sanitizePrefix(String prefix) {
        return prefix == null ? "" : prefix.replaceAll("^/+|/+$", "");
    }

    public int getPendingUploads() {
        return pendingUploads.get();
    }

    public boolean isEnabled() {
        return properties.getStorage().getObjectStorage().isEnabled();
    }

    @PreDestroy
    public void shutdown() {
        uploadExecutor.shutdown();
        try {
            if (!uploadExecutor.awaitTermination(15, TimeUnit.SECONDS)) {
                uploadExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            uploadExecutor.shutdownNow();
        }
    }
}
