package com.webhook.ingestion.service;

import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.InsufficientDiskSpaceException;
import com.webhook.ingestion.exception.InvalidSignatureException;
import com.webhook.ingestion.exception.InvalidWebhookPayloadException;
import com.webhook.ingestion.exception.PayloadTooLargeException;
import com.webhook.ingestion.exception.QueueCapacityExceededException;
import com.webhook.ingestion.storage.DiskSpaceGuard;
import com.webhook.ingestion.storage.GroupCommitDiskWal;
import com.webhook.ingestion.storage.WebhookEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;

/**
 * Orchestrates the end-to-end 1 TB/day ingestion pipeline:
 *  1. Disk Space Guardrail (507)
 *  2. Optional Constant-Time HMAC-SHA256 Auth (401)
 *  3. Zero-DOM Streaming JSON Parse & Max Size Guardrail (413 / 400)
 *  4. 3-Tier Deduplication (L0 Rotating Bloom -> L1 Caffeine -> L2 RocksDB / Redis)
 *  5. Bounded Group-Commit Disk WAL Append (RPO = 0, or 503 Retry-After + rollback)
 */
@Service
public class WebhookIngestionService {

    public record IngestionResult(
            String status,
            String idempotencyKey,
            boolean duplicate,
            String deduplicationLayer,
            String durabilityMode,
            Instant timestamp
    ) {
    }

    private final DiskSpaceGuard diskSpaceGuard;
    private final HmacVerificationService hmacVerificationService;
    private final WebhookPayloadParser payloadParser;
    private final IdempotencyService idempotencyService;
    private final GroupCommitDiskWal diskWal;
    private final WebhookProperties properties;
    private final Clock clock;

    private final Counter receivedCounter;
    private final Counter acceptedCounter;
    private final Counter rejectedBadRequestCounter;
    private final Counter rejectedPayloadTooLargeCounter;
    private final Counter rejectedSignatureCounter;
    private final Counter rejectedQueueFullCounter;
    private final Counter rejectedDiskSpaceCounter;
    private final Timer ingestionTimer;

    public WebhookIngestionService(
            DiskSpaceGuard diskSpaceGuard,
            HmacVerificationService hmacVerificationService,
            WebhookPayloadParser payloadParser,
            IdempotencyService idempotencyService,
            GroupCommitDiskWal diskWal,
            WebhookProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.diskSpaceGuard = diskSpaceGuard;
        this.hmacVerificationService = hmacVerificationService;
        this.payloadParser = payloadParser;
        this.idempotencyService = idempotencyService;
        this.diskWal = diskWal;
        this.properties = properties;
        this.clock = clock;

        this.receivedCounter = Counter.builder("webhook.requests.received")
                .description("Total incoming webhook HTTP requests received")
                .register(meterRegistry);
        this.acceptedCounter = Counter.builder("webhook.requests.accepted")
                .description("Total unique webhook events durably accepted into the WAL")
                .register(meterRegistry);
        this.rejectedBadRequestCounter = Counter.builder("webhook.requests.rejected")
                .tag("reason", "bad_request")
                .register(meterRegistry);
        this.rejectedPayloadTooLargeCounter = Counter.builder("webhook.requests.rejected")
                .tag("reason", "payload_too_large")
                .register(meterRegistry);
        this.rejectedSignatureCounter = Counter.builder("webhook.requests.rejected")
                .tag("reason", "invalid_signature")
                .register(meterRegistry);
        this.rejectedQueueFullCounter = Counter.builder("webhook.requests.rejected")
                .tag("reason", "queue_full")
                .register(meterRegistry);
        this.rejectedDiskSpaceCounter = Counter.builder("webhook.requests.rejected")
                .tag("reason", "insufficient_storage")
                .register(meterRegistry);
        this.ingestionTimer = Timer.builder("webhook.ingestion.latency")
                .description("End-to-end request processing latency including group-commit durability")
                .register(meterRegistry);
    }

    public IngestionResult ingest(byte[] rawBody, String idempotencyKeyHeader, String signatureHeader) {
        receivedCounter.increment();
        return ingestionTimer.record(() -> processWebhook(rawBody, idempotencyKeyHeader, signatureHeader));
    }

    private IngestionResult processWebhook(byte[] rawBody, String idempotencyKeyHeader, String signatureHeader) {
        // 1. Disk Space Guardrail (< 10% free -> 507 Insufficient Storage)
        try {
            diskSpaceGuard.ensureSufficientDiskSpace();
        } catch (InsufficientDiskSpaceException ex) {
            rejectedDiskSpaceCounter.increment();
            throw ex;
        }

        // 2. Optional Constant-Time HMAC-SHA256 Verification (401 Unauthorized)
        try {
            hmacVerificationService.verifySignature(rawBody, signatureHeader);
        } catch (InvalidSignatureException ex) {
            rejectedSignatureCounter.increment();
            throw ex;
        }

        // 3. Zero-DOM Streaming JSON Validation + Payload Size Check (413 / 400)
        WebhookPayloadParser.ParsedWebhook parsed;
        try {
            parsed = payloadParser.parseAndValidate(rawBody, idempotencyKeyHeader);
        } catch (PayloadTooLargeException ex) {
            rejectedPayloadTooLargeCounter.increment();
            throw ex;
        } catch (InvalidWebhookPayloadException ex) {
            rejectedBadRequestCounter.increment();
            throw ex;
        }

        String idempotencyKey = parsed.idempotencyKey();
        Instant now = Instant.now(clock);
        String durabilityMode = properties.getWal().getDurabilityMode().name();

        // 4. 3-Tier Fast Deduplication (L0 Rotating Bloom -> L1 Caffeine -> L2 RocksDB / Redis)
        IdempotencyService.AcquireOutcome outcome = idempotencyService.tryAcquire(idempotencyKey);
        if (outcome.isDuplicate()) {
            String layer = outcome == IdempotencyService.AcquireOutcome.DUPLICATE_L1 ? "L1" : "L2";
            return new IngestionResult("DUPLICATE", idempotencyKey, true, layer, durabilityMode, now);
        }

        // 5. Durable Group-Commit WAL Append (bounded backpressure -> 503 Retry-After + rollback)
        WebhookEvent event = new WebhookEvent(idempotencyKey, parsed.normalizedNdjsonBytes(), now);
        boolean appended;
        try {
            appended = diskWal.append(event);
        } catch (RuntimeException ex) {
            idempotencyService.release(idempotencyKey);
            rejectedQueueFullCounter.increment();
            throw ex;
        }

        if (!appended) {
            idempotencyService.release(idempotencyKey);
            rejectedQueueFullCounter.increment();
            throw new QueueCapacityExceededException(
                    "Webhook WAL queue is at full capacity (" + diskWal.getQueueCapacity() + "); retry later",
                    properties.getWal().getRetryAfterSeconds()
            );
        }

        acceptedCounter.increment();
        return new IngestionResult("ACCEPTED", idempotencyKey, false, "NONE", durabilityMode, now);
    }
}
