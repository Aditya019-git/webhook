package com.webhook.ingestion.scheduler;

import com.webhook.ingestion.service.IdempotencyService;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class IdempotencyCleanupScheduler {

    private final IdempotencyService idempotencyService;

    public IdempotencyCleanupScheduler(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
    }

    /**
     * Periodically purges expired idempotency keys older than configured retention hours (default 24h)
     * from L2 RocksDB (no-op for Redis which expires keys natively via PX TTL).
     */
    @Scheduled(cron = "${webhook.idempotency.cleanup-cron:0 */15 * * * *}")
    public long purgeExpiredIdempotencyKeys() {
        return idempotencyService.purgeExpiredKeys();
    }
}
