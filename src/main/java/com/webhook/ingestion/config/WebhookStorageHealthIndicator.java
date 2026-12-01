package com.webhook.ingestion.config;

import com.webhook.ingestion.service.IdempotencyService;
import com.webhook.ingestion.storage.DiskSpaceGuard;
import com.webhook.ingestion.storage.GroupCommitDiskWal;
import com.webhook.ingestion.storage.S3ObjectStorageTieringService;
import com.webhook.ingestion.storage.ShardedSegmentWriter;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("webhookPipeline")
public class WebhookStorageHealthIndicator implements HealthIndicator {

    private final DiskSpaceGuard diskSpaceGuard;
    private final GroupCommitDiskWal diskWal;
    private final ShardedSegmentWriter segmentWriter;
    private final IdempotencyService idempotencyService;
    private final S3ObjectStorageTieringService tieringService;
    private final WebhookProperties properties;

    public WebhookStorageHealthIndicator(
            DiskSpaceGuard diskSpaceGuard,
            GroupCommitDiskWal diskWal,
            ShardedSegmentWriter segmentWriter,
            IdempotencyService idempotencyService,
            S3ObjectStorageTieringService tieringService,
            WebhookProperties properties) {
        this.diskSpaceGuard = diskSpaceGuard;
        this.diskWal = diskWal;
        this.segmentWriter = segmentWriter;
        this.idempotencyService = idempotencyService;
        this.tieringService = tieringService;
        this.properties = properties;
    }

    @Override
    public Health health() {
        DiskSpaceGuard.DiskSpaceSnapshot snapshot = diskSpaceGuard.getSnapshot();
        double minRatio = properties.getStorage().getMinFreeSpaceRatio();
        boolean diskSpaceHealthy = snapshot.freeSpaceRatio() >= minRatio;
        boolean walRunning = diskWal.isRunning();
        boolean writerRunning = segmentWriter.isRunning();
        boolean l2Healthy = idempotencyService.isL2Healthy();

        boolean allUp = diskSpaceHealthy && walRunning && writerRunning && l2Healthy;
        Health.Builder builder = allUp ? Health.up() : Health.down();

        builder.withDetail("diskSpaceHealthy", diskSpaceHealthy)
                .withDetail("usableBytes", snapshot.usableBytes())
                .withDetail("totalBytes", snapshot.totalBytes())
                .withDetail("freeSpaceRatio", snapshot.freeSpaceRatio())
                .withDetail("minFreeSpaceRatioThreshold", minRatio)
                .withDetail("walRunning", walRunning)
                .withDetail("walDurabilityMode", properties.getWal().getDurabilityMode().name())
                .withDetail("walQueueSize", diskWal.getQueueSize())
                .withDetail("walQueueRemainingCapacity", diskWal.getRemainingCapacity())
                .withDetail("segmentWriterRunning", writerRunning)
                .withDetail("compressionCodec", properties.getStorage().getCompression().name())
                .withDetail("writerShards", segmentWriter.getShardCount())
                .withDetail("l2StoreType", idempotencyService.getL2StoreName())
                .withDetail("l2StoreHealthy", l2Healthy)
                .withDetail("l1CacheEstimatedSize", idempotencyService.estimatedL1Size())
                .withDetail("l2EstimatedKeyCount", idempotencyService.estimatedL2KeyCount())
                .withDetail("objectStorageTieringEnabled", tieringService.isEnabled())
                .withDetail("objectStoragePendingUploads", tieringService.getPendingUploads());

        return builder.build();
    }
}
