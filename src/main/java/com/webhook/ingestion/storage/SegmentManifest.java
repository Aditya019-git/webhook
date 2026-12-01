package com.webhook.ingestion.storage;

import java.time.Instant;

/**
 * Companion micro-index metadata manifest emitted atomically (.meta.json) alongside every
 * finalized 64 MB compressed segment to enable schema-on-read time-range pruning and SHA-256 verification.
 */
public record SegmentManifest(
        String segmentFile,
        String partition,
        String nodeId,
        int shardId,
        String compression,
        long eventCount,
        long uncompressedBytes,
        long compressedBytes,
        double compressionRatio,
        Instant minIngestedAt,
        Instant maxIngestedAt,
        String sha256,
        Instant createdAt
) {
}
