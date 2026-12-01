package com.webhook.ingestion.storage;

import java.nio.file.Path;

/**
 * Callback invoked whenever a 64 MB compressed segment and its .meta.json micro-index are atomically finalized,
 * triggering asynchronous S3-compatible object storage tiering.
 */
public interface SegmentTieringListener {

    void onSegmentFinalized(Path segmentFile, Path manifestFile, String partitionPath);
}
