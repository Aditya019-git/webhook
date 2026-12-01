package com.webhook.ingestion.scheduler;

import com.webhook.ingestion.config.WebhookProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Deletes finalized local disk segments (.ndjson.zst, .ndjson.gz) and their companion .meta.json manifests
 * older than configured retention-days, then prunes empty hourly partition directories.
 */
@Component
public class SegmentRetentionScheduler {

    private static final Logger log = LoggerFactory.getLogger(SegmentRetentionScheduler.class);

    private final WebhookProperties properties;
    private final Clock clock;
    private final Counter deletedSegmentsCounter;

    public SegmentRetentionScheduler(
            WebhookProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.clock = clock;
        this.deletedSegmentsCounter = Counter.builder("webhook.storage.segments.deleted_by_retention")
                .description("Total expired segment files deleted by the retention cleaner")
                .register(meterRegistry);
    }

    @Scheduled(cron = "${webhook.storage.retention-cron:0 0 * * * *}")
    public int cleanupExpiredSegments() {
        int retentionDays = properties.getStorage().getRetentionDays();
        if (retentionDays <= 0) {
            return 0;
        }
        Instant cutoff = Instant.now(clock).minus(Duration.ofDays(retentionDays));
        return deleteSegmentsOlderThan(cutoff);
    }

    public int deleteSegmentsOlderThan(Instant cutoff) {
        Path baseDir = Paths.get(properties.getStorage().getBaseDir()).toAbsolutePath().normalize();
        if (!Files.exists(baseDir)) {
            return 0;
        }

        int deletedSegments = 0;
        try (Stream<Path> walk = Files.walk(baseDir)) {
            List<Path> expiredSegments = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString();
                        return n.endsWith(".ndjson.zst") || n.endsWith(".ndjson.gz");
                    })
                    .filter(p -> isFileOlderThan(p, cutoff))
                    .toList();

            for (Path file : expiredSegments) {
                try {
                    if (Files.deleteIfExists(file)) {
                        deletedSegments++;
                        String baseName = file.getFileName().toString()
                                .replace(".ndjson.zst", "")
                                .replace(".ndjson.gz", "");
                        Files.deleteIfExists(file.resolveSibling(baseName + ".meta.json"));
                    }
                } catch (IOException ex) {
                    log.warn("Failed to delete expired segment file {}: {}", file, ex.getMessage());
                }
            }
        } catch (IOException ex) {
            log.error("Failed to scan storage directory {} for retention cleanup", baseDir, ex);
        }

        if (deletedSegments > 0) {
            deletedSegmentsCounter.increment(deletedSegments);
            pruneEmptyPartitionDirectories(baseDir);
            log.info("Retention cleaner deleted {} expired segments (and manifests) older than {}", deletedSegments, cutoff);
        }
        return deletedSegments;
    }

    private boolean isFileOlderThan(Path file, Instant cutoff) {
        try {
            return Files.getLastModifiedTime(file).toInstant().isBefore(cutoff);
        } catch (IOException ex) {
            return false;
        }
    }

    private void pruneEmptyPartitionDirectories(Path baseDir) {
        try (Stream<Path> walk = Files.walk(baseDir)) {
            List<Path> subDirs = walk
                    .filter(Files::isDirectory)
                    .filter(p -> !p.equals(baseDir))
                    .sorted(Comparator.comparingInt(Path::getNameCount).reversed())
                    .toList();

            for (Path dir : subDirs) {
                try (Stream<Path> entries = Files.list(dir)) {
                    if (entries.findAny().isEmpty()) {
                        Files.deleteIfExists(dir);
                    }
                } catch (IOException ignored) {
                }
            }
        } catch (IOException ignored) {
        }
    }
}
