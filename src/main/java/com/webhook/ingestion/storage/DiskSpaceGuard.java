package com.webhook.ingestion.storage;

import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.InsufficientDiskSpaceException;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Monitors local storage volume free space (Rust equivalent: fs2::available_space / sysinfo)
 * and rejects incoming webhooks with HTTP 507 Insufficient Storage when usable space falls below 10%.
 */
@Component
public class DiskSpaceGuard {

    private static final Logger log = LoggerFactory.getLogger(DiskSpaceGuard.class);

    public record DiskSpaceSnapshot(
            long totalBytes,
            long usableBytes,
            double freeSpaceRatio,
            long checkedAtMillis
    ) {
    }

    private final WebhookProperties properties;
    private final Path baseDirPath;
    private final AtomicReference<DiskSpaceSnapshot> cachedSnapshot = new AtomicReference<>();
    private volatile Supplier<DiskSpaceSnapshot> snapshotSupplier;

    public DiskSpaceGuard(WebhookProperties properties, MeterRegistry meterRegistry) {
        this.properties = properties;
        this.baseDirPath = Paths.get(properties.getStorage().getBaseDir()).toAbsolutePath().normalize();
        initStorageDirectory();
        this.snapshotSupplier = this::readPhysicalDiskSpace;

        Gauge.builder("webhook.storage.disk.free.ratio", this, guard -> guard.getSnapshot().freeSpaceRatio())
                .description("Usable disk space ratio on the webhook storage volume")
                .register(meterRegistry);

        Gauge.builder("webhook.storage.disk.usable.bytes", this, guard -> guard.getSnapshot().usableBytes())
                .description("Usable disk space in bytes on the webhook storage volume")
                .register(meterRegistry);
    }

    private void initStorageDirectory() {
        try {
            Files.createDirectories(baseDirPath);
        } catch (IOException ex) {
            log.warn("Could not pre-create storage base directory {}: {}", baseDirPath, ex.getMessage());
        }
    }

    public void ensureSufficientDiskSpace() {
        DiskSpaceSnapshot snapshot = getSnapshot();
        double minRatio = properties.getStorage().getMinFreeSpaceRatio();
        if (snapshot.freeSpaceRatio() < minRatio) {
            throw new InsufficientDiskSpaceException(
                    String.format(
                            "Insufficient disk storage: usable space is %.2f%% (minimum required: %.2f%%)",
                            snapshot.freeSpaceRatio() * 100.0,
                            minRatio * 100.0
                    ),
                    snapshot.freeSpaceRatio(),
                    minRatio
            );
        }
    }

    public DiskSpaceSnapshot getSnapshot() {
        long now = System.currentTimeMillis();
        long cacheTtlMs = properties.getStorage().getDiskCheckCacheMs();
        DiskSpaceSnapshot current = cachedSnapshot.get();
        if (current != null && cacheTtlMs > 0 && (now - current.checkedAtMillis()) < cacheTtlMs) {
            return current;
        }
        DiskSpaceSnapshot updated = snapshotSupplier.get();
        cachedSnapshot.set(updated);
        return updated;
    }

    public void setSnapshotSupplier(Supplier<DiskSpaceSnapshot> customSupplier) {
        this.snapshotSupplier = customSupplier != null ? customSupplier : this::readPhysicalDiskSpace;
        cachedSnapshot.set(null);
    }

    public void resetSnapshotSupplier() {
        this.snapshotSupplier = this::readPhysicalDiskSpace;
        cachedSnapshot.set(null);
    }

    private DiskSpaceSnapshot readPhysicalDiskSpace() {
        File target = baseDirPath.toFile();
        while (target != null && !target.exists()) {
            target = target.getParentFile();
        }
        if (target == null) {
            target = new File(".");
        }
        long total = target.getTotalSpace();
        long usable = target.getUsableSpace();
        double ratio = total > 0 ? (double) usable / (double) total : 1.0;
        return new DiskSpaceSnapshot(total, usable, ratio, System.currentTimeMillis());
    }
}
