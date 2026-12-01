package com.webhook.ingestion.idempotency;

import com.webhook.ingestion.config.WebhookProperties;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Multi-node distributed L2 Idempotency Store powered by Lettuce async Redis client
 * (Rust equivalent: fred / redis-rs).
 *
 * Activates when {@code webhook.idempotency.store-type=redis}.
 * Uses atomic {@code SET webhook:idem:<fingerprintHex> 1 NX PX <ttlMs>} so stateless nodes
 * behind a load balancer share exact 24-hour deduplication state with native Redis key expiry.
 */
@Component
@ConditionalOnProperty(name = "webhook.idempotency.store-type", havingValue = "redis")
public class RedisIdempotencyStore implements IdempotencyStore {

    private static final Logger log = LoggerFactory.getLogger(RedisIdempotencyStore.class);
    private static final HexFormat HEX = HexFormat.of();

    private final WebhookProperties properties;
    private final AtomicBoolean connected = new AtomicBoolean(false);

    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> connection;
    private RedisCommands<String, String> commands;
    private String keyPrefix;

    public RedisIdempotencyStore(WebhookProperties properties) {
        this.properties = properties;
    }

    @PostConstruct
    public void init() {
        WebhookProperties.Redis cfg = properties.getIdempotency().getRedis();
        this.keyPrefix = cfg.getKeyPrefix();
        RedisURI uri = RedisURI.create(cfg.getUri());
        uri.setTimeout(Duration.ofMillis(cfg.getCommandTimeoutMs()));

        this.redisClient = RedisClient.create(uri);
        this.connection = redisClient.connect();
        this.commands = connection.sync();
        this.connected.set(true);
        log.info("Connected Lettuce Redis L2 Idempotency Store (prefix='{}')", keyPrefix);
    }

    @Override
    public String storeName() {
        return "redis";
    }

    @Override
    public boolean isDistributed() {
        return true;
    }

    @Override
    public boolean putIfAbsent(byte[] fingerprint16, long nowEpochMs, long expiresAtMs) {
        long ttlMs = Math.max(1_000L, expiresAtMs - nowEpochMs);
        String redisKey = keyPrefix + HEX.formatHex(fingerprint16);
        String result = commands.set(redisKey, "1", SetArgs.Builder.nx().px(ttlMs));
        return "OK".equalsIgnoreCase(result);
    }

    @Override
    public void putDirect(byte[] fingerprint16, long expiresAtMs) {
        long ttlMs = Math.max(1_000L, expiresAtMs - System.currentTimeMillis());
        String redisKey = keyPrefix + HEX.formatHex(fingerprint16);
        commands.set(redisKey, "1", SetArgs.Builder.px(ttlMs));
    }

    @Override
    public void delete(byte[] fingerprint16) {
        if (!connected.get()) {
            return;
        }
        try {
            commands.del(keyPrefix + HEX.formatHex(fingerprint16));
        } catch (Exception ex) {
            log.warn("Failed to rollback key in Redis: {}", ex.getMessage());
        }
    }

    @Override
    public long purgeExpired(long nowEpochMs) {
        // Redis handles key expiry natively via PX TTL
        return 0L;
    }

    @Override
    public long estimatedKeyCount() {
        if (!connected.get()) {
            return -1L;
        }
        try {
            Long dbSize = commands.dbsize();
            return dbSize != null ? dbSize : 0L;
        } catch (Exception ex) {
            return -1L;
        }
    }

    @Override
    public boolean isHealthy() {
        if (!connected.get() || commands == null) {
            return false;
        }
        try {
            return "PONG".equalsIgnoreCase(commands.ping());
        } catch (Exception ex) {
            return false;
        }
    }

    @PreDestroy
    public void close() {
        if (connected.compareAndSet(true, false)) {
            if (connection != null) {
                connection.close();
            }
            if (redisClient != null) {
                redisClient.shutdown();
            }
            log.info("Closed Lettuce Redis L2 Idempotency Store");
        }
    }
}
