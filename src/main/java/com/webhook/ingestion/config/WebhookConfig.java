package com.webhook.ingestion.config;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

@Configuration
public class WebhookConfig {

    @Bean
    public Clock systemClock() {
        return Clock.systemUTC();
    }

    @Bean
    public Cache<String, Instant> idempotencyL1Cache(WebhookProperties properties, MeterRegistry meterRegistry) {
        WebhookProperties.Idempotency props = properties.getIdempotency();
        Cache<String, Instant> cache = Caffeine.newBuilder()
                .maximumSize(props.getL1MaxSize())
                .expireAfterWrite(Duration.ofMinutes(props.getL1TtlMinutes()))
                .recordStats()
                .build();

        Gauge.builder("webhook.idempotency.l1.size", cache, Cache::estimatedSize)
                .description("Estimated number of hot keys in L1 Caffeine cache (Rust equiv: moka)")
                .register(meterRegistry);

        Gauge.builder("webhook.idempotency.l1.hit.rate", cache, c -> c.stats().hitRate())
                .description("Hit rate of L1 Caffeine cache")
                .register(meterRegistry);

        return cache;
    }
}
