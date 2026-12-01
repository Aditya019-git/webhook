package com.webhook.ingestion.storage;

import java.time.Instant;
import java.util.Objects;

public record WebhookEvent(
        String idempotencyKey,
        byte[] payloadBytes,
        Instant receivedAt
) {
    public WebhookEvent {
        Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        Objects.requireNonNull(payloadBytes, "payloadBytes must not be null");
        Objects.requireNonNull(receivedAt, "receivedAt must not be null");
    }
}
