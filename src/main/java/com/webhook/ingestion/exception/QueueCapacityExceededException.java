package com.webhook.ingestion.exception;

public class QueueCapacityExceededException extends RuntimeException {
    private final int retryAfterSeconds;

    public QueueCapacityExceededException(String message, int retryAfterSeconds) {
        super(message);
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public int getRetryAfterSeconds() {
        return retryAfterSeconds;
    }
}
