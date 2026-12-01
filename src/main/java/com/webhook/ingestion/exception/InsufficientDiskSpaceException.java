package com.webhook.ingestion.exception;

public class InsufficientDiskSpaceException extends RuntimeException {
    private final double freeSpaceRatio;
    private final double requiredRatio;

    public InsufficientDiskSpaceException(String message, double freeSpaceRatio, double requiredRatio) {
        super(message);
        this.freeSpaceRatio = freeSpaceRatio;
        this.requiredRatio = requiredRatio;
    }

    public double getFreeSpaceRatio() {
        return freeSpaceRatio;
    }

    public double getRequiredRatio() {
        return requiredRatio;
    }
}
