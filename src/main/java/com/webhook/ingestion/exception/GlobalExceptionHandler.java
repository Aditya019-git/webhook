package com.webhook.ingestion.exception;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Clock;
import java.time.Instant;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private final Clock clock;

    public GlobalExceptionHandler(Clock clock) {
        this.clock = clock;
    }

    @ExceptionHandler(InvalidWebhookPayloadException.class)
    public ResponseEntity<ErrorResponse> handleInvalidPayload(InvalidWebhookPayloadException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ErrorResponse("BAD_REQUEST", ex.getMessage(), HttpStatus.BAD_REQUEST.value(), Instant.now(clock)));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorResponse> handleNotReadable(HttpMessageNotReadableException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ErrorResponse("BAD_REQUEST", "Request body is missing or malformed JSON",
                        HttpStatus.BAD_REQUEST.value(), Instant.now(clock)));
    }

    @ExceptionHandler(PayloadTooLargeException.class)
    public ResponseEntity<ErrorResponse> handlePayloadTooLarge(PayloadTooLargeException ex) {
        return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE)
                .body(new ErrorResponse("PAYLOAD_TOO_LARGE", ex.getMessage(),
                        HttpStatus.PAYLOAD_TOO_LARGE.value(), Instant.now(clock)));
    }

    @ExceptionHandler(InvalidSignatureException.class)
    public ResponseEntity<ErrorResponse> handleInvalidSignature(InvalidSignatureException ex) {
        return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                .body(new ErrorResponse("UNAUTHORIZED", ex.getMessage(),
                        HttpStatus.UNAUTHORIZED.value(), Instant.now(clock)));
    }

    @ExceptionHandler(QueueCapacityExceededException.class)
    public ResponseEntity<ErrorResponse> handleQueueFull(QueueCapacityExceededException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, String.valueOf(ex.getRetryAfterSeconds()))
                .body(new ErrorResponse("SERVICE_UNAVAILABLE", ex.getMessage(),
                        HttpStatus.SERVICE_UNAVAILABLE.value(), Instant.now(clock)));
    }

    @ExceptionHandler(InsufficientDiskSpaceException.class)
    public ResponseEntity<ErrorResponse> handleInsufficientStorage(InsufficientDiskSpaceException ex) {
        return ResponseEntity.status(HttpStatus.INSUFFICIENT_STORAGE)
                .body(new ErrorResponse("INSUFFICIENT_STORAGE", ex.getMessage(),
                        HttpStatus.INSUFFICIENT_STORAGE.value(), Instant.now(clock)));
    }
}
