package com.webhook.ingestion.controller;

import com.webhook.ingestion.service.WebhookIngestionService;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/webhooks")
public class WebhookController {

    private final WebhookIngestionService ingestionService;

    public WebhookController(WebhookIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping(
            consumes = {MediaType.APPLICATION_JSON_VALUE, MediaType.APPLICATION_OCTET_STREAM_VALUE, "*/*"},
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<WebhookIngestionService.IngestionResult> ingestWebhook(
            @RequestBody(required = false) byte[] rawPayload,
            @RequestHeader(value = "X-Idempotency-Key", required = false) String idempotencyKeyHeader,
            @RequestHeader(value = "X-Hub-Signature-256", required = false) String signatureHeader) {

        WebhookIngestionService.IngestionResult result =
                ingestionService.ingest(rawPayload, idempotencyKeyHeader, signatureHeader);

        return ResponseEntity.ok()
                .header("X-Webhook-Duplicate", String.valueOf(result.duplicate()))
                .header("X-Idempotency-Key", result.idempotencyKey())
                .body(result);
    }
}
