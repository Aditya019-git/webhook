package com.webhook.ingestion.service;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.InvalidWebhookPayloadException;
import com.webhook.ingestion.exception.PayloadTooLargeException;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Zero-DOM streaming JSON validator and key extractor using Jackson's JsonParser
 * (Rust equivalent: simd-json / serde_json zero-copy slice).
 *
 * Avoids allocating full Jackson JsonNode object trees on the JVM heap at 60 MB/s ingress,
 * significantly reducing GC allocation rate and pause pressure.
 */
@Component
public class WebhookPayloadParser {

    public record ParsedWebhook(
            String idempotencyKey,
            byte[] normalizedNdjsonBytes
    ) {
    }

    private final JsonFactory jsonFactory;
    private final WebhookProperties properties;

    public WebhookPayloadParser(WebhookProperties properties) {
        this.jsonFactory = new JsonFactory();
        this.properties = properties;
    }

    public ParsedWebhook parseAndValidate(byte[] rawBody, String headerIdempotencyKey) {
        if (rawBody == null || rawBody.length == 0) {
            throw new InvalidWebhookPayloadException("Webhook request body must not be empty");
        }

        long maxBytes = properties.getMaxPayloadSizeBytes();
        if (maxBytes > 0 && rawBody.length > maxBytes) {
            throw new PayloadTooLargeException(
                    String.format("Webhook payload size (%d bytes) exceeds maximum limit of %d bytes",
                            rawBody.length, maxBytes)
            );
        }

        boolean needFallbackKey = headerIdempotencyKey == null || headerIdempotencyKey.isBlank();
        String fallbackField = properties.getIdempotency().getFallbackJsonField();
        String extractedFallbackKey = null;

        // Single-pass streaming parse: validates full JSON syntax and extracts top-level fallback key without building a DOM
        try (JsonParser parser = jsonFactory.createParser(rawBody)) {
            JsonToken rootToken = parser.nextToken();
            if (rootToken != JsonToken.START_OBJECT && rootToken != JsonToken.START_ARRAY) {
                throw new InvalidWebhookPayloadException("Webhook payload must be a valid JSON object or array");
            }

            if (rootToken == JsonToken.START_OBJECT) {
                int depth = 1;
                while (depth > 0) {
                    JsonToken token = parser.nextToken();
                    if (token == null) {
                        throw new InvalidWebhookPayloadException("Unexpected end of JSON object");
                    }
                    if (token == JsonToken.START_OBJECT || token == JsonToken.START_ARRAY) {
                        depth++;
                    } else if (token == JsonToken.END_OBJECT || token == JsonToken.END_ARRAY) {
                        depth--;
                    } else if (depth == 1 && token == JsonToken.FIELD_NAME && needFallbackKey && extractedFallbackKey == null) {
                        String fieldName = parser.currentName();
                        if (fallbackField.equals(fieldName)) {
                            JsonToken valToken = parser.nextToken();
                            if (valToken != null && valToken.isScalarValue() && valToken != JsonToken.VALUE_NULL) {
                                extractedFallbackKey = parser.getValueAsString();
                            } else if (valToken == JsonToken.START_OBJECT || valToken == JsonToken.START_ARRAY) {
                                depth++;
                            }
                        }
                    }
                }
            } else {
                // Validate full JSON array syntax
                parser.skipChildren();
            }

            // Ensure no trailing garbage tokens after root JSON value
            if (parser.nextToken() != null) {
                throw new InvalidWebhookPayloadException("Unexpected trailing content after JSON root value");
            }
        } catch (IOException ex) {
            throw new InvalidWebhookPayloadException("Invalid JSON payload: " + ex.getMessage(), ex);
        }

        String resolvedKey = !needFallbackKey
                ? headerIdempotencyKey.trim()
                : (extractedFallbackKey != null ? extractedFallbackKey.trim() : null);

        if (resolvedKey == null || resolvedKey.isBlank()) {
            throw new InvalidWebhookPayloadException(
                    String.format("Missing idempotency key: provide '%s' HTTP header or '%s' field in JSON body",
                            properties.getIdempotency().getHeaderName(),
                            fallbackField)
            );
        }

        int maxKeyLength = properties.getIdempotency().getMaxKeyLength();
        if (resolvedKey.length() > maxKeyLength) {
            throw new InvalidWebhookPayloadException(
                    String.format("Idempotency key length (%d) exceeds maximum allowed length of %d characters",
                            resolvedKey.length(), maxKeyLength)
            );
        }

        byte[] singleLineBytes = compactToSingleLineNdjson(rawBody);
        return new ParsedWebhook(resolvedKey, singleLineBytes);
    }

    /**
     * Zero-copy fast path if payload already contains no raw CR/LF bytes.
     * Otherwise strips insignificant whitespace outside JSON string literals in a single linear byte scan.
     */
    private static byte[] compactToSingleLineNdjson(byte[] rawBody) {
        boolean hasLineBreak = false;
        for (byte b : rawBody) {
            if (b == '\n' || b == '\r') {
                hasLineBreak = true;
                break;
            }
        }
        if (!hasLineBreak) {
            return rawBody;
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream(rawBody.length);
        boolean inString = false;
        boolean escaped = false;

        for (byte b : rawBody) {
            if (inString) {
                out.write(b);
                if (escaped) {
                    escaped = false;
                } else if (b == '\\') {
                    escaped = true;
                } else if (b == '"') {
                    inString = false;
                }
            } else {
                if (b == '"') {
                    inString = true;
                    out.write(b);
                } else if (b != ' ' && b != '\t' && b != '\r' && b != '\n') {
                    out.write(b);
                }
            }
        }
        return out.toByteArray();
    }
}
