package com.webhook.ingestion.service;

import com.webhook.ingestion.config.WebhookProperties;
import com.webhook.ingestion.exception.InvalidSignatureException;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Constant-time HMAC-SHA256 webhook signature verifier (Rust equivalent: ring::hmac + subtle::ConstantTimeEq).
 */
@Service
public class HmacVerificationService {

    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();

    private final WebhookProperties properties;

    public HmacVerificationService(WebhookProperties properties) {
        this.properties = properties;
    }

    public void verifySignature(byte[] payloadBytes, String signatureHeader) {
        WebhookProperties.Hmac hmacProps = properties.getSecurity().getHmac();
        if (!hmacProps.isEnabled()) {
            return;
        }

        if (signatureHeader == null || signatureHeader.isBlank()) {
            throw new InvalidSignatureException("Missing required signature header: " + hmacProps.getHeaderName());
        }

        String trimmed = signatureHeader.trim();
        String prefix = hmacProps.getSignaturePrefix();
        String hexSignature = trimmed;
        if (prefix != null && !prefix.isEmpty()) {
            if (trimmed.regionMatches(true, 0, prefix, 0, prefix.length())) {
                hexSignature = trimmed.substring(prefix.length()).trim();
            } else {
                throw new InvalidSignatureException("Invalid signature format: expected prefix '" + prefix + "'");
            }
        }

        byte[] providedSignatureBytes;
        try {
            providedSignatureBytes = HEX.parseHex(hexSignature);
        } catch (IllegalArgumentException ex) {
            throw new InvalidSignatureException("Malformed hexadecimal HMAC-SHA256 signature");
        }

        byte[] expectedSignatureBytes = computeHmacSha256(
                payloadBytes != null ? payloadBytes : new byte[0],
                hmacProps.getSecret()
        );

        if (!MessageDigest.isEqual(expectedSignatureBytes, providedSignatureBytes)) {
            throw new InvalidSignatureException("HMAC-SHA256 signature verification failed");
        }
    }

    public String computeSignatureHeader(byte[] payloadBytes) {
        WebhookProperties.Hmac hmacProps = properties.getSecurity().getHmac();
        byte[] macBytes = computeHmacSha256(payloadBytes, hmacProps.getSecret());
        String prefix = hmacProps.getSignaturePrefix() != null ? hmacProps.getSignaturePrefix() : "";
        return prefix + HEX.formatHex(macBytes);
    }

    private byte[] computeHmacSha256(byte[] payloadBytes, String secret) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256);
            SecretKeySpec keySpec = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_SHA256);
            mac.init(keySpec);
            return mac.doFinal(payloadBytes);
        } catch (NoSuchAlgorithmException | InvalidKeyException ex) {
            throw new IllegalStateException("Failed to initialize HmacSHA256 Mac instance", ex);
        }
    }
}
