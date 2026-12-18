package com.contextfabric.connector.webhook;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HexFormat;
import java.util.regex.Pattern;

import javax.crypto.Mac;
import javax.crypto.SecretKey;

import org.springframework.stereotype.Component;

@Component
public class WebhookSignatureVerifier {

    private static final long TOLERANCE_SECONDS = 300;
    private static final Pattern EPOCH_SECONDS = Pattern.compile("[0-9]{1,19}");
    private static final String PREFIX = "sha256=";

    private final Clock clock;

    public WebhookSignatureVerifier(Clock clock) {
        this.clock = clock;
    }

    public void verify(SecretKey key, String timestamp, String signature, byte[] rawBody) {
        if (timestamp == null || !EPOCH_SECONDS.matcher(timestamp).matches()
                || signature == null || !signature.startsWith(PREFIX) || signature.length() != PREFIX.length() + 64) {
            throw new InvalidWebhookSignatureException();
        }

        long sentAt;
        byte[] supplied;
        try {
            sentAt = Long.parseLong(timestamp);
            supplied = HexFormat.of().parseHex(signature, PREFIX.length(), signature.length());
        } catch (IllegalArgumentException failure) {
            throw new InvalidWebhookSignatureException();
        }

        long now = clock.instant().getEpochSecond();
        if (sentAt < now - TOLERANCE_SECONDS || sentAt > now + TOLERANCE_SECONDS) {
            throw new InvalidWebhookSignatureException();
        }

        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            mac.update((timestamp + ".").getBytes(StandardCharsets.UTF_8));
            if (!MessageDigest.isEqual(mac.doFinal(rawBody), supplied)) {
                throw new InvalidWebhookSignatureException();
            }
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Could not initialize webhook authentication", failure);
        }
    }
}
