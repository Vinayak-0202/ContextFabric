package com.contextfabric.connector.webhook;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import javax.crypto.spec.SecretKeySpec;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookSignatureVerifierTests {

    @Test
    void matchesIndependentHmacSha256VectorForExactWireBytes() {
        var verifier = new WebhookSignatureVerifier(Clock.fixed(Instant.ofEpochSecond(1800000000L), ZoneOffset.UTC));
        var key = new SecretKeySpec("public-test-key".getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        // Independent Node.js HMAC of the UTF-8 bytes of "1800000000.hello world" (no newline).
        String signature = "sha256=4165957fa8532a88cf96bc16bbaef74568e595fa0abf0548f0650ed32a12bfb4";
        verifier.verify(key, "1800000000", signature, "hello world".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> verifier.verify(key, "1800000000", signature,
                "hello world\n".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(InvalidWebhookSignatureException.class);
    }
}
