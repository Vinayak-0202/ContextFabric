package com.contextfabric.connector.webhook;

class InvalidWebhookSignatureException extends RuntimeException {

    InvalidWebhookSignatureException() {
        super("Webhook authentication failed");
    }
}
