package com.contextfabric.connector.ratelimit;

public class ProviderRateLimitException extends RuntimeException {

    private final RateLimitDecision decision;
    private final boolean providerRejected;

    public ProviderRateLimitException(RateLimitDecision decision, boolean providerRejected) {
        super("The provider account is temporarily rate limited.");
        this.decision = decision;
        this.providerRejected = providerRejected;
    }

    public RateLimitDecision decision() {
        return decision;
    }

    public boolean providerRejected() {
        return providerRejected;
    }
}
