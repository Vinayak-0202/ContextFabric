package com.contextfabric.processing;

final class RetryPolicy {

    static final int MAX_ATTEMPTS = 3;
    static final int BACKOFF_STEP_SECONDS = 5;

    private RetryPolicy() {}
}
