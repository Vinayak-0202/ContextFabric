package com.contextfabric.customer;

public record CustomerSnapshot(
        String externalCustomerId,
        String name,
        String email,
        long sourceVersion
) {}
