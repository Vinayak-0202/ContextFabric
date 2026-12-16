package com.contextfabric.identity;

public class CanonicalCustomerNotFoundException extends RuntimeException {

    public CanonicalCustomerNotFoundException() {
        super("Canonical customer not found");
    }
}
