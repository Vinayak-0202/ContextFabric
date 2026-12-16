package com.contextfabric.identity;

public class IdentityConflictException extends RuntimeException {

    public IdentityConflictException() {
        super("Source customer already belongs to another canonical customer");
    }
}
