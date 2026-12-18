package com.contextfabric.connector.crm;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public class CrmException extends ResponseStatusException {

    private final String retryAfter;

    public CrmException(HttpStatus status, String reason) {
        this(status, reason, null);
    }

    CrmException(HttpStatus status, String reason, String retryAfter) {
        super(status, reason);
        this.retryAfter = retryAfter;
    }

    public String retryAfter() {
        return retryAfter;
    }

    static CrmException invalidPage() {
        return new CrmException(HttpStatus.BAD_GATEWAY, "CRM returned an invalid customer changes page");
    }
}
