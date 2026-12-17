package com.contextfabric.connector.crm;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public class CrmException extends ResponseStatusException {

    public CrmException(HttpStatus status, String reason) {
        super(status, reason);
    }

    static CrmException invalidPage() {
        return new CrmException(HttpStatus.BAD_GATEWAY, "CRM returned an invalid customer changes page");
    }
}
