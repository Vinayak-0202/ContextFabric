package com.contextfabric.connector.connection;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** A permanent connector failure until an operator fixes the binding or access. */
public class ConnectorAccessException extends ResponseStatusException {

    private final String errorCode;

    public ConnectorAccessException(HttpStatus status, String errorCode, String reason) {
        super(status, reason);
        this.errorCode = errorCode;
    }

    public String errorCode() {
        return errorCode;
    }

    public static ConnectorAccessException denied() {
        return new ConnectorAccessException(HttpStatus.FORBIDDEN, "ACCOUNT_NOT_AUTHORIZED",
                "Provider account is not authorized for this tenant");
    }
}
