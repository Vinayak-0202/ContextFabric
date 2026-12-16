package com.contextfabric.customer;

import com.contextfabric.processing.InvalidBusinessEventException;

public class InvalidCustomerEventException extends InvalidBusinessEventException {

    public InvalidCustomerEventException(String message) {
        super(message);
    }
}
