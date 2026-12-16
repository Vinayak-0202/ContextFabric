package com.contextfabric.customer;

public class CustomerNotFoundException extends RuntimeException {

    public CustomerNotFoundException() {
        super("Source customer not found");
    }
}
