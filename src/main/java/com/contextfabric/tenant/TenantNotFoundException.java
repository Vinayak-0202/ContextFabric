package com.contextfabric.tenant;

public class TenantNotFoundException extends RuntimeException {

	public TenantNotFoundException() {
		this(null);
	}

	public TenantNotFoundException(Throwable cause) {
		super("Tenant not found", cause);
	}
}
