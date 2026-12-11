package com.contextfabric.source;

public class TenantNotFoundException extends RuntimeException {

	public TenantNotFoundException(Throwable cause) {
		super("Tenant not found", cause);
	}
}
