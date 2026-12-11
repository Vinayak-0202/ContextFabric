package com.contextfabric.source;

public class SourceNotFoundException extends RuntimeException {

	public SourceNotFoundException() {
		super("Source not found for this tenant");
	}

}
