package com.contextfabric.ingestion;

public record IngestionResult(EventReceipt receipt, boolean created) {}
