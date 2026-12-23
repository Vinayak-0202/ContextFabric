package com.contextfabric.reconciliation;

public record Discrepancy(String externalEventId, DiscrepancyType type) {}
