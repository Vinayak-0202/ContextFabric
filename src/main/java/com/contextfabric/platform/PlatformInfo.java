package com.contextfabric.platform;

public record PlatformInfo(
        String application,
        String status,
        String architecture
) {}