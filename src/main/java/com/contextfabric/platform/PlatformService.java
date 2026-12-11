package com.contextfabric.platform;

import org.springframework.stereotype.Service;

@Service
public class PlatformService {

    public PlatformInfo getInfo() {
        return new PlatformInfo(
                "ContextFabric",
                "BOOTSTRAPPING",
                "MODULAR_MONOLITH"
        );
    }
}