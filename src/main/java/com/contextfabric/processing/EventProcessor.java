package com.contextfabric.processing;

import org.springframework.stereotype.Component;

public interface EventProcessor {

    void process(ClaimedEvent event);
}

@Component
class SyntheticEventProcessor implements EventProcessor {

    @Override
    public void process(ClaimedEvent event) {
        // This processor acknowledges the event without applying business changes.
    }
}
