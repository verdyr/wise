package com.wise.eventstream;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("topic")
public record Topics(String from, String to) {
    public Topics {
        if (from == null || from.isBlank() || to == null || to.isBlank()) {
            throw new IllegalArgumentException("topic.from and topic.to must both be set");
        }
        if (from.equals(to)) {
            throw new IllegalArgumentException("topic.from and topic.to must differ to avoid a feedback loop");
        }
    }
}
