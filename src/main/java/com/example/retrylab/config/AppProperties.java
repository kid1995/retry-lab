package com.example.retrylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app")
public record AppProperties(
        String nodeId,
        String downstreamUrl,
        Retry retry,
        Kafka kafka
) {
    public record Retry(int maxAttempts, long delayMs, double multiplier) {}
    public record Kafka(String topic, long maxPollIntervalMs) {}
}
