package com.example.retrylab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "app")
public record AppProperties(
        String nodeId,
        String downstreamUrl,
        Retry retry,
        Kafka kafka
) {
    public record Retry(
            boolean enabled,
            boolean errorDecoderEnabled,
            int maxAttempts,
            long delayMs,
            long maxPeriodMs,
            List<Integer> retryableStatuses,
            long formulaTimeoutMs
    ) {}
    public record Kafka(String topic, long maxPollIntervalMs) {}
}
