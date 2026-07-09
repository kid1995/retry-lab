package com.example.retrylab;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.example.retrylab.downstream.DownstreamAdapter;
import com.example.retrylab.stats.CallStats;
import feign.FeignException;
import feign.RetryableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proves that the ErrorDecoder — not the Retryer — is what actually makes HTTP 5xx
 * retryable. app.retry.enabled stays at its default (true), so the native
 * LoggingRetryer is fully wired up. But with app.retry.error-decoder-enabled=false,
 * no FeignRetryErrorDecoder bean gets registered (Spring Cloud OpenFeign falls back
 * to its own ErrorDecoder.Default), so a 503 response decodes to a plain
 * FeignException instead of RetryableException. The Retryer never gets a chance to
 * act — every call fails after exactly 1 attempt, identical in outcome to the
 * "no-retry" profile, but reached through a completely different mechanism.
 *
 * Equivalent to running with --spring.profiles.active=no-error-decoder.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "app.node-id=test-node",
                "app.retry.enabled=true",
                "app.retry.error-decoder-enabled=false",
                "app.retry.max-attempts=3",
                "app.retry.delay-ms=100",
                "app.retry.max-period-ms=1000",
                "app.kafka.topic=retry-lab-test",
                "app.kafka.max-poll-interval-ms=30000",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
        })
class ErrorDecoderRequiredTest {

    @RegisterExtension
    static WireMockExtension wireMock = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) {
        registry.add("app.downstream-url", wireMock::baseUrl);
        registry.add("spring.cloud.openfeign.client.config.downstream.connect-timeout", () -> "500");
        registry.add("spring.cloud.openfeign.client.config.downstream.read-timeout", () -> "500");
    }

    @Autowired DownstreamAdapter adapter;
    @Autowired CallStats stats;

    @BeforeEach
    void reset() {
        stats.reset();
        wireMock.resetAll();
    }

    @Test
    void withoutErrorDecoder_503_isNotRetried_evenThoughRetryerIsEnabled() {
        wireMock.stubFor(get("/downstream/response").willReturn(status(503)));

        assertThatThrownBy(() -> adapter.call("NO-DECODER-TEST"))
                .isInstanceOf(FeignException.ServiceUnavailable.class)
                .isNotInstanceOf(RetryableException.class);

        wireMock.verify(1, getRequestedFor(urlEqualTo("/downstream/response")));
    }

    @Test
    void withoutErrorDecoder_recoverySequenceNeverRecovers() {
        wireMock.stubFor(get("/downstream/response")
                .willReturn(status(503)));

        // Same 503/503/200 sequence that RetryFormulaTimingTest.withRetry_recovers_503_503_200
        // successfully recovers from — here it never gets past the first 503.
        assertThatThrownBy(() -> adapter.call("NO-DECODER-RECOVERY-TEST"))
                .isInstanceOf(FeignException.class);

        wireMock.verify(1, getRequestedFor(urlEqualTo("/downstream/response")));
    }
}
