package com.example.retrylab;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.example.retrylab.downstream.DownstreamAdapter;
import com.example.retrylab.stats.CallStats;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proves the pre-fix baseline: with app.retry.enabled=false (equivalent to
 * running with --spring.profiles.active=no-retry), FeignRetryConfiguration wires
 * Retryer.NEVER_RETRY instead of the native LoggingRetryer — a 503 fails after
 * exactly 1 attempt, no matter how many times it's configured to fail.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "app.node-id=test-node",
                "app.retry.enabled=false",
                "app.retry.max-attempts=3",
                "app.retry.delay-ms=100",
                "app.retry.max-period-ms=1000",
                "app.kafka.topic=retry-lab-test",
                "app.kafka.max-poll-interval-ms=30000",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
        })
class RetryDisabledTimingTest {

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
    void withoutRetry_fails_immediately_on_503() {
        wireMock.stubFor(get("/downstream/response").willReturn(status(503)));

        assertThatThrownBy(() -> adapter.call("NO-RETRY-TEST"))
                .isInstanceOf(RetryableException.class);

        wireMock.verify(1, getRequestedFor(urlEqualTo("/downstream/response")));
    }
}
