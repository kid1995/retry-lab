package de.elpa.lab.retry;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import de.elpa.lab.retry.downstream.DownstreamAdapter;
import de.elpa.lab.retry.stats.CallStats;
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
 * Proves the native Feign Retryer.Default timing formula (Approach B, ELPA4-159)
 * with app.retry.enabled=true (the default — no "no-retry" profile active):
 *
 *   T        = 500ms (Feign connectTimeout + readTimeout on localhost ≈ readTimeout only, no TCP latency)
 *   backoff  = period × 1.5^(attempt-1), capped at maxPeriod — period=100ms, maxPeriod=1000ms, attempts=3
 *              → 150ms (attempt 2) + 225ms (attempt 3) = 375ms
 *              (unlike spring-retry, there is no phantom final backoff — the last failed attempt throws immediately)
 *
 * These are the ACTUAL production values from papierantrag-eingang, not scaled-down lab numbers.
 * See RetryDisabledTimingTest for the app.retry.enabled=false (no-retry profile) baseline.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "app.node-id=test-node",
                "app.retry.enabled=true",
                "app.retry.max-attempts=3",
                "app.retry.delay-ms=100",
                "app.retry.max-period-ms=1000",
                "app.kafka.topic=retry-lab-test",
                "app.kafka.max-poll-interval-ms=30000",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
        })
class RetryFormulaTimingTest {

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

    /**
     * Proves the 375ms backoff formula (period=100, maxPeriod=1000, attempts=3).
     * T ≈ 0 (WireMock returns 503 immediately, no network delay).
     */
    @Test
    void backoffFormula_proves_375ms_when_immediate503() {
        wireMock.stubFor(get("/downstream/response").willReturn(status(503)));

        long start = System.currentTimeMillis();
        assertThatThrownBy(() -> adapter.call("FORMULA-TEST-BACKOFF"))
                .isInstanceOf(RetryableException.class);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(elapsed)
                .as("Native Retryer backoff (150+225=375ms): expected 300-500ms, got %dms", elapsed)
                .isBetween(300L, 500L);

        wireMock.verify(3, getRequestedFor(urlEqualTo("/downstream/response")));
    }

    /**
     * Proves T (Feign read-timeout) contributes per attempt.
     * WireMock delays 2000ms > Feign readTimeout=500ms → RetryableException (timeout) on each attempt.
     * Expected: 3×500ms (timeouts) + 375ms (backoff) ≈ 1875ms.
     */
    @Test
    void timeoutFormula_proves_3T_plus_backoff() {
        wireMock.stubFor(get("/downstream/response")
                .willReturn(ok().withBody("should not arrive").withFixedDelay(2000)));

        long start = System.currentTimeMillis();
        assertThatThrownBy(() -> adapter.call("FORMULA-TEST-TIMEOUT"))
                .isInstanceOf(RetryableException.class);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(elapsed)
                .as("3T+backoff formula: expected 1600-2200ms, got %dms", elapsed)
                .isBetween(1600L, 2200L);

        wireMock.verify(3, getRequestedFor(urlEqualTo("/downstream/response")));
    }

    /**
     * Proves the native Retryer (via FeignRetryErrorDecoder mapping 502/503/504 to
     * RetryableException) recovers from 503 → 503 → 200, with no spring-retry or AOP.
     */
    @Test
    void withRetry_recovers_503_503_200() {
        wireMock.stubFor(get("/downstream/response")
                .inScenario("503-503-200").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(status(503)).willSetStateTo("second"));
        wireMock.stubFor(get("/downstream/response")
                .inScenario("503-503-200").whenScenarioStateIs("second")
                .willReturn(status(503)).willSetStateTo("third"));
        wireMock.stubFor(get("/downstream/response")
                .inScenario("503-503-200").whenScenarioStateIs("third")
                .willReturn(ok().withBody("{\"id\":\"ELPA-test\"}")));

        String result = adapter.call("RECOVERY-TEST");

        assertThat(result).contains("ELPA");
        wireMock.verify(3, getRequestedFor(urlEqualTo("/downstream/response")));
    }

    /**
     * Proves 500 Internal Server Error is NOT retried — FeignRetryErrorDecoder only maps
     * 502/503/504 to RetryableException; 500 falls through to the default decoder.
     */
    @Test
    void withRetry_does_NOT_retry_500_InternalServerError() {
        wireMock.stubFor(get("/downstream/response").willReturn(status(500)));

        assertThatThrownBy(() -> adapter.call("NO-RETRY-500-TEST"))
                .isInstanceOf(FeignException.InternalServerError.class);

        wireMock.verify(1, getRequestedFor(urlEqualTo("/downstream/response")));
    }
}
