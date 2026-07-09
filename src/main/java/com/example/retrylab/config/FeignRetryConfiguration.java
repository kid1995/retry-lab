package com.example.retrylab.config;

import com.example.retrylab.stats.CallStats;
import feign.Retryer;
import feign.codec.ErrorDecoder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashSet;
import java.util.Set;

/**
 * Native OpenFeign Retryer + custom ErrorDecoder instead of spring-retry.
 * No AOP proxy, no extra dependency.
 * <p>
 * There is a single global {@code Retryer} bean, matching how a real deployment would
 * typically configure it (one config-driven retry policy, not a per-call switch).
 * Which variant wins is decided at startup by {@code app.retry.enabled}
 * (default true), settable via the {@code no-retry} Spring profile to
 * reproduce the pre-fix baseline without touching any Java code.
 * <p>
 * The {@code ErrorDecoder} is the other half of the fix and is independently
 * gated by {@code app.retry.error-decoder-enabled} (default true, see the
 * {@code no-error-decoder} profile). Without it, HTTP 5xx responses decode to a
 * plain {@code FeignException} — the {@code Retryer}, even when enabled, never
 * sees them, because it only intercepts {@code RetryableException}. Disabling
 * just the decoder (while leaving the Retryer enabled) proves that fact.
 */
@Configuration
public class FeignRetryConfiguration {

    @Bean
    @ConditionalOnProperty(name = "app.retry.enabled", havingValue = "true", matchIfMissing = true)
    public Retryer feignRetryer(AppProperties props, CallStats stats) {
        return new LoggingRetryer(
                props.retry().delayMs(),
                props.retry().maxPeriodMs(),
                props.retry().maxAttempts(),
                stats);
    }

    @Bean
    @ConditionalOnProperty(name = "app.retry.enabled", havingValue = "false")
    public Retryer noRetryRetryer() {
        return Retryer.NEVER_RETRY;
    }

    /**
     * Only registered when app.retry.error-decoder-enabled=true (default). When absent,
     * Spring Cloud OpenFeign falls back to its own auto-configured ErrorDecoder.Default
     * automatically — no explicit "off" bean needed here.
     */
    @Bean
    @ConditionalOnProperty(name = "app.retry.error-decoder-enabled", havingValue = "true", matchIfMissing = true)
    public ErrorDecoder feignErrorDecoder(AppProperties props) {
        Set<Integer> retryableStatuses = new HashSet<>(props.retry().retryableStatuses());
        return new FeignRetryErrorDecoder(retryableStatuses);
    }
}
