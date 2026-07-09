package de.elpa.lab.retry.config;

import de.elpa.lab.retry.stats.CallStats;
import feign.Retryer;
import feign.codec.ErrorDecoder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Approach B (ELPA4-159, resolved 2026-06-29): native OpenFeign Retryer + custom
 * ErrorDecoder instead of spring-retry. No AOP proxy, no extra dependency.
 * <p>
 * There is a single global {@code Retryer} bean, exactly as in production
 * (papierantrag-eingang has one Helm-tunable retry config, not a per-call switch).
 * Which variant wins is decided at startup by {@code app.retry.enabled}
 * (default true), settable via the {@code no-retry} Spring profile to
 * reproduce the pre-ELPA4-159 baseline without touching any Java code.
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

    @Bean
    public ErrorDecoder feignErrorDecoder() {
        return new FeignRetryErrorDecoder();
    }
}
