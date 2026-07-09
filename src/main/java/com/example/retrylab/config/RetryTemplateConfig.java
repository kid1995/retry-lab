package com.example.retrylab.config;

import com.example.retrylab.stats.CallStats;
import feign.FeignException;
import feign.RetryableException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

import java.util.Map;

@Configuration
public class RetryTemplateConfig {

    @Bean
    RetryTemplate retryTemplate(AppProperties props, CallStats stats) {
        // Only retry transient errors: gateway/proxy issues + I/O timeouts.
        // 500 InternalServerError is intentionally excluded — retrying logic bugs wastes attempts.
        SimpleRetryPolicy policy = new SimpleRetryPolicy(
                props.retry().maxAttempts(),
                Map.of(
                        FeignException.ServiceUnavailable.class, true,  // 503
                        FeignException.BadGateway.class, true,           // 502
                        FeignException.GatewayTimeout.class, true,       // 504
                        RetryableException.class, true                   // I/O timeout
                ),
                true,   // traverseCauses — unwrap exception chain
                false   // defaultValue — don't retry unknown exceptions
        );

        // NOTE: Use ExponentialRandomBackOffPolicy in production to prevent synchronized retry waves
        // from multiple Kafka consumer threads. Plain ExponentialBackOffPolicy used here so the
        // lab formula (100+200 = 300ms backoff) is deterministic and matches what is taught.
        ExponentialBackOffPolicy backoff = new ExponentialBackOffPolicy();
        backoff.setInitialInterval(props.retry().delayMs());
        backoff.setMultiplier(props.retry().multiplier());

        RetryTemplate template = new RetryTemplate();
        template.setRetryPolicy(policy);
        template.setBackOffPolicy(backoff);
        template.registerListener(new RetryListener() {
            @Override
            public <T, E extends Throwable> void onError(RetryContext ctx, RetryCallback<T, E> cb, Throwable t) {
                stats.recordRetryAttempt();
            }
        });
        return template;
    }
}
