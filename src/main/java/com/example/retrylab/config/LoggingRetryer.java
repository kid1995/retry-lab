package com.example.retrylab.config;

import com.example.retrylab.stats.CallStats;
import feign.RetryableException;
import feign.Retryer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wraps Feign's native {@link Retryer.Default} to keep the lab's attempt
 * logging/stats that used to live in spring-retry's RetryListener.
 */
public class LoggingRetryer extends Retryer.Default {

    private static final Logger log = LoggerFactory.getLogger(LoggingRetryer.class);

    private final long period;
    private final long maxPeriod;
    private final int maxAttempts;
    private final CallStats stats;
    private int attempt = 1;

    public LoggingRetryer(long period, long maxPeriod, int maxAttempts, CallStats stats) {
        super(period, maxPeriod, maxAttempts);
        this.period = period;
        this.maxPeriod = maxPeriod;
        this.maxAttempts = maxAttempts;
        this.stats = stats;
    }

    @Override
    public void continueOrPropagate(RetryableException e) {
        log.warn("❌ Attempt {}/{} failed with transient error: [{}] {}",
                attempt, maxAttempts, e.status(), e.getMessage());
        stats.recordRetryAttempt();
        attempt++;
        super.continueOrPropagate(e);
        log.info("▶ Scheduled retry attempt {}/{}", attempt, maxAttempts);
    }

    @Override
    public Retryer clone() {
        return new LoggingRetryer(period, maxPeriod, maxAttempts, stats);
    }
}
