package com.example.retrylab.downstream;

import com.example.retrylab.config.AppProperties;
import com.example.retrylab.stats.CallStats;
import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.stereotype.Component;

@Component
public class DownstreamAdapter {

    private static final Logger log = LoggerFactory.getLogger(DownstreamAdapter.class);

    private final DownstreamClient client;
    private final RetryTemplate retryTemplate;
    private final CallStats stats;
    private final AppProperties props;

    public DownstreamAdapter(DownstreamClient client, RetryTemplate retryTemplate,
                             CallStats stats, AppProperties props) {
        this.client = client;
        this.retryTemplate = retryTemplate;
        this.stats = stats;
        this.props = props;
    }

    public String callWithRetry(String scenarioId) {
        long wallStart = System.currentTimeMillis();
        stats.recordCall();
        try {
            return retryTemplate.execute(ctx -> {
                int attempt = ctx.getRetryCount() + 1;
                log.info("▶ [{}] Attempt {}/{}", scenarioId, attempt, props.retry().maxAttempts());
                long attemptStart = System.currentTimeMillis();
                try {
                    String result = client.getResponse();
                    long elapsed = System.currentTimeMillis() - attemptStart;
                    log.info("✅ [{}] Attempt {} SUCCESS in {}ms", scenarioId, attempt, elapsed);
                    stats.recordSuccess();
                    return result;
                } catch (FeignException e) {
                    long elapsed = System.currentTimeMillis() - attemptStart;
                    log.warn("❌ [{}] Attempt {} FAILED — HTTP {} in {}ms", scenarioId, attempt, e.status(), elapsed);
                    throw e;
                }
            });
        } catch (Exception e) {
            long total = System.currentTimeMillis() - wallStart;
            log.error("💥 [{}] ALL {} ATTEMPTS EXHAUSTED in {}ms — {}",
                    scenarioId, props.retry().maxAttempts(), total, e.getMessage());
            stats.recordFinalFailure(total);
            throw new RuntimeException("Downstream unavailable: " + e.getMessage(), e);
        } finally {
            long total = System.currentTimeMillis() - wallStart;
            log.info("⏱  [{}] Total wall-time: {}ms", scenarioId, total);
        }
    }

    public String callWithoutRetry(String scenarioId) {
        log.info("▶ [{}] Single attempt — NO retry (OpenFeign default behavior)", scenarioId);
        stats.recordCall();
        long start = System.currentTimeMillis();
        try {
            String result = client.getResponse();
            log.info("✅ [{}] SUCCESS in {}ms", scenarioId, System.currentTimeMillis() - start);
            stats.recordSuccess();
            return result;
        } catch (FeignException e) {
            long elapsed = System.currentTimeMillis() - start;
            log.error("❌ [{}] FAILED immediately — HTTP {} in {}ms — no retry attempted",
                    scenarioId, e.status(), elapsed);
            stats.recordFinalFailure(elapsed);
            throw e;
        }
    }
}
