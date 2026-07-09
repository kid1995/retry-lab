package com.example.retrylab.downstream;

import com.example.retrylab.config.AppProperties;
import com.example.retrylab.stats.CallStats;
import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class DownstreamAdapter {

    private static final Logger log = LoggerFactory.getLogger(DownstreamAdapter.class);

    private final DownstreamClient client;
    private final CallStats stats;
    private final AppProperties props;

    public DownstreamAdapter(DownstreamClient client, CallStats stats, AppProperties props) {
        this.client = client;
        this.stats = stats;
        this.props = props;
    }

    /**
     * Retry (or its absence) is entirely decided by which Retryer bean was wired at
     * startup — see FeignRetryConfiguration + app.retry.enabled. This method itself
     * doesn't know or care whether retry is active; it just makes the call.
     */
    public String call(String scenarioId) {
        stats.recordCall();
        long start = System.currentTimeMillis();
        try {
            String result = client.getResponse();
            log.info("✅ [{}] SUCCESS in {}ms", scenarioId, System.currentTimeMillis() - start);
            stats.recordSuccess();
            return result;
        } catch (FeignException e) {
            long elapsed = System.currentTimeMillis() - start;
            log.error("💥 [{}] FAILED (retry.enabled={}) in {}ms — HTTP {}",
                    scenarioId, props.retry().enabled(), elapsed, e.status());
            stats.recordFinalFailure(elapsed);
            throw e;
        }
    }
}
