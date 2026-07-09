package com.example.retrylab.stats;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class CallStats {

    private final AtomicLong totalCalls = new AtomicLong();
    private final AtomicLong totalRetryAttempts = new AtomicLong();
    private final AtomicLong successes = new AtomicLong();
    private final AtomicLong finalFailures = new AtomicLong();
    private final AtomicLong totalFailedMs = new AtomicLong();
    private final Map<Integer, AtomicLong> statusCounts = new ConcurrentHashMap<>();

    public void recordCall() { totalCalls.incrementAndGet(); }
    public void recordRetryAttempt() { totalRetryAttempts.incrementAndGet(); }
    public void recordSuccess() { successes.incrementAndGet(); }
    public void recordFinalFailure(long elapsedMs) {
        finalFailures.incrementAndGet();
        totalFailedMs.addAndGet(elapsedMs);
    }
    public void recordDownstreamCall(int status) {
        statusCounts.computeIfAbsent(status, s -> new AtomicLong()).incrementAndGet();
    }

    public long getTotalCalls() { return totalCalls.get(); }

    public Map<String, Object> snapshot() {
        Map<String, Object> snap = new LinkedHashMap<>();
        snap.put("total_scenario_calls", totalCalls.get());
        snap.put("total_retry_attempts", totalRetryAttempts.get());
        snap.put("successes", successes.get());
        snap.put("final_failures", finalFailures.get());
        snap.put("avg_failure_ms", finalFailures.get() > 0 ? totalFailedMs.get() / finalFailures.get() : 0);
        Map<String, Long> dist = new LinkedHashMap<>();
        statusCounts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(e -> dist.put("HTTP_" + e.getKey(), e.getValue().get()));
        snap.put("downstream_responses", dist);
        return snap;
    }

    public void reset() {
        totalCalls.set(0);
        totalRetryAttempts.set(0);
        successes.set(0);
        finalFailures.set(0);
        totalFailedMs.set(0);
        statusCounts.clear();
    }
}
