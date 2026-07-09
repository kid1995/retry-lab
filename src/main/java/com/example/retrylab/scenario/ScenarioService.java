package com.example.retrylab.scenario;

import com.example.retrylab.config.AppProperties;
import com.example.retrylab.downstream.DownstreamAdapter;
import com.example.retrylab.downstream.SimulationState;
import com.example.retrylab.kafka.KafkaScenario;
import com.example.retrylab.stats.CallStats;
import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class ScenarioService {

    private static final Logger log = LoggerFactory.getLogger(ScenarioService.class);

    private final DownstreamAdapter adapter;
    private final SimulationState simulationState;
    private final CallStats stats;
    private final AppProperties props;
    private final Optional<KafkaScenario> kafkaScenario;

    public ScenarioService(DownstreamAdapter adapter, SimulationState simulationState,
                           CallStats stats, AppProperties props, Optional<KafkaScenario> kafkaScenario) {
        this.adapter = adapter;
        this.simulationState = simulationState;
        this.stats = stats;
        this.props = props;
        this.kafkaScenario = kafkaScenario;
    }

    public Map<String, Object> runNoRetry503() {
        banner("NO-RETRY on HTTP 503", "Expected: immediate failure, exactly 1 attempt");
        simulationState.configure(List.of(), 503, 0);
        long start = System.currentTimeMillis();
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            adapter.callWithoutRetry("NO-RETRY-503");
            result.put("success", true);
        } catch (FeignException e) {
            result.put("success", false);
            result.put("http_status", e.status());
            result.put("elapsed_ms", System.currentTimeMillis() - start);
            result.put("attempts", 1);
            result.put("lesson", "Spring Cloud OpenFeign uses Retryer.NEVER_RETRY by default. " +
                    "503 propagates as FeignException.ServiceUnavailable immediately. " +
                    "Without spring-retry there is NO way to retry 5xx responses.");
        }
        return result;
    }

    public Map<String, Object> runWithRetry503ThenSuccess() {
        banner("WITH-RETRY: 503 → 503 → 200", "Expected: 2 failures then success on attempt 3");
        simulationState.configure(List.of(503, 503, 200), 200, 0);
        long start = System.currentTimeMillis();
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            String response = adapter.callWithRetry("WITH-RETRY-503-503-200");
            result.put("success", true);
            result.put("response", response);
            result.put("elapsed_ms", System.currentTimeMillis() - start);
            result.put("attempts", 3);
            result.put("lesson", "spring-retry intercepted 2x FeignException.ServiceUnavailable. " +
                    "OpenFeign's own Retryer cannot do this — it only handles RetryableException (I/O), " +
                    "not decoded HTTP 5xx responses.");
        } catch (Exception e) {
            result.put("success", false);
            result.put("error", e.getMessage());
        }
        return result;
    }

    public Map<String, Object> runWithRetryAlways503() {
        int max = props.retry().maxAttempts();
        banner("WITH-RETRY: always 503 (exhaustion)", "Expected: " + max + " attempts, then failure. Observe elapsed ≈ backoff sum");
        simulationState.configure(List.of(), 503, 0);
        long start = System.currentTimeMillis();
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            adapter.callWithRetry("WITH-RETRY-ALWAYS-503");
            result.put("success", true);
        } catch (Exception e) {
            long elapsed = System.currentTimeMillis() - start;
            long backoff = computeBackoffSum();
            result.put("success", false);
            result.put("elapsed_ms", elapsed);
            result.put("max_attempts", max);
            result.put("backoff_sum_ms", backoff);
            result.put("lesson", "All " + max + " attempts exhausted. Elapsed ≈ backoff sum (" + backoff + "ms). " +
                    "Add T (timeout) per attempt when downstream is slow (see /scenario/with-retry/slow).");
        }
        return result;
    }

    public Map<String, Object> runWithRetrySlowDownstream(int downstreamDelayMs) {
        banner("WITH-RETRY: slow downstream", "Feign read-timeout=500ms < delay=" + downstreamDelayMs + "ms → timeout → RetryableException → retry");
        simulationState.configure(List.of(), 200, downstreamDelayMs);
        long start = System.currentTimeMillis();
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            String response = adapter.callWithRetry("WITH-RETRY-SLOW");
            result.put("success", true);
            result.put("response", response);
            result.put("elapsed_ms", System.currentTimeMillis() - start);
            result.put("note", "Downstream responded before timeout. Try a higher delayMs than 1000ms.");
        } catch (Exception e) {
            long elapsed = System.currentTimeMillis() - start;
            long T = 1000L;
            long backoff = computeBackoffSum();
            result.put("success", false);
            result.put("elapsed_ms", elapsed);
            result.put("formula_production", "3×T + backoff = 3×" + T + "ms + " + backoff + "ms = " + (3 * T + backoff) + "ms  (T=connectTimeout+readTimeout on real TCP)");
            result.put("formula_localhost", "3×readTimeout + backoff = 3×500ms + " + backoff + "ms = " + (3 * 500 + backoff) + "ms  (connect is instant on localhost)");
            result.put("actual_elapsed_ms", elapsed);
            result.put("lesson", "RetryableException (I/O timeout) is caught by RetryTemplate. " +
                    "On localhost, T≈readTimeout=500ms (no TCP latency). " +
                    "In production with real TCP, T=connectTimeout+readTimeout=" + T + "ms and the chain formula grows accordingly.");
        }
        return result;
    }

    public Map<String, Object> calculateFormula(int depth) {
        int maxAttempts = props.retry().maxAttempts();
        long backoffSum = computeBackoffSum();
        long T = 1000L;

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("node_id", props.nodeId());
        result.put("config", Map.of(
                "T_ms", T,
                "description_T", "connectTimeout(500ms) + readTimeout(500ms) = 1s per attempt",
                "max_attempts", maxAttempts,
                "backoff_sum_ms", backoffSum,
                "description_backoff", "100+200+400=700ms (scaled from 1s+2s+4s=7s)"
        ));
        result.put("recursive_formula", "time(n) = " + maxAttempts + " × time(n-1) + " + backoffSum + "ms");

        List<Map<String, Object>> table = new ArrayList<>();
        for (int d = 1; d <= Math.max(depth, 5); d++) {
            long t = formulaMs(d, T);
            long calls = (long) Math.pow(maxAttempts, d - 1);
            boolean kafkaSafe = t < props.kafka().maxPollIntervalMs();
            String formulaStr = d == 1
                    ? maxAttempts + "×" + T + "ms + " + backoffSum + "ms"
                    : maxAttempts + "×time(" + (d - 1) + ") + " + backoffSum + "ms";
            table.add(Map.of(
                    "depth", d,
                    "formula", formulaStr,
                    "expected_ms", t,
                    "calls_to_deepest", calls,
                    "kafka_safe", kafkaSafe ? "✅ safe" : "❌ ZOMBIE — " + t + "ms > " + props.kafka().maxPollIntervalMs() + "ms limit"
            ));
        }
        result.put("chain_table", table);
        result.put("kafka_max_poll_interval_ms", props.kafka().maxPollIntervalMs());
        result.put("target_depth_ms", formulaMs(depth, T));
        return result;
    }

    public Map<String, Object> calculateStorm(int depth) {
        int maxAttempts = props.retry().maxAttempts();
        long calls = (long) Math.pow(maxAttempts, depth - 1);
        String danger = calls > 50 ? "🔴 RETRY STORM" : calls > 10 ? "🟡 HIGH LOAD" : "✅ OK";
        return Map.of(
                "depth", depth,
                "max_attempts", maxAttempts,
                "calls_to_deepest_node", calls,
                "formula", maxAttempts + "^(" + depth + "-1) = " + calls,
                "danger", danger,
                "rule", "Only the chain entry point should retry. Inner services must fail-fast."
        );
    }

    public Map<String, Object> triggerViaKafka(Map<String, Object> payload) {
        if (kafkaScenario.isEmpty()) return Map.of("error", "Kafka not configured — start with Kafka broker");
        kafkaScenario.get().sendScenario(payload);
        long blockMs = formulaMs(1, 1000);
        return Map.of(
                "sent", true,
                "topic", "retry-lab-scenarios",
                "payload", payload,
                "kafka_consumer_will_block_ms", blockMs,
                "note", "Consumer thread blocks for ~" + blockMs + "ms during retry (depth-1 formula)."
        );
    }

    private long formulaMs(int depth, long T) {
        long backoffSum = computeBackoffSum();
        int maxAttempts = props.retry().maxAttempts();
        if (depth <= 0) return 0;
        if (depth == 1) return (long) maxAttempts * T + backoffSum;
        return (long) maxAttempts * formulaMs(depth - 1, T) + backoffSum;
    }

    private long computeBackoffSum() {
        long sum = 0;
        long interval = props.retry().delayMs();
        for (int i = 0; i < props.retry().maxAttempts(); i++) {
            sum += interval;
            interval = (long) (interval * props.retry().multiplier());
        }
        return sum;
    }

    private void banner(String title, String expected) {
        log.info("═══════════════════════════════════════════════════");
        log.info("  SCENARIO: {}", title);
        log.info("  {}", expected);
        log.info("═══════════════════════════════════════════════════");
    }
}
