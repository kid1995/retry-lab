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

    /**
     * Runs a single downstream 503. Whether it's retried depends entirely on the
     * currently active Retryer bean (app.retry.enabled — see FeignRetryConfiguration).
     * Reports the ACTUAL number of downstream calls observed, not an assumption.
     */
    public Map<String, Object> run503() {
        banner("HTTP 503", "retry.enabled=" + props.retry().enabled());
        simulationState.configure(List.of(), 503, 0);
        return execute("SCENARIO-503");
    }

    /** 503 → 503 → 200. Only recovers if retry is currently enabled. */
    public Map<String, Object> runRecovery() {
        banner("503 → 503 → 200", "retry.enabled=" + props.retry().enabled());
        simulationState.configure(List.of(503, 503, 200), 200, 0);
        return execute("SCENARIO-RECOVERY");
    }

    /** Always 503 — exhausts all attempts (or fails on the first, if retry is disabled). */
    public Map<String, Object> runExhaustion() {
        banner("Always 503 (exhaustion)", "retry.enabled=" + props.retry().enabled());
        simulationState.configure(List.of(), 503, 0);
        return execute("SCENARIO-EXHAUSTION");
    }

    /** Downstream sleeps longer than Feign's read-timeout on every call. */
    public Map<String, Object> runSlowDownstream(int downstreamDelayMs) {
        banner("Slow downstream", "delay=" + downstreamDelayMs + "ms, retry.enabled=" + props.retry().enabled());
        simulationState.configure(List.of(), 200, downstreamDelayMs);
        return execute("SCENARIO-SLOW");
    }

    private Map<String, Object> execute(String scenarioId) {
        long callsBefore = simulationState.getCallCount();
        long start = System.currentTimeMillis();
        Map<String, Object> result = new LinkedHashMap<>();
        boolean retryEnabled = props.retry().enabled();
        boolean errorDecoderEnabled = props.retry().errorDecoderEnabled();
        result.put("retry_enabled", retryEnabled);
        result.put("error_decoder_enabled", errorDecoderEnabled);
        try {
            String response = adapter.call(scenarioId);
            result.put("success", true);
            result.put("response", response);
        } catch (FeignException e) {
            result.put("success", false);
            result.put("http_status", e.status());
        }
        long elapsed = System.currentTimeMillis() - start;
        long actualAttempts = simulationState.getCallCount() - callsBefore;
        result.put("elapsed_ms", elapsed);
        result.put("actual_attempts", actualAttempts);
        result.put("lesson", lessonFor(retryEnabled, errorDecoderEnabled));
        return result;
    }

    private String lessonFor(boolean retryEnabled, boolean errorDecoderEnabled) {
        if (!retryEnabled) {
            return "app.retry.enabled=false (Retryer.NEVER_RETRY) — exactly 1 attempt, no matter the response. "
                    + "Run with --spring.profiles.active=no-retry (or unset it) to switch modes.";
        }
        if (!errorDecoderEnabled) {
            return "app.retry.error-decoder-enabled=false — the Retryer is fully enabled but has nothing to "
                    + "act on: without FeignRetryErrorDecoder, a 5xx response decodes to a plain FeignException, "
                    + "never a RetryableException. Exactly 1 attempt, same as no-retry, via a different mechanism. "
                    + "Run with --spring.profiles.active=no-error-decoder (or unset it) to switch modes.";
        }
        return "Native Retryer may retry up to " + props.retry().maxAttempts()
                + " times — actual_attempts shows how many calls really happened.";
    }

    public Map<String, Object> calculateFormula(int depth) {
        int maxAttempts = props.retry().maxAttempts();
        long backoffSum = computeBackoffSum();
        long T = props.retry().formulaTimeoutMs();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("node_id", props.nodeId());
        result.put("config", Map.of(
                "T_ms", T,
                "description_T", "app.retry.formula-timeout-ms — assumed connectTimeout+readTimeout per attempt " +
                        "for this table (the actual Feign timeout is set separately via spring.cloud.openfeign.*)",
                "max_attempts", maxAttempts,
                "backoff_sum_ms", backoffSum,
                "description_backoff", "native Retryer.Default: period x 1.5^(attempt-1), capped at maxPeriod — " +
                        backoffSum + "ms for period=" + props.retry().delayMs() + "ms/maxPeriod="
                        + props.retry().maxPeriodMs() + "ms/attempts=" + maxAttempts + " (no phantom final backoff)"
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
        long blockMs = formulaMs(1, props.retry().formulaTimeoutMs());
        return Map.of(
                "sent", true,
                "topic", "retry-lab-scenarios",
                "payload", payload,
                "retry_enabled", props.retry().enabled(),
                "kafka_consumer_will_block_ms", blockMs,
                "note", "Consumer thread blocks for ~" + blockMs + "ms during retry (depth-1 formula, if retry is enabled)."
        );
    }

    private long formulaMs(int depth, long T) {
        long backoffSum = computeBackoffSum();
        int maxAttempts = props.retry().maxAttempts();
        if (depth <= 0) return 0;
        if (depth == 1) return (long) maxAttempts * T + backoffSum;
        return (long) maxAttempts * formulaMs(depth - 1, T) + backoffSum;
    }

    /**
     * Native Feign Retryer.Default growth: interval = period × 1.5^(attempt-1), capped at maxPeriod.
     * Only (maxAttempts-1) sleeps happen — the last failed attempt throws immediately, no phantom backoff.
     */
    private long computeBackoffSum() {
        long period = props.retry().delayMs();
        long maxPeriod = props.retry().maxPeriodMs();
        int maxAttempts = props.retry().maxAttempts();
        long sum = 0;
        for (int attempt = 2; attempt <= maxAttempts; attempt++) {
            long interval = (long) (period * Math.pow(1.5, attempt - 1));
            sum += Math.min(interval, maxPeriod);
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
