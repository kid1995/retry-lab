package com.example.retrylab.scenario;

import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/scenario")
public class ScenarioController {

    private final ScenarioService service;

    public ScenarioController(ScenarioService service) {
        this.service = service;
    }

    /** Shows: OpenFeign alone fails immediately on 503 — no retry */
    @GetMapping("/no-retry/503")
    public Map<String, Object> noRetry503() { return service.runNoRetry503(); }

    /** Shows: spring-retry recovers from 503 → 503 → 200 */
    @GetMapping("/with-retry/503-503-200")
    public Map<String, Object> withRetry503Then200() { return service.runWithRetry503ThenSuccess(); }

    /** Shows: all attempts exhausted — observe elapsed ≈ 3T+backoff */
    @GetMapping("/with-retry/always-503")
    public Map<String, Object> withRetryAlways503() { return service.runWithRetryAlways503(); }

    /** Shows: timeout (T) contributes to 3T+backoff total */
    @GetMapping("/with-retry/slow")
    public Map<String, Object> withRetrySlow(@RequestParam(defaultValue = "2000") int downstreamDelayMs) {
        return service.runWithRetrySlowDownstream(downstreamDelayMs);
    }

    /** Shows formula table for chain depth N */
    @GetMapping("/formula/{depth}")
    public Map<String, Object> formula(@PathVariable int depth) { return service.calculateFormula(depth); }

    /** Shows call amplification: maxAttempts^(depth-1) calls to deepest node */
    @GetMapping("/storm/{depth}")
    public Map<String, Object> storm(@PathVariable int depth) { return service.calculateStorm(depth); }

    /** Triggers scenario via Kafka — shows Kafka consumer thread blocking during retry */
    @PostMapping("/kafka/trigger")
    public Map<String, Object> kafkaTrigger(@RequestBody Map<String, Object> payload) {
        return service.triggerViaKafka(payload);
    }
}
